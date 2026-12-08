//! Execution kernel: routing, budget checks, deadlines, bounded retries,
//! cancellation and backpressure for one request at a time.
//!
//! Each accepted request becomes a [`Run`]: a spawned task that drives the
//! provider stream and forwards normalized events through a bounded channel.
//! Dropping the [`Run`] (e.g. on client disconnect) cancels the task, which
//! drops the provider stream and thereby aborts the upstream call.

use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::{Stream, StreamExt};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, sleep_until};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{Instrument, debug, info, info_span, warn};

use crate::config::{ConfigError, KernelConfig, NexusConfig};
use crate::error::NexusError;
use crate::lifecycle::{Lifecycle, RunState};
use crate::provider::Provider;
use crate::router::{Route, Router};
use crate::types::{Event, FinishReason, ModelInfo, Request, SCHEMA_VERSION, Usage};
use crate::usage::{UsageLedger, UsageTotals};

/// How long a terminal `failed` event may wait for channel capacity.
const TERMINAL_SEND_GRACE: Duration = Duration::from_secs(5);

/// The execution kernel. Cheap to share behind an `Arc`.
pub struct Kernel {
    router: Router,
    providers: HashMap<String, Arc<dyn Provider>>,
    config: KernelConfig,
    ledger: Arc<UsageLedger>,
}

impl std::fmt::Debug for Kernel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Kernel")
            .field("router", &self.router)
            .field("providers", &self.providers.keys().collect::<Vec<_>>())
            .field("config", &self.config)
            .finish()
    }
}

impl Kernel {
    /// Build a kernel. Every provider named in `config.providers` must be
    /// supplied; served models are taken from each adapter's capabilities.
    pub async fn new(
        config: &NexusConfig,
        providers: Vec<Arc<dyn Provider>>,
    ) -> Result<Self, ConfigError> {
        let mut map: HashMap<String, Arc<dyn Provider>> = HashMap::new();
        let mut served = BTreeMap::new();
        for p in providers {
            served.insert(p.name().to_string(), p.capabilities().await.models);
            map.insert(p.name().to_string(), p);
        }
        for pc in &config.providers {
            if !map.contains_key(&pc.name) {
                return Err(ConfigError::Invalid(format!(
                    "no adapter instance supplied for provider {:?}",
                    pc.name
                )));
            }
        }
        let router = Router::new(config, &served)?;
        Ok(Self {
            router,
            providers: map,
            config: config.kernel.clone(),
            ledger: Arc::new(UsageLedger::default()),
        })
    }

    pub fn router(&self) -> &Router {
        &self.router
    }

    pub fn models(&self) -> Vec<ModelInfo> {
        self.router.models()
    }

    pub fn providers(&self) -> impl Iterator<Item = &Arc<dyn Provider>> {
        self.providers.values()
    }

    pub fn usage(&self) -> BTreeMap<String, UsageTotals> {
        self.ledger.snapshot()
    }

    /// Validate, route and budget-check a request, then start it.
    ///
    /// Errors returned here happen before any provider call. Errors after the
    /// run starts are delivered as a `failed` event on the [`Run`].
    pub fn submit(
        &self,
        mut request: Request,
        cancel: CancellationToken,
    ) -> Result<Run, NexusError> {
        validate(&request)?;
        let route = self.router.resolve(&request.model)?;
        let provider = self
            .providers
            .get(&route.provider)
            .cloned()
            .ok_or_else(|| NexusError::ModelNotFound(request.model.clone()))?;
        let estimate =
            self.router
                .check_budget(&route, &request, self.config.default_max_output_tokens)?;
        let deadline_ms = request
            .deadline_ms
            .unwrap_or(self.config.default_deadline_ms)
            .min(self.config.max_deadline_ms);
        let deadline = Instant::now() + Duration::from_millis(deadline_ms);

        let client_model = std::mem::replace(&mut request.model, route.upstream_model.clone());
        let (tx, rx) = mpsc::channel(self.config.channel_capacity);
        let id = request.id.clone();
        let span = info_span!(
            "run",
            run_id = %id,
            provider = %route.provider,
            model = %route.upstream_model
        );
        let ctx = RunContext {
            request,
            client_model,
            route: route.clone(),
            provider,
            price: self.router.price(&route),
            deadline,
            retry: self.config.retry.clone(),
            cancel: cancel.clone(),
            tx,
            ledger: self.ledger.clone(),
        };
        debug!(parent: &span, ?estimate, deadline_ms, "run accepted");
        tokio::spawn(drive(ctx).instrument(span));
        Ok(Run {
            id,
            route,
            rx,
            cancel: cancel.clone(),
            _guard: cancel.drop_guard(),
        })
    }
}

fn validate(request: &Request) -> Result<(), NexusError> {
    let major = |v: &str| v.split('.').take(2).collect::<Vec<_>>().join(".");
    if major(&request.schema_version) != major(SCHEMA_VERSION) {
        return Err(NexusError::InvalidRequest(format!(
            "unsupported schema_version {:?} (expected {SCHEMA_VERSION})",
            request.schema_version
        )));
    }
    if request.messages.is_empty() {
        return Err(NexusError::InvalidRequest(
            "messages must not be empty".into(),
        ));
    }
    if request.max_output_tokens == Some(0) {
        return Err(NexusError::InvalidRequest(
            "max_output_tokens must be > 0".into(),
        ));
    }
    if request.deadline_ms == Some(0) {
        return Err(NexusError::InvalidRequest("deadline_ms must be > 0".into()));
    }
    Ok(())
}

/// A running request. Implements `Stream<Item = Event>`; the stream ends
/// after the terminal `completed` or `failed` event.
///
/// Dropping a `Run` cancels it.
pub struct Run {
    pub id: String,
    pub route: Route,
    rx: mpsc::Receiver<Event>,
    cancel: CancellationToken,
    _guard: DropGuard,
}

impl Run {
    /// Request cancellation; a `failed` event of kind `cancelled` follows.
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    /// Receive the next event, or `None` after the terminal event.
    pub async fn next_event(&mut self) -> Option<Event> {
        self.rx.recv().await
    }
}

impl Stream for Run {
    type Item = Event;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Event>> {
        self.rx.poll_recv(cx)
    }
}

struct RunContext {
    request: Request,
    client_model: String,
    route: Route,
    provider: Arc<dyn Provider>,
    price: Option<crate::cost::Price>,
    deadline: Instant,
    retry: crate::retry::RetryPolicy,
    cancel: CancellationToken,
    tx: mpsc::Sender<Event>,
    ledger: Arc<UsageLedger>,
}

/// Why forwarding stopped early.
enum Stop {
    /// The consumer went away (client disconnect); nothing more to send.
    ReceiverGone,
    Error(NexusError),
}

impl RunContext {
    /// Send with backpressure, still honoring cancellation and the deadline.
    async fn send(&self, event: Event) -> Result<(), Stop> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => Err(Stop::Error(NexusError::Cancelled)),
            _ = sleep_until(self.deadline) => Err(Stop::Error(NexusError::Timeout)),
            r = self.tx.send(event) => r.map_err(|_| Stop::ReceiverGone),
        }
    }
}

struct AttemptOutcome {
    result: Result<(FinishReason, Option<String>), Stop>,
    /// Whether any content was forwarded (retries are then forbidden).
    committed: bool,
    usage: Option<Usage>,
}

async fn attempt(ctx: &RunContext) -> AttemptOutcome {
    let mut committed = false;
    let mut usage = None;
    let fail = |e, committed, usage| AttemptOutcome {
        result: Err(Stop::Error(e)),
        committed,
        usage,
    };
    let opened = tokio::select! {
        biased;
        _ = ctx.cancel.cancelled() => Err(NexusError::Cancelled),
        _ = sleep_until(ctx.deadline) => Err(NexusError::Timeout),
        r = ctx.provider.stream(ctx.request.clone()) => r,
    };
    let mut stream = match opened {
        Ok(s) => s,
        Err(e) => return fail(e, false, None),
    };
    loop {
        let item = tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => return fail(NexusError::Cancelled, committed, usage),
            _ = sleep_until(ctx.deadline) => return fail(NexusError::Timeout, committed, usage),
            item = stream.next() => item,
        };
        let event = match item {
            None => {
                let e = NexusError::Provider {
                    status: None,
                    message: "provider stream ended without a terminal event".into(),
                    transient: true,
                };
                return fail(e, committed, usage);
            }
            Some(Err(e)) => return fail(e, committed, usage),
            Some(Ok(ev)) => ev,
        };
        match event {
            // The kernel emits its own `started`; provider-level ones are absorbed.
            Event::Started { .. } => {}
            Event::Usage(u) => usage = Some(u),
            ev @ (Event::TextDelta { .. } | Event::ToolCall { .. }) => {
                committed = true;
                if let Err(stop) = ctx.send(ev).await {
                    return AttemptOutcome {
                        result: Err(stop),
                        committed,
                        usage,
                    };
                }
            }
            Event::Completed {
                finish_reason,
                raw_finish_reason,
                ..
            } => {
                return AttemptOutcome {
                    result: Ok((finish_reason, raw_finish_reason)),
                    committed,
                    usage,
                };
            }
            Event::Failed { error, .. } => {
                return fail(NexusError::from_info(&error), committed, usage);
            }
        }
    }
}

async fn drive(ctx: RunContext) {
    let started_at = Instant::now();
    let mut lifecycle = Lifecycle::new();
    let _ = lifecycle.advance(RunState::Queued);
    let _ = lifecycle.advance(RunState::Running);

    let started = Event::Started {
        id: ctx.request.id.clone(),
        model: ctx.client_model.clone(),
        provider: Some(ctx.route.provider.clone()),
    };
    if let Err(stop) = ctx.send(started).await {
        finish(&ctx, &mut lifecycle, Err(stop), None, 0, started_at).await;
        return;
    }

    let mut attempts: u32 = 0;
    let (result, usage) = loop {
        attempts += 1;
        let out = attempt(&ctx).await;
        match out.result {
            Err(Stop::Error(err))
                if !out.committed && err.is_retryable() && attempts < ctx.retry.max_attempts =>
            {
                let delay = ctx.retry.delay_for(attempts, &err);
                if Instant::now() + delay >= ctx.deadline {
                    warn!(attempts, error = %err, "not retrying: backoff would exceed deadline");
                    break (Err(Stop::Error(err)), out.usage);
                }
                warn!(attempts, error = %err, delay_ms = delay.as_millis() as u64, "retrying");
                tokio::select! {
                    biased;
                    _ = ctx.cancel.cancelled() => break (Err(Stop::Error(NexusError::Cancelled)), None),
                    _ = sleep(delay) => continue,
                }
            }
            result => break (result, out.usage),
        }
    };
    finish(&ctx, &mut lifecycle, result, usage, attempts, started_at).await;
}

async fn finish(
    ctx: &RunContext,
    lifecycle: &mut Lifecycle,
    result: Result<(FinishReason, Option<String>), Stop>,
    usage: Option<Usage>,
    attempts: u32,
    started_at: Instant,
) {
    let usage = usage.map(|mut u| {
        if let Some(price) = ctx.price {
            u.cost_usd = Some(price.cost(u.input_tokens, u.output_tokens));
        }
        u
    });
    let failed = result.is_err();
    ctx.ledger
        .record(&ctx.route.key(), usage.as_ref(), attempts, failed);
    let elapsed_ms = started_at.elapsed().as_millis() as u64;
    let (input_tokens, output_tokens) = usage
        .as_ref()
        .map(|u| (u.input_tokens, u.output_tokens))
        .unwrap_or_default();

    match result {
        Ok((finish_reason, raw_finish_reason)) => {
            let _ = lifecycle.advance(RunState::Completed);
            info!(
                attempts,
                elapsed_ms,
                input_tokens,
                output_tokens,
                ?finish_reason,
                "run completed"
            );
            if let Some(u) = usage
                && ctx.send(Event::Usage(u)).await.is_err()
            {
                return;
            }
            let _ = ctx
                .send(Event::Completed {
                    finish_reason,
                    raw_finish_reason,
                    attempts,
                })
                .await;
        }
        Err(Stop::ReceiverGone) => {
            let _ = lifecycle.advance(RunState::Cancelled);
            info!(attempts, elapsed_ms, "run cancelled: consumer disconnected");
        }
        Err(Stop::Error(err)) => {
            let state = if err == NexusError::Cancelled {
                RunState::Cancelled
            } else {
                RunState::Failed
            };
            let _ = lifecycle.advance(state);
            info!(attempts, elapsed_ms, kind = err.kind().as_str(), error = %err, "run failed");
            // Deadline/cancel already fired, so deliver the terminal events
            // with a bounded wait of their own. A closed channel fails fast.
            if let Some(u) = usage {
                let _ =
                    tokio::time::timeout(TERMINAL_SEND_GRACE, ctx.tx.send(Event::Usage(u))).await;
            }
            let failed = Event::Failed {
                error: err.to_info(),
                attempts,
            };
            let _ = tokio::time::timeout(TERMINAL_SEND_GRACE, ctx.tx.send(failed)).await;
        }
    }
}
