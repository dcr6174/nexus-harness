//! Kernel semantics: retries, commit point, deadlines, cancellation, backpressure.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use nexus_core::config::{NexusConfig, ProviderConfig};
use nexus_core::cost::Price;
use nexus_core::types::*;
use nexus_core::{ErrorKind, EventStream, Kernel, NexusError, Provider};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
enum Step {
    Ev(Event),
    Err(NexusError),
    Sleep(u64),
    Hang,
}

struct DropFlag(Arc<AtomicUsize>);
impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Plays one scripted attempt per call to `stream`.
struct Scripted {
    scripts: Mutex<VecDeque<Vec<Step>>>,
    calls: AtomicUsize,
    dropped: Arc<AtomicUsize>,
    produced: Arc<AtomicUsize>,
}

impl Scripted {
    fn new(scripts: Vec<Vec<Step>>) -> Arc<Self> {
        Arc::new(Self {
            scripts: Mutex::new(scripts.into()),
            calls: AtomicUsize::new(0),
            dropped: Arc::new(AtomicUsize::new(0)),
            produced: Arc::new(AtomicUsize::new(0)),
        })
    }
}

#[async_trait]
impl Provider for Scripted {
    fn name(&self) -> &str {
        "scripted"
    }
    async fn capabilities(&self) -> Capabilities {
        Capabilities {
            streaming: true,
            tools: false,
            modalities: vec![Modality::Text],
            max_context_tokens: None,
            models: vec!["m".into()],
        }
    }
    async fn stream(&self, _request: Request) -> Result<EventStream, NexusError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let steps = self
            .scripts
            .lock()
            .expect("lock")
            .pop_front()
            .expect("unexpected extra attempt");
        let flag = DropFlag(self.dropped.clone());
        let produced = self.produced.clone();
        Ok(Box::pin(async_stream::stream! {
            let _flag = flag;
            for step in steps {
                match step {
                    Step::Ev(e) => { produced.fetch_add(1, Ordering::SeqCst); yield Ok(e) }
                    Step::Err(e) => { yield Err(e); return; }
                    Step::Sleep(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                    Step::Hang => futures::future::pending::<()>().await,
                }
            }
        }))
    }
    async fn health(&self) -> Health {
        Health::Ok
    }
}

fn text(t: &str) -> Step {
    Step::Ev(Event::TextDelta { text: t.into() })
}
fn usage(i: u64, o: u64) -> Step {
    Step::Ev(Event::Usage(Usage {
        input_tokens: i,
        output_tokens: o,
        cost_usd: None,
        raw: None,
    }))
}
fn done() -> Step {
    Step::Ev(Event::Completed {
        finish_reason: FinishReason::Stop,
        raw_finish_reason: Some("end_turn".into()),
        attempts: 0,
    })
}
fn transient() -> NexusError {
    NexusError::Provider {
        status: Some(503),
        message: "overloaded".into(),
        transient: true,
    }
}

async fn kernel_with(p: Arc<Scripted>, tweak: impl FnOnce(&mut NexusConfig)) -> Kernel {
    let mut cfg = NexusConfig {
        providers: vec![ProviderConfig::mock("scripted")],
        ..NexusConfig::default()
    };
    cfg.kernel.retry.base_delay_ms = 1;
    cfg.kernel.retry.max_delay_ms = 5;
    tweak(&mut cfg);
    Kernel::new(&cfg, vec![p as Arc<dyn Provider>])
        .await
        .expect("kernel")
}

async fn collect(kernel: &Kernel, req: Request) -> Vec<Event> {
    let run = kernel
        .submit(req, CancellationToken::new())
        .expect("submit");
    run.collect().await
}

fn req() -> Request {
    Request::user_text("r1", "m", "hello")
}

#[tokio::test]
async fn completes_with_usage_and_cost() {
    let p = Scripted::new(vec![vec![
        text("a"),
        text("b"),
        usage(1_000_000, 1_000_000),
        done(),
    ]]);
    let k = kernel_with(p, |c| {
        c.prices.insert(
            "scripted/m".into(),
            Price {
                input_per_million: 2.0,
                output_per_million: 3.0,
            },
        );
    })
    .await;
    let events = collect(&k, req()).await;
    assert!(matches!(&events[0], Event::Started { provider: Some(p), .. } if p == "scripted"));
    assert_eq!(events[1], Event::TextDelta { text: "a".into() });
    assert_eq!(events[2], Event::TextDelta { text: "b".into() });
    match &events[3] {
        Event::Usage(u) => assert_eq!(u.cost_usd, Some(5.0)),
        other => panic!("expected usage, got {other:?}"),
    }
    assert_eq!(
        events[4],
        Event::Completed {
            finish_reason: FinishReason::Stop,
            raw_finish_reason: Some("end_turn".into()),
            attempts: 1
        }
    );
    assert_eq!(events.len(), 5);
    let totals = k.usage();
    assert_eq!(totals["scripted/m"].requests, 1);
    assert_eq!(totals["scripted/m"].output_tokens, 1_000_000);
}

#[tokio::test]
async fn retries_transient_error_before_output() {
    let p = Scripted::new(vec![
        vec![Step::Err(transient())],
        vec![Step::Err(NexusError::RateLimited {
            message: "slow".into(),
            retry_after: Some(Duration::from_millis(20)),
        })],
        vec![Step::Sleep(5), text("ok"), done()],
    ]);
    let k = kernel_with(p.clone(), |_| {}).await;
    let events = collect(&k, req()).await;
    assert_eq!(p.calls.load(Ordering::SeqCst), 3);
    assert!(matches!(
        events.last(),
        Some(Event::Completed { attempts: 3, .. })
    ));
    // No duplicated output from failed attempts.
    let texts: Vec<_> = events
        .iter()
        .filter(|e| matches!(e, Event::TextDelta { .. }))
        .collect();
    assert_eq!(texts.len(), 1);
}

#[tokio::test]
async fn retries_are_bounded() {
    let p = Scripted::new(vec![
        vec![Step::Err(transient())],
        vec![Step::Err(transient())],
    ]);
    let k = kernel_with(p.clone(), |c| c.kernel.retry.max_attempts = 2).await;
    let events = collect(&k, req()).await;
    assert_eq!(p.calls.load(Ordering::SeqCst), 2);
    assert!(matches!(
        events.last(),
        Some(Event::Failed { error, attempts: 2 }) if error.kind == ErrorKind::Provider
    ));
}

#[tokio::test]
async fn never_restarts_a_partially_emitted_stream() {
    let p = Scripted::new(vec![vec![text("partial"), Step::Err(transient())]]);
    let k = kernel_with(p.clone(), |_| {}).await;
    let events = collect(&k, req()).await;
    assert_eq!(p.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        events[1],
        Event::TextDelta {
            text: "partial".into()
        }
    );
    assert!(matches!(
        events.last(),
        Some(Event::Failed { attempts: 1, .. })
    ));
}

#[tokio::test]
async fn does_not_retry_non_transient_errors() {
    let p = Scripted::new(vec![vec![Step::Err(NexusError::Provider {
        status: Some(400),
        message: "bad".into(),
        transient: false,
    })]]);
    let k = kernel_with(p.clone(), |_| {}).await;
    let events = collect(&k, req()).await;
    assert_eq!(p.calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        events.last(),
        Some(Event::Failed { attempts: 1, .. })
    ));
}

#[tokio::test]
async fn retry_after_beyond_deadline_fails_fast() {
    let p = Scripted::new(vec![vec![Step::Err(NexusError::RateLimited {
        message: "slow".into(),
        retry_after: Some(Duration::from_secs(60)),
    })]]);
    let k = kernel_with(p.clone(), |_| {}).await;
    let mut r = req();
    r.deadline_ms = Some(2_000);
    let started = std::time::Instant::now();
    let events = collect(&k, r).await;
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(matches!(
        events.last(),
        Some(Event::Failed { error, .. }) if error.kind == ErrorKind::RateLimited && error.retry_after_ms == Some(60_000)
    ));
}

#[tokio::test]
async fn deadline_produces_timeout_and_drops_upstream() {
    let p = Scripted::new(vec![vec![text("x"), Step::Hang]]);
    let k = kernel_with(p.clone(), |_| {}).await;
    let mut r = req();
    r.deadline_ms = Some(50);
    let events = collect(&k, r).await;
    assert!(matches!(
        events.last(),
        Some(Event::Failed { error, .. }) if error.kind == ErrorKind::Timeout
    ));
    assert_eq!(
        p.dropped.load(Ordering::SeqCst),
        1,
        "upstream stream must be dropped"
    );
}

#[tokio::test]
async fn explicit_cancel_emits_cancelled() {
    let p = Scripted::new(vec![vec![text("x"), Step::Hang]]);
    let k = kernel_with(p.clone(), |_| {}).await;
    let mut run = k.submit(req(), CancellationToken::new()).expect("submit");
    assert!(matches!(
        run.next_event().await,
        Some(Event::Started { .. })
    ));
    assert!(matches!(
        run.next_event().await,
        Some(Event::TextDelta { .. })
    ));
    run.cancel();
    let last = run.next_event().await;
    assert!(matches!(
        last,
        Some(Event::Failed { error, .. }) if error.kind == ErrorKind::Cancelled
    ));
    assert!(run.next_event().await.is_none());
}

#[tokio::test]
async fn dropping_run_aborts_upstream() {
    let p = Scripted::new(vec![vec![text("x"), Step::Hang]]);
    let k = kernel_with(p.clone(), |_| {}).await;
    let mut run = k.submit(req(), CancellationToken::new()).expect("submit");
    let _ = run.next_event().await;
    let _ = run.next_event().await;
    drop(run);
    for _ in 0..100 {
        if p.dropped.load(Ordering::SeqCst) == 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("provider stream was not dropped after the run was dropped");
}

#[tokio::test]
async fn bounded_channel_applies_backpressure() {
    let mut steps: Vec<Step> = (0..100).map(|i| text(&i.to_string())).collect();
    steps.push(done());
    let p = Scripted::new(vec![steps]);
    let k = kernel_with(p.clone(), |c| c.kernel.channel_capacity = 2).await;
    let mut run = k.submit(req(), CancellationToken::new()).expect("submit");
    let _ = run.next_event().await; // started
    tokio::time::sleep(Duration::from_millis(50)).await;
    let produced = p.produced.load(Ordering::SeqCst);
    // channel capacity (2) + one event held by the blocked send + slack of one
    assert!(
        produced <= 4,
        "producer ran ahead of a stalled consumer: {produced}"
    );
    let rest: Vec<Event> = run.collect().await;
    assert_eq!(rest.len(), 101);
}

#[tokio::test]
async fn submit_rejects_invalid_requests() {
    let p = Scripted::new(vec![]);
    let k = kernel_with(p, |_| {}).await;
    let mut r = req();
    r.messages.clear();
    assert!(matches!(
        k.submit(r, CancellationToken::new()),
        Err(NexusError::InvalidRequest(_))
    ));
    let mut r = req();
    r.schema_version = "nexus.v9".into();
    assert!(k.submit(r, CancellationToken::new()).is_err());
    let r = Request::user_text("x", "unknown-model", "hi");
    assert!(matches!(
        k.submit(r, CancellationToken::new()),
        Err(NexusError::ModelNotFound(_))
    ));
}
