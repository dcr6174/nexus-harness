//! HTTP gateway for NEXUS.
//!
//! Endpoints:
//! - `GET /healthz`: liveness plus per-provider readiness (never calls a model).
//! - `GET /v1/models`: routable model ids (OpenAI list shape).
//! - `POST /v1/chat/completions`: OpenAI-compatible subset, SSE when `stream: true`.
//! - `GET /v1/usage`: in-memory usage totals per `provider/model`.
//!
//! `/v1/*` requires `Authorization: Bearer <key>` when `NEXUS_API_KEYS` is set.

pub mod auth;
pub mod compat;
pub mod error;

use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderValue, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::serve::ListenerExt;
use axum::{Json, Router, middleware};
use bytes::Bytes;
use futures::{Stream, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tower_http::trace::TraceLayer;
use tracing::info;

use nexus_core::config::{NexusConfig, ServerConfig};
use nexus_core::redact::Secret;
use nexus_core::types::{Event, FinishReason, Usage};
use nexus_core::{Kernel, Provider, Run};

use crate::compat::{ChatCompletion, ChatCompletionRequest, ChunkWriter, usage_json};
use crate::error::ApiError;

/// Errors starting the gateway.
#[derive(Debug, thiserror::Error)]
pub enum GatewayError {
    #[error(transparent)]
    Config(#[from] nexus_core::config::ConfigError),
    #[error(transparent)]
    Build(#[from] nexus_providers::BuildError),
    #[error("cannot bind {addr}: {source}")]
    Bind {
        addr: String,
        source: std::io::Error,
    },
    #[error("server error: {0}")]
    Serve(std::io::Error),
}

/// Shared, immutable gateway state.
#[derive(Clone)]
pub struct AppState {
    pub kernel: Arc<Kernel>,
    pub api_keys: Arc<Vec<Secret>>,
    pub limits: Arc<ServerConfig>,
}

impl AppState {
    /// Build state from config: instantiate adapters and the kernel.
    pub async fn from_config(
        config: &NexusConfig,
        api_keys: Vec<Secret>,
    ) -> Result<Self, GatewayError> {
        let providers = nexus_providers::build_providers(config)?;
        Self::with_providers(config, providers, api_keys).await
    }

    /// Build state with explicit adapter instances (tests, benchmarks).
    pub async fn with_providers(
        config: &NexusConfig,
        providers: Vec<Arc<dyn Provider>>,
        api_keys: Vec<Secret>,
    ) -> Result<Self, GatewayError> {
        let kernel = Kernel::new(config, providers).await?;
        Ok(Self {
            kernel: Arc::new(kernel),
            api_keys: Arc::new(api_keys),
            limits: Arc::new(config.server.clone()),
        })
    }
}

/// The axum application.
pub fn app(state: AppState) -> Router {
    let v1 = Router::new()
        .route("/v1/models", get(list_models))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/usage", get(usage))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth::require_api_key,
        ));
    Router::new()
        .route("/healthz", get(healthz))
        .merge(v1)
        .layer(DefaultBodyLimit::max(state.limits.max_body_bytes))
        // Default TraceLayer spans record method, URI and status only, never headers.
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

/// Load configuration: an explicit path, else `NEXUS_CONFIG`, else
/// `./nexus.toml` if it exists, else the built-in mock-only defaults.
pub fn load_config(
    explicit: Option<&std::path::Path>,
) -> Result<NexusConfig, nexus_core::config::ConfigError> {
    let env = std::env::var_os("NEXUS_CONFIG").map(std::path::PathBuf::from);
    match explicit.map(std::path::Path::to_path_buf).or(env) {
        Some(p) => NexusConfig::load(&p),
        None if std::path::Path::new("nexus.toml").exists() => {
            NexusConfig::load("nexus.toml".as_ref())
        }
        None => Ok(NexusConfig::default()),
    }
}

/// Bind `addr` and return the listener with its resolved local address.
pub async fn bind(addr: &str) -> Result<(TcpListener, SocketAddr), GatewayError> {
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|source| GatewayError::Bind {
            addr: addr.to_string(),
            source,
        })?;
    let local = listener.local_addr().map_err(GatewayError::Serve)?;
    Ok((listener, local))
}

/// Serve until `shutdown` resolves, then drain gracefully.
pub async fn serve(
    listener: TcpListener,
    state: AppState,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), GatewayError> {
    // TCP_NODELAY: SSE frames are small; without it Nagle's algorithm plus
    // delayed ACKs can hold the final frames back by ~40 ms.
    let listener = listener.tap_io(|tcp| {
        if let Err(e) = tcp.set_nodelay(true) {
            tracing::debug!(error = %e, "failed to set TCP_NODELAY");
        }
    });
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown)
        .await
        .map_err(GatewayError::Serve)
}

/// Resolves on Ctrl-C or SIGTERM.
pub async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => futures::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = futures::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = term => {},
    }
    info!("shutdown signal received");
}

/// Install a `tracing` subscriber honoring `RUST_LOG` (default `info`).
/// Logs never include request bodies, prompts or credentials.
pub fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
        .try_init();
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

async fn healthz(State(state): State<AppState>) -> Json<Value> {
    let mut providers = serde_json::Map::new();
    for p in state.kernel.providers() {
        providers.insert(
            p.name().to_string(),
            serde_json::to_value(p.health().await).unwrap_or(Value::Null),
        );
    }
    Json(json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
        "schema_version": nexus_core::SCHEMA_VERSION,
        "providers": providers,
    }))
}

async fn list_models(State(state): State<AppState>) -> Json<Value> {
    let data: Vec<Value> = state
        .kernel
        .models()
        .into_iter()
        .map(|m| {
            json!({
                "id": m.id,
                "object": "model",
                "created": 0,
                "owned_by": m.provider,
                "nexus_upstream_model": m.upstream_model,
            })
        })
        .collect();
    Json(json!({"object": "list", "data": data}))
}

async fn usage(State(state): State<AppState>) -> Json<Value> {
    Json(json!({ "usage": state.kernel.usage() }))
}

async fn chat_completions(State(state): State<AppState>, body: Bytes) -> Response {
    match handle_chat(state, body).await {
        Ok(resp) => resp,
        Err(e) => e.into_response(),
    }
}

async fn handle_chat(state: AppState, body: Bytes) -> Result<Response, ApiError> {
    let parsed: ChatCompletionRequest = serde_json::from_slice(&body)
        .map_err(|e| ApiError::invalid(format!("invalid JSON body: {e}")))?;
    let limits = &state.limits;
    if parsed.messages.len() > limits.max_messages {
        return Err(ApiError::invalid(format!(
            "too many messages: {} > {}",
            parsed.messages.len(),
            limits.max_messages
        )));
    }
    let stream = parsed.stream;
    let include_usage = parsed.include_usage();
    let run_id = uuid::Uuid::new_v4().simple().to_string();
    let request = parsed
        .into_request(run_id.clone())
        .map_err(ApiError::invalid)?;
    let chars = request.text_chars();
    if chars > limits.max_input_chars {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "invalid_request",
            format!(
                "input too large: {chars} > {} characters",
                limits.max_input_chars
            ),
        ));
    }
    let client_model = request.model.clone();
    let mut run = state.kernel.submit(request, CancellationToken::new())?;

    // Wait for the first meaningful event so that failures before any output
    // become proper HTTP error statuses instead of a 200 with an error stream.
    let first = loop {
        match run.next_event().await {
            Some(Event::Started { .. }) => continue,
            Some(ev) => break ev,
            None => {
                return Err(ApiError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal",
                    "run ended without a terminal event",
                ));
            }
        }
    };
    if let Event::Failed { error, .. } = &first {
        return Err(nexus_core::NexusError::from_info(error).into());
    }

    let writer = ChunkWriter {
        id: format!("chatcmpl-{run_id}"),
        created: now_secs(),
        model: client_model,
    };
    let mut resp = if stream {
        let events = sse_stream(writer, first, run, include_usage);
        Sse::new(events)
            .keep_alive(KeepAlive::default())
            .into_response()
    } else {
        Json(collect_completion(writer, first, run).await?).into_response()
    };
    if let Ok(v) = HeaderValue::from_str(&run_id) {
        resp.headers_mut().insert("x-request-id", v);
    }
    Ok(resp)
}

fn data(v: &Value) -> SseEvent {
    SseEvent::default().data(v.to_string())
}

/// Translate kernel events to OpenAI chunks. The stream owns the [`Run`]; when
/// the client disconnects axum drops the stream, which drops the run, which
/// cancels the kernel task and aborts the upstream provider call.
fn sse_stream(
    writer: ChunkWriter,
    first: Event,
    run: Run,
    include_usage: bool,
) -> impl Stream<Item = Result<SseEvent, Infallible>> {
    let head = futures::stream::iter([Some(first)]);
    let events = head
        .chain(run.map(Some))
        .chain(futures::stream::iter([None]));
    let mut tool_index = 0usize;
    let mut sent_role = false;
    let mut failed = false;
    let mut pending_usage: Option<Usage> = None;
    events.flat_map(move |ev| {
        let mut out: Vec<SseEvent> = Vec::new();
        if !sent_role {
            sent_role = true;
            out.push(data(&writer.role()));
        }
        match ev {
            Some(Event::TextDelta { text }) => out.push(data(&writer.content(&text))),
            Some(Event::ToolCall {
                id,
                name,
                arguments,
            }) => {
                out.push(data(&writer.tool_call(tool_index, &id, &name, &arguments)));
                tool_index += 1;
            }
            // OpenAI order: finish chunk, then the usage chunk, then [DONE].
            Some(Event::Usage(u)) if include_usage => pending_usage = Some(u),
            Some(Event::Completed { finish_reason, .. }) => {
                out.push(data(&writer.finish(finish_reason)));
                if let Some(u) = pending_usage.take() {
                    out.push(data(&writer.usage(&u)));
                }
            }
            Some(Event::Failed { error, .. }) => {
                failed = true;
                let api: ApiError = nexus_core::NexusError::from_info(&error).into();
                out.push(data(&api.body()));
            }
            Some(_) => {}
            // End of run: [DONE] only after a successful completion.
            None if !failed => out.push(SseEvent::default().data("[DONE]")),
            None => {}
        }
        futures::stream::iter(out.into_iter().map(Ok))
    })
}

async fn collect_completion(
    writer: ChunkWriter,
    first: Event,
    mut run: Run,
) -> Result<ChatCompletion, ApiError> {
    let mut content = String::new();
    let mut tool_calls = Vec::new();
    let mut usage: Option<Usage> = None;
    let mut next = Some(first);
    loop {
        let Some(ev) = next.take() else {
            return Err(ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "run ended without a terminal event",
            ));
        };
        match ev {
            Event::TextDelta { text } => content.push_str(&text),
            Event::ToolCall {
                id,
                name,
                arguments,
            } => tool_calls.push(json!({
                "id": id,
                "type": "function",
                "function": {"name": name, "arguments": arguments.to_string()}
            })),
            Event::Usage(u) => usage = Some(u),
            Event::Failed { error, .. } => {
                return Err(nexus_core::NexusError::from_info(&error).into());
            }
            Event::Completed {
                finish_reason,
                raw_finish_reason,
                attempts,
            } => {
                return Ok(build_completion(
                    writer,
                    content,
                    tool_calls,
                    usage,
                    finish_reason,
                    raw_finish_reason,
                    attempts,
                    &run.route.provider,
                ));
            }
            Event::Started { .. } => {}
        }
        next = run.next_event().await;
    }
}

#[allow(clippy::too_many_arguments)]
fn build_completion(
    writer: ChunkWriter,
    content: String,
    tool_calls: Vec<Value>,
    usage: Option<Usage>,
    finish_reason: FinishReason,
    raw_finish_reason: Option<String>,
    attempts: u32,
    provider: &str,
) -> ChatCompletion {
    let mut message = json!({"role": "assistant", "content": content});
    if !tool_calls.is_empty() {
        message["tool_calls"] = Value::Array(tool_calls);
    }
    ChatCompletion {
        id: writer.id,
        object: "chat.completion",
        created: writer.created,
        model: writer.model,
        choices: vec![json!({
            "index": 0,
            "message": message,
            "finish_reason": finish_reason.as_openai(),
        })],
        usage: usage.as_ref().map(usage_json),
        nexus: json!({
            "provider": provider,
            "attempts": attempts,
            "raw_finish_reason": raw_finish_reason,
            "cost_usd": usage.as_ref().and_then(|u| u.cost_usd),
        }),
    }
}
