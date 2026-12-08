//! End-to-end gateway tests: real HTTP on an ephemeral port, mock provider.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use nexus_core::Provider;
use nexus_core::config::NexusConfig;
use nexus_core::redact::Secret;
use nexus_gateway::{AppState, bind, serve};
use nexus_providers::mock::MockProvider;
use serde_json::{Value, json};

struct TestServer {
    base: String,
    mock: Arc<MockProvider>,
    _shutdown: tokio::sync::oneshot::Sender<()>,
}

async fn spawn_with(config: NexusConfig, keys: Vec<&str>) -> TestServer {
    let mock = Arc::new(MockProvider::with_builtin_models("mock", Duration::ZERO));
    let state = AppState::with_providers(
        &config,
        vec![mock.clone() as Arc<dyn Provider>],
        keys.into_iter().map(Secret::new).collect(),
    )
    .await
    .expect("state");
    let (listener, addr) = bind("127.0.0.1:0").await.expect("bind");
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(serve(listener, state, async {
        let _ = rx.await;
    }));
    TestServer {
        base: format!("http://{addr}"),
        mock,
        _shutdown: tx,
    }
}

async fn spawn() -> TestServer {
    let mut cfg = NexusConfig::default();
    cfg.kernel.retry.base_delay_ms = 1;
    spawn_with(cfg, vec![]).await
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("client")
}

fn chat(model: &str, text: &str, stream: bool) -> Value {
    json!({
        "model": model,
        "messages": [{"role": "user", "content": text}],
        "stream": stream,
        "stream_options": if stream { json!({"include_usage": true}) } else { Value::Null },
    })
}

/// Parse an SSE body into its `data:` payloads.
fn sse_data(body: &str) -> Vec<String> {
    body.split("\n\n")
        .filter_map(|frame| {
            let lines: Vec<&str> = frame
                .lines()
                .filter_map(|l| l.strip_prefix("data:"))
                .map(str::trim_start)
                .collect();
            (!lines.is_empty()).then(|| lines.join("\n"))
        })
        .collect()
}

#[tokio::test]
async fn healthz_and_models() {
    let s = spawn().await;
    let health: Value = client()
        .get(format!("{}/healthz", s.base))
        .send()
        .await
        .expect("send")
        .json()
        .await
        .expect("json");
    assert_eq!(health["status"], "ok");
    assert_eq!(health["providers"]["mock"]["status"], "ok");

    let models: Value = client()
        .get(format!("{}/v1/models", s.base))
        .send()
        .await
        .expect("send")
        .json()
        .await
        .expect("json");
    let ids: Vec<&str> = models["data"]
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(
        ids.contains(&"mock") && ids.contains(&"mock-hang"),
        "{ids:?}"
    );
}

#[tokio::test]
async fn non_streaming_completion() {
    let s = spawn().await;
    let resp = client()
        .post(format!("{}/v1/chat/completions", s.base))
        .json(&chat("mock", "hello world", false))
        .send()
        .await
        .expect("send");
    assert_eq!(resp.status(), 200);
    assert!(resp.headers().contains_key("x-request-id"));
    let body: Value = resp.json().await.expect("json");
    assert_eq!(body["object"], "chat.completion");
    assert_eq!(
        body["choices"][0]["message"]["content"],
        "You said: hello world"
    );
    assert_eq!(body["choices"][0]["finish_reason"], "stop");
    assert_eq!(body["usage"]["prompt_tokens"], 2);
    assert_eq!(body["usage"]["completion_tokens"], 4);
    assert_eq!(body["nexus"]["provider"], "mock");
    assert_eq!(body["nexus"]["attempts"], 1);
    assert_eq!(body["nexus"]["raw_finish_reason"], "mock_stop");
}

#[tokio::test]
async fn streaming_completion_over_sse() {
    let s = spawn().await;
    let resp = client()
        .post(format!("{}/v1/chat/completions", s.base))
        .json(&chat("mock", "stream me please", true))
        .send()
        .await
        .expect("send");
    assert_eq!(resp.status(), 200);
    assert!(
        resp.headers()["content-type"]
            .to_str()
            .expect("ct")
            .starts_with("text/event-stream")
    );
    let body = resp.text().await.expect("body");
    let data = sse_data(&body);
    assert_eq!(data.last().map(String::as_str), Some("[DONE]"));
    let chunks: Vec<Value> = data[..data.len() - 1]
        .iter()
        .map(|d| serde_json::from_str(d).expect("chunk json"))
        .collect();
    assert_eq!(chunks[0]["choices"][0]["delta"]["role"], "assistant");
    let text: String = chunks
        .iter()
        .filter_map(|c| c["choices"][0]["delta"]["content"].as_str())
        .collect();
    assert_eq!(text, "You said: stream me please");
    let finish: Vec<&Value> = chunks
        .iter()
        .filter(|c| c["choices"][0]["finish_reason"].is_string())
        .collect();
    assert_eq!(finish.len(), 1);
    assert_eq!(finish[0]["choices"][0]["finish_reason"], "stop");
    let usage = chunks.last().expect("usage chunk");
    assert_eq!(usage["choices"], json!([]));
    assert_eq!(usage["usage"]["completion_tokens"], 5);
    assert!(
        chunks
            .iter()
            .all(|c| c["object"] == "chat.completion.chunk")
    );
}

#[tokio::test]
async fn usage_endpoint_records_runs() {
    let s = spawn().await;
    for _ in 0..2 {
        client()
            .post(format!("{}/v1/chat/completions", s.base))
            .json(&chat("mock", "a b", false))
            .send()
            .await
            .expect("send");
    }
    let u: Value = client()
        .get(format!("{}/v1/usage", s.base))
        .send()
        .await
        .expect("send")
        .json()
        .await
        .expect("json");
    assert_eq!(u["usage"]["mock/mock"]["requests"], 2);
    assert_eq!(u["usage"]["mock/mock"]["output_tokens"], 8);
}

async fn post_status(base: &str, body: Value) -> (u16, reqwest::header::HeaderMap, Value) {
    let resp = client()
        .post(format!("{base}/v1/chat/completions"))
        .json(&body)
        .send()
        .await
        .expect("send");
    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let v = resp.json().await.unwrap_or(Value::Null);
    (status, headers, v)
}

#[tokio::test]
async fn error_mapping() {
    let s = spawn().await;
    let (st, _, v) = post_status(&s.base, chat("no-such-model", "x", false)).await;
    assert_eq!(
        (st, v["error"]["code"].as_str()),
        (404, Some("model_not_found"))
    );

    let (st, _, v) = post_status(&s.base, chat("mock-fail-start", "x", true)).await;
    assert_eq!((st, v["error"]["code"].as_str()), (502, Some("provider")));

    let mut rl = chat("mock-rate-limited", "x", false);
    rl["nexus_deadline_ms"] = json!(300);
    let (st, headers, v) = post_status(&s.base, rl).await;
    assert_eq!(st, 429);
    assert_eq!(headers["retry-after"], "1");
    assert_eq!(v["error"]["retry_after_ms"], 1000);
    assert_eq!(v["error"]["message"], "rate limited: mock rate limit");

    let mut hang = chat("mock-hang", "x y", false);
    hang["nexus_deadline_ms"] = json!(100);
    let (st, _, v) = post_status(&s.base, hang).await;
    assert_eq!((st, v["error"]["code"].as_str()), (504, Some("timeout")));

    let mut bad = chat("mock", "x", false);
    bad["tools"] = json!([]);
    let (st, _, v) = post_status(&s.base, bad).await;
    assert_eq!(st, 400);
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("tools")
    );

    let resp = client()
        .post(format!("{}/v1/chat/completions", s.base))
        .header("content-type", "application/json")
        .body("{not json")
        .send()
        .await
        .expect("send");
    assert_eq!(resp.status(), 400);
}

#[tokio::test]
async fn budget_is_enforced_before_calling_provider() {
    let mut cfg = NexusConfig::default();
    cfg.prices.insert(
        "mock/mock".into(),
        nexus_core::cost::Price {
            input_per_million: 1000.0,
            output_per_million: 1000.0,
        },
    );
    let s = spawn_with(cfg, vec![]).await;
    let mut body = chat("mock", "hello", false);
    body["nexus_max_cost_usd"] = json!(0.0001);
    let (st, _, v) = post_status(&s.base, body).await;
    assert_eq!(
        (st, v["error"]["code"].as_str()),
        (402, Some("budget_exceeded"))
    );
    assert_eq!(s.mock.attempts(), 0);
}

#[tokio::test]
async fn mid_stream_failure_is_reported_in_band_without_done() {
    let s = spawn().await;
    let body = client()
        .post(format!("{}/v1/chat/completions", s.base))
        .json(&chat("mock-fail-mid", "a b c d", true))
        .send()
        .await
        .expect("send")
        .text()
        .await
        .expect("text");
    let data = sse_data(&body);
    assert!(!data.iter().any(|d| d == "[DONE]"));
    let last: Value = serde_json::from_str(data.last().expect("frames")).expect("json");
    assert_eq!(last["error"]["code"], "provider");
}

#[tokio::test]
async fn size_limits() {
    let mut cfg = NexusConfig::default();
    cfg.server.max_body_bytes = 2048;
    cfg.server.max_messages = 2;
    cfg.server.max_input_chars = 100;
    let s = spawn_with(cfg, vec![]).await;
    let (st, _, _) = post_status(&s.base, chat("mock", &"x".repeat(4096), false)).await;
    assert_eq!(st, 413);
    let (st, _, _) = post_status(&s.base, chat("mock", &"x".repeat(500), false)).await;
    assert_eq!(st, 413);
    let many = json!({"model": "mock", "messages": [
        {"role": "user", "content": "a"}, {"role": "user", "content": "b"}, {"role": "user", "content": "c"}
    ]});
    let (st, _, _) = post_status(&s.base, many).await;
    assert_eq!(st, 400);
}

#[tokio::test]
async fn api_key_auth() {
    let s = spawn_with(NexusConfig::default(), vec!["k-one", "k-two"]).await;
    let url = format!("{}/v1/models", s.base);
    assert_eq!(client().get(&url).send().await.expect("send").status(), 401);
    assert_eq!(
        client()
            .get(&url)
            .bearer_auth("wrong")
            .send()
            .await
            .expect("send")
            .status(),
        401
    );
    assert_eq!(
        client()
            .get(&url)
            .bearer_auth("k-two")
            .send()
            .await
            .expect("send")
            .status(),
        200
    );
    // Liveness stays open for orchestrator health checks.
    assert_eq!(
        client()
            .get(format!("{}/healthz", s.base))
            .send()
            .await
            .expect("send")
            .status(),
        200
    );
}

#[tokio::test]
async fn client_disconnect_cancels_upstream() {
    let s = spawn().await;
    let resp = client()
        .post(format!("{}/v1/chat/completions", s.base))
        .json(&chat(
            "mock-slow",
            "one two three four five six seven eight",
            true,
        ))
        .send()
        .await
        .expect("send");
    let mut body = resp.bytes_stream();
    let first = body.next().await.expect("first frame").expect("bytes");
    assert!(!first.is_empty());
    assert_eq!(s.mock.active_streams(), 1);
    drop(body);
    for _ in 0..100 {
        if s.mock.active_streams() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("upstream mock stream still active after client disconnect");
}
