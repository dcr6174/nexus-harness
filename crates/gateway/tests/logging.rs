//! Log redaction test. Lives in its own test binary because tracing's
//! per-callsite interest cache is process-global: a thread-local subscriber
//! would miss events if other tests ran concurrently in the same process.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus_core::Provider;
use nexus_core::config::NexusConfig;
use nexus_core::redact::Secret;
use nexus_gateway::{AppState, bind, serve};
use nexus_providers::mock::MockProvider;
use serde_json::json;

/// Captures formatted tracing output in memory.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("lock").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "current_thread")]
async fn secrets_never_appear_in_logs() {
    let capture = Capture::default();
    let writer = capture.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let secret = "nexus-test-SECRET-value-123";
    let mock = Arc::new(MockProvider::with_builtin_models("mock", Duration::ZERO));
    let state = AppState::with_providers(
        &NexusConfig::default(),
        vec![mock as Arc<dyn Provider>],
        vec![Secret::new(secret)],
    )
    .await
    .expect("state");
    let (listener, addr) = bind("127.0.0.1:0").await.expect("bind");
    let base = format!("http://{addr}");
    let (_tx, rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(serve(listener, state, async {
        let _ = rx.await;
    }));
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("client");
    let ok = client
        .post(format!("{}/v1/chat/completions", base))
        .bearer_auth(secret)
        .json(&json!({"model": "mock", "messages": [{"role": "user", "content": "hi"}], "stream": true}))
        .send()
        .await
        .expect("send");
    assert_eq!(ok.status(), 200);
    let _ = ok.text().await;
    let denied = client
        .get(format!("{}/v1/models", base))
        .bearer_auth(format!("{secret}-wrong"))
        .send()
        .await
        .expect("send");
    assert_eq!(denied.status(), 401);

    let logs = String::from_utf8(capture.0.lock().expect("lock").clone()).expect("utf8");
    assert!(
        logs.contains("run completed"),
        "expected kernel logs, got:\n{logs}"
    );
    assert!(!logs.contains(secret), "secret leaked into logs:\n{logs}");
    assert!(
        !logs.to_ascii_lowercase().contains("bearer"),
        "auth header leaked:\n{logs}"
    );
}
