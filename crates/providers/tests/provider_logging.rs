//! Provider API keys must never reach logs, even at TRACE level with HTTP
//! client internals enabled. Separate test binary: tracing's callsite
//! interest cache is process-global.

mod common;

use std::sync::{Arc, Mutex};

use common::{Canned, stub};
use futures::StreamExt;
use nexus_core::config::{NexusConfig, ProviderConfig, ProviderKind};
use nexus_core::redact::Secret;
use nexus_core::types::{Event, Request};
use nexus_core::{Kernel, Provider};
use nexus_providers::anthropic::AnthropicProvider;
use tokio_util::sync::CancellationToken;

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
async fn api_key_is_not_logged() {
    let capture = Capture::default();
    let writer = capture.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let key = "sk-ant-LOGGING-TEST-SECRET-42";
    let s = stub(
        "/v1/messages",
        vec![
            Canned::json(503, "{}"),
            Canned::sse(include_str!("fixtures/anthropic_text.sse")),
        ],
    )
    .await;
    let p = AnthropicProvider::new(
        "anthropic",
        Some(s.base.clone()),
        Some(Secret::new(key)),
        "ANTHROPIC_API_KEY",
        vec!["claude-sonnet-5-5".into()],
        None,
    )
    .expect("provider")
    .with_client(
        reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("client"),
    );
    let mut cfg = NexusConfig {
        providers: vec![ProviderConfig {
            kind: ProviderKind::Anthropic,
            ..ProviderConfig::mock("anthropic")
        }],
        ..NexusConfig::default()
    };
    cfg.kernel.retry.base_delay_ms = 1;
    let k = Kernel::new(&cfg, vec![Arc::new(p) as Arc<dyn Provider>])
        .await
        .expect("kernel");
    let events: Vec<Event> = k
        .submit(
            Request::user_text("r", "claude-sonnet-5-5", "hi"),
            CancellationToken::new(),
        )
        .expect("submit")
        .collect()
        .await;
    assert!(matches!(
        events.last(),
        Some(Event::Completed { attempts: 2, .. })
    ));

    let logs = String::from_utf8(capture.0.lock().expect("lock").clone()).expect("utf8");
    assert!(
        logs.contains("retrying"),
        "expected retry log, got:\n{logs}"
    );
    assert!(!logs.contains(key), "API key leaked into logs:\n{logs}");
}
