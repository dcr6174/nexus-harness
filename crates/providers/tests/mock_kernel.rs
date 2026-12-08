//! Mock adapter driven through the kernel: completion, cancellation, timeout.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use nexus_core::config::NexusConfig;
use nexus_core::types::{Event, FinishReason, Request};
use nexus_core::{ErrorKind, Kernel, Provider};
use nexus_providers::mock::MockProvider;
use tokio_util::sync::CancellationToken;

async fn setup() -> (Kernel, Arc<MockProvider>) {
    let mut cfg = NexusConfig::default();
    cfg.kernel.retry.base_delay_ms = 1;
    cfg.kernel.retry.max_delay_ms = 5;
    let mock = Arc::new(MockProvider::with_builtin_models("mock", Duration::ZERO));
    let kernel = Kernel::new(&cfg, vec![mock.clone() as Arc<dyn Provider>])
        .await
        .expect("kernel");
    (kernel, mock)
}

fn text_of(events: &[Event]) -> String {
    events
        .iter()
        .filter_map(|e| match e {
            Event::TextDelta { text } => Some(text.as_str()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn normal_completion() {
    let (k, _) = setup().await;
    let run = k
        .submit(
            Request::user_text("r", "mock", "hello"),
            CancellationToken::new(),
        )
        .expect("submit");
    let events: Vec<Event> = run.collect().await;
    assert_eq!(text_of(&events), "You said: hello");
    assert!(matches!(events.first(), Some(Event::Started { .. })));
    assert!(matches!(events[events.len() - 2], Event::Usage(_)));
    assert!(matches!(
        events.last(),
        Some(Event::Completed {
            finish_reason: FinishReason::Stop,
            attempts: 1,
            ..
        })
    ));
}

#[tokio::test]
async fn cancellation_tears_down_mock_stream() {
    let (k, mock) = setup().await;
    let cancel = CancellationToken::new();
    let mut run = k
        .submit(
            Request::user_text("r", "mock-slow", "one two three four five six"),
            cancel.clone(),
        )
        .expect("submit");
    assert!(matches!(
        run.next_event().await,
        Some(Event::Started { .. })
    ));
    assert!(matches!(
        run.next_event().await,
        Some(Event::TextDelta { .. })
    ));
    assert_eq!(mock.active_streams(), 1);
    cancel.cancel();
    let last = run.next_event().await;
    assert!(matches!(
        last,
        Some(Event::Failed { ref error, .. }) if error.kind == ErrorKind::Cancelled
    ));
    assert_eq!(mock.active_streams(), 0);
}

#[tokio::test]
async fn deadline_times_out_hanging_mock() {
    let (k, mock) = setup().await;
    let mut req = Request::user_text("r", "mock-hang", "hello there");
    req.deadline_ms = Some(100);
    let started = std::time::Instant::now();
    let events: Vec<Event> = k
        .submit(req, CancellationToken::new())
        .expect("submit")
        .collect()
        .await;
    assert!(started.elapsed() >= Duration::from_millis(100));
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(matches!(
        events.last(),
        Some(Event::Failed { error, .. }) if error.kind == ErrorKind::Timeout
    ));
    assert_eq!(mock.active_streams(), 0);
}

#[tokio::test]
async fn flaky_mock_is_retried_and_mid_stream_failure_is_not() {
    let (k, _) = setup().await;
    let flaky: Vec<Event> = k
        .submit(
            Request::user_text("r", "mock-flaky", "hi"),
            CancellationToken::new(),
        )
        .expect("submit")
        .collect()
        .await;
    assert!(matches!(
        flaky.last(),
        Some(Event::Completed { attempts: 2, .. })
    ));

    let mid: Vec<Event> = k
        .submit(
            Request::user_text("r", "mock-fail-mid", "a b c d"),
            CancellationToken::new(),
        )
        .expect("submit")
        .collect()
        .await;
    assert_eq!(text_of(&mid), "You said: ");
    assert!(matches!(
        mid.last(),
        Some(Event::Failed { error, attempts: 1 }) if error.kind == ErrorKind::Provider
    ));
}

#[tokio::test]
async fn rate_limit_reports_retry_after() {
    let (k, _) = setup().await;
    let mut req = Request::user_text("r", "mock-rate-limited", "hi");
    // Retry-After (1 s) does not fit in the deadline, so the kernel fails fast.
    req.deadline_ms = Some(500);
    let events: Vec<Event> = k
        .submit(req, CancellationToken::new())
        .expect("submit")
        .collect()
        .await;
    assert!(matches!(
        events.last(),
        Some(Event::Failed { error, attempts: 1 })
            if error.kind == ErrorKind::RateLimited && error.retry_after_ms == Some(1000)
    ));
}
