//! Anthropic adapter against an in-process stub replaying SSE fixtures.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Canned, stub};
use futures::StreamExt;
use nexus_core::config::{NexusConfig, ProviderConfig, ProviderKind};
use nexus_core::redact::Secret;
use nexus_core::types::*;
use nexus_core::{ErrorKind, Kernel, NexusError, Provider};
use nexus_providers::anthropic::AnthropicProvider;
use serde_json::json;
use tokio_util::sync::CancellationToken;

const KEY: &str = "sk-ant-test-FIXTURE-KEY";

fn provider(base: &str, key: Option<&str>) -> AnthropicProvider {
    AnthropicProvider::new(
        "anthropic",
        Some(base.to_string()),
        key.map(Secret::new),
        "ANTHROPIC_API_KEY",
        vec!["claude-sonnet-5-5".into()],
        Some(512),
    )
    .expect("provider")
    .with_client(
        reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("client"),
    )
}

async fn collect(p: &AnthropicProvider, req: Request) -> Result<Vec<Event>, NexusError> {
    let s = p.stream(req).await?;
    s.collect::<Vec<_>>().await.into_iter().collect()
}

fn req() -> Request {
    let mut r = Request::user_text("r1", "claude-sonnet-5-5", "hi");
    r.messages
        .insert(0, Message::text(Role::System, "be brief"));
    r
}

#[tokio::test]
async fn streams_text_and_maps_usage_and_stop_reason() {
    let s = stub(
        "/v1/messages",
        vec![Canned::sse(include_str!("fixtures/anthropic_text.sse"))],
    )
    .await;
    let events = collect(&provider(&s.base, Some(KEY)), req())
        .await
        .expect("events");

    assert!(matches!(&events[0], Event::Started { id, .. } if id == "msg_fixture_01"));
    let text: String = events
        .iter()
        .filter_map(|e| match e {
            Event::TextDelta { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text, "Hello from the fixture.");
    let usage = events
        .iter()
        .find_map(|e| match e {
            Event::Usage(u) => Some(u.clone()),
            _ => None,
        })
        .expect("usage");
    assert_eq!(usage.input_tokens, 30, "input + cache_read");
    assert_eq!(usage.output_tokens, 12);
    assert_eq!(
        usage.raw.as_ref().expect("raw")["cache_read_input_tokens"],
        5
    );
    assert_eq!(
        events.last(),
        Some(&Event::Completed {
            finish_reason: FinishReason::Stop,
            raw_finish_reason: Some("end_turn".into()),
            attempts: 0
        })
    );

    // Request mapping: headers and body shape.
    let call = s.last();
    assert_eq!(call.headers["x-api-key"], KEY);
    assert_eq!(call.headers["anthropic-version"], "2023-06-01");
    assert_eq!(call.body["model"], "claude-sonnet-5-5");
    assert_eq!(call.body["system"], "be brief");
    assert_eq!(call.body["max_tokens"], 512);
    assert_eq!(call.body["stream"], true);
    assert_eq!(
        call.body["messages"],
        json!([{"role": "user", "content": [{"type": "text", "text": "hi"}]}])
    );
}

#[tokio::test]
async fn maps_tool_use_blocks_to_tool_calls() {
    let s = stub(
        "/v1/messages",
        vec![Canned::sse(include_str!("fixtures/anthropic_tool_use.sse"))],
    )
    .await;
    let mut r = req();
    r.tools.push(ToolSpec {
        name: "get_weather".into(),
        description: Some("weather".into()),
        input_schema: json!({"type": "object"}),
        side_effects: false,
    });
    r.messages.push(Message {
        role: Role::Assistant,
        content: vec![ContentPart::ToolUse {
            id: "toolu_prev".into(),
            name: "get_weather".into(),
            input: json!({"location": "Oslo"}),
        }],
    });
    r.messages.push(Message {
        role: Role::Tool,
        content: vec![ContentPart::ToolResult {
            tool_use_id: "toolu_prev".into(),
            content: "cold".into(),
            is_error: false,
        }],
    });
    let events = collect(&provider(&s.base, Some(KEY)), r)
        .await
        .expect("events");
    assert!(events.contains(&Event::ToolCall {
        id: "toolu_fixture".into(),
        name: "get_weather".into(),
        arguments: json!({"location": "San Francisco"}),
    }));
    assert!(matches!(
        events.last(),
        Some(Event::Completed {
            finish_reason: FinishReason::ToolCalls,
            ..
        })
    ));
    let body = s.last().body;
    assert_eq!(body["tools"][0]["name"], "get_weather");
    assert_eq!(body["messages"][1]["content"][0]["type"], "tool_use");
    assert_eq!(body["messages"][2]["role"], "user");
    assert_eq!(body["messages"][2]["content"][0]["type"], "tool_result");
}

#[tokio::test]
async fn http_errors_are_typed() {
    let cases = vec![
        (
            Canned::json(
                429,
                r#"{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}"#,
            )
            .header("retry-after", "7"),
            ErrorKind::RateLimited,
            true,
        ),
        (
            Canned::json(
                529,
                r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#,
            ),
            ErrorKind::Provider,
            true,
        ),
        (Canned::json(500, "{}"), ErrorKind::Provider, true),
        (
            Canned::json(
                400,
                r#"{"type":"error","error":{"type":"invalid_request_error","message":"bad"}}"#,
            ),
            ErrorKind::InvalidRequest,
            false,
        ),
        (
            Canned::json(
                401,
                r#"{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}"#,
            ),
            ErrorKind::Provider,
            false,
        ),
    ];
    for (canned, kind, retryable) in cases {
        let status = canned.status;
        let s = stub("/v1/messages", vec![canned]).await;
        let err = match provider(&s.base, Some(KEY)).stream(req()).await {
            Err(e) => e,
            Ok(_) => panic!("HTTP {status} should fail"),
        };
        assert_eq!(err.kind(), kind, "HTTP {status}");
        assert_eq!(err.is_retryable(), retryable, "HTTP {status}");
        if status == 429 {
            assert_eq!(err.retry_after(), Some(Duration::from_secs(7)));
        }
        assert!(!err.to_string().contains(KEY));
    }
}

#[tokio::test]
async fn midstream_error_event_is_transient_provider_error() {
    let s = stub(
        "/v1/messages",
        vec![Canned::sse(include_str!(
            "fixtures/anthropic_overloaded_midstream.sse"
        ))],
    )
    .await;
    let items: Vec<_> = provider(&s.base, Some(KEY))
        .stream(req())
        .await
        .expect("stream")
        .collect()
        .await;
    assert!(matches!(&items[1], Ok(Event::TextDelta { text }) if text == "Partial"));
    assert!(matches!(
        items.last(),
        Some(Err(NexusError::Provider {
            transient: true,
            ..
        }))
    ));
}

#[tokio::test]
async fn missing_key_fails_without_network_and_reports_degraded() {
    let s = stub("/v1/messages", vec![Canned::sse("")]).await;
    let p = provider(&s.base, None);
    assert!(matches!(p.health().await, Health::Degraded { .. }));
    let err = match p.stream(req()).await {
        Err(e) => e,
        Ok(_) => panic!("must fail without key"),
    };
    assert!(err.to_string().contains("ANTHROPIC_API_KEY"));
    assert_eq!(s.calls(), 0);
}

#[tokio::test]
async fn debug_output_redacts_key() {
    let p = provider("http://127.0.0.1:9", Some(KEY));
    assert!(!format!("{p:?}").contains(KEY));
}

async fn kernel_for(base: &str) -> Kernel {
    let mut cfg = NexusConfig {
        providers: vec![ProviderConfig {
            kind: ProviderKind::Anthropic,
            models: vec!["claude-sonnet-5-5".into()],
            ..ProviderConfig::mock("anthropic")
        }],
        ..NexusConfig::default()
    };
    cfg.kernel.retry.base_delay_ms = 1;
    cfg.kernel.retry.max_delay_ms = 5;
    Kernel::new(
        &cfg,
        vec![Arc::new(provider(base, Some(KEY))) as Arc<dyn Provider>],
    )
    .await
    .expect("kernel")
}

#[tokio::test]
async fn kernel_retries_5xx_then_succeeds() {
    let s = stub(
        "/v1/messages",
        vec![
            Canned::json(503, "{}"),
            Canned::sse(include_str!("fixtures/anthropic_text.sse")),
        ],
    )
    .await;
    let k = kernel_for(&s.base).await;
    let events: Vec<Event> = k
        .submit(req(), CancellationToken::new())
        .expect("submit")
        .collect()
        .await;
    assert_eq!(s.calls(), 2);
    assert!(matches!(
        events.last(),
        Some(Event::Completed { attempts: 2, .. })
    ));
}

#[tokio::test]
async fn kernel_does_not_retry_4xx() {
    let s = stub("/v1/messages", vec![Canned::json(400, "{}")]).await;
    let k = kernel_for(&s.base).await;
    let events: Vec<Event> = k
        .submit(req(), CancellationToken::new())
        .expect("submit")
        .collect()
        .await;
    assert_eq!(s.calls(), 1);
    assert!(matches!(
        events.last(),
        Some(Event::Failed { error, attempts: 1 }) if error.kind == ErrorKind::InvalidRequest
    ));
}

#[tokio::test]
async fn kernel_honors_retry_after_on_429() {
    let s = stub(
        "/v1/messages",
        vec![
            Canned::json(
                429,
                r#"{"error":{"type":"rate_limit_error","message":"slow"}}"#,
            )
            .header("retry-after", "0.2"),
            Canned::sse(include_str!("fixtures/anthropic_text.sse")),
        ],
    )
    .await;
    let k = kernel_for(&s.base).await;
    let started = std::time::Instant::now();
    let events: Vec<Event> = k
        .submit(req(), CancellationToken::new())
        .expect("submit")
        .collect()
        .await;
    assert!(
        started.elapsed() >= Duration::from_millis(200),
        "Retry-After not honored"
    );
    assert_eq!(s.calls(), 2);
    assert!(matches!(
        events.last(),
        Some(Event::Completed { attempts: 2, .. })
    ));
}
