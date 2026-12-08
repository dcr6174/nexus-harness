//! OpenAI-compatible adapter against an in-process stub replaying SSE fixtures.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Canned, stub};
use futures::StreamExt;
use nexus_core::config::{NexusConfig, ProviderConfig, ProviderKind};
use nexus_core::redact::Secret;
use nexus_core::types::*;
use nexus_core::{ErrorKind, Kernel, NexusError, Provider};
use nexus_providers::openai::OpenAiCompatProvider;
use serde_json::json;
use tokio_util::sync::CancellationToken;

const KEY: &str = "sk-openai-test-FIXTURE-KEY";

fn provider(base: &str, key: Option<&str>, field: Option<&str>) -> OpenAiCompatProvider {
    OpenAiCompatProvider::new(
        "openai",
        Some(format!("{base}/v1")),
        key.map(Secret::new),
        None,
        vec!["gpt-example".into()],
        field.map(str::to_string),
    )
    .expect("provider")
    .with_client(
        reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("client"),
    )
}

async fn collect(p: &OpenAiCompatProvider, req: Request) -> Result<Vec<Event>, NexusError> {
    let s = p.stream(req).await?;
    s.collect::<Vec<_>>().await.into_iter().collect()
}

fn req() -> Request {
    let mut r = Request::user_text("r1", "gpt-example", "hi");
    r.messages
        .insert(0, Message::text(Role::System, "be brief"));
    r.max_output_tokens = Some(64);
    r
}

#[tokio::test]
async fn streams_text_with_usage_and_bearer_auth() {
    let s = stub(
        "/v1/chat/completions",
        vec![Canned::sse(include_str!("fixtures/openai_text.sse"))],
    )
    .await;
    let events = collect(&provider(&s.base, Some(KEY), None), req())
        .await
        .expect("events");
    assert!(matches!(&events[0], Event::Started { id, .. } if id == "chatcmpl-fixture1"));
    let text: String = events
        .iter()
        .filter_map(|e| match e {
            Event::TextDelta { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text, "Hello world");
    let usage = events
        .iter()
        .find_map(|e| match e {
            Event::Usage(u) => Some(u.clone()),
            _ => None,
        })
        .expect("usage");
    assert_eq!((usage.input_tokens, usage.output_tokens), (9, 2));
    assert_eq!(
        usage.raw.expect("raw")["prompt_tokens_details"]["cached_tokens"],
        0
    );
    assert_eq!(
        events.last(),
        Some(&Event::Completed {
            finish_reason: FinishReason::Stop,
            raw_finish_reason: Some("stop".into()),
            attempts: 0
        })
    );
    let call = s.last();
    assert_eq!(call.headers["authorization"], format!("Bearer {KEY}"));
    assert_eq!(call.body["stream"], true);
    assert_eq!(call.body["stream_options"]["include_usage"], true);
    assert_eq!(call.body["max_tokens"], 64);
    assert_eq!(
        call.body["messages"],
        json!([{"role": "system", "content": "be brief"}, {"role": "user", "content": "hi"}])
    );
}

#[tokio::test]
async fn keyless_servers_and_max_completion_tokens() {
    let s = stub(
        "/v1/chat/completions",
        vec![Canned::sse(include_str!("fixtures/openai_text.sse"))],
    )
    .await;
    let p = provider(&s.base, None, Some("max_completion_tokens"));
    collect(&p, req()).await.expect("events");
    let call = s.last();
    assert!(!call.headers.contains_key("authorization"));
    assert_eq!(call.body["max_completion_tokens"], 64);
    assert!(call.body.get("max_tokens").is_none());
    assert_eq!(p.health().await, Health::Ok);
}

#[tokio::test]
async fn accumulates_tool_call_fragments() {
    let s = stub(
        "/v1/chat/completions",
        vec![Canned::sse(include_str!("fixtures/openai_tool_calls.sse"))],
    )
    .await;
    let mut r = req();
    r.tools.push(ToolSpec {
        name: "get_weather".into(),
        description: None,
        input_schema: json!({"type": "object"}),
        side_effects: false,
    });
    r.messages.push(Message {
        role: Role::Assistant,
        content: vec![ContentPart::ToolUse {
            id: "call_prev".into(),
            name: "get_weather".into(),
            input: json!({"location": "Oslo"}),
        }],
    });
    r.messages.push(Message {
        role: Role::Tool,
        content: vec![ContentPart::ToolResult {
            tool_use_id: "call_prev".into(),
            content: "cold".into(),
            is_error: false,
        }],
    });
    let events = collect(&provider(&s.base, None, None), r)
        .await
        .expect("events");
    assert!(events.contains(&Event::ToolCall {
        id: "call_fixture".into(),
        name: "get_weather".into(),
        arguments: json!({"location": "Paris"}),
    }));
    assert!(matches!(
        events.last(),
        Some(Event::Completed {
            finish_reason: FinishReason::ToolCalls,
            ..
        })
    ));
    let body = s.last().body;
    assert_eq!(body["tools"][0]["type"], "function");
    assert_eq!(body["tools"][0]["function"]["name"], "get_weather");
    assert_eq!(body["messages"][2]["tool_calls"][0]["id"], "call_prev");
    assert_eq!(
        body["messages"][3],
        json!({"role": "tool", "tool_call_id": "call_prev", "content": "cold"})
    );
}

#[tokio::test]
async fn http_errors_are_typed() {
    let cases = vec![
        (
            Canned::json(429, r#"{"error":{"message":"Rate limit reached","type":"requests","code":"rate_limit_exceeded"}}"#)
                .header("retry-after-ms", "1500"),
            ErrorKind::RateLimited,
            true,
        ),
        (
            Canned::json(429, r#"{"error":{"message":"You exceeded your current quota","type":"insufficient_quota","code":"insufficient_quota"}}"#),
            ErrorKind::Quota,
            false,
        ),
        (Canned::json(502, "bad gateway"), ErrorKind::Provider, true),
        (
            Canned::json(404, r#"{"error":{"message":"model not found"}}"#),
            ErrorKind::InvalidRequest,
            false,
        ),
    ];
    for (canned, kind, retryable) in cases {
        let status = canned.status;
        let s = stub("/v1/chat/completions", vec![canned]).await;
        let err = match provider(&s.base, Some(KEY), None).stream(req()).await {
            Err(e) => e,
            Ok(_) => panic!("HTTP {status} should fail"),
        };
        assert_eq!(err.kind(), kind, "HTTP {status}: {err}");
        assert_eq!(err.is_retryable(), retryable, "HTTP {status}");
        if kind == ErrorKind::RateLimited {
            assert_eq!(err.retry_after(), Some(Duration::from_millis(1500)));
        }
    }
}

#[tokio::test]
async fn in_stream_error_object_fails_the_stream() {
    let body = "data: {\"id\":\"x\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"a\"},\"finish_reason\":null}]}\n\n\
                data: {\"error\":{\"message\":\"upstream exploded\"}}\n\n";
    let s = stub("/v1/chat/completions", vec![Canned::sse(body)]).await;
    let items: Vec<_> = provider(&s.base, None, None)
        .stream(req())
        .await
        .expect("stream")
        .collect()
        .await;
    assert!(
        matches!(items.last(), Some(Err(NexusError::Provider { message, .. })) if message.contains("exploded"))
    );
}

#[tokio::test]
async fn tolerates_missing_done_after_finish_reason() {
    let body = include_str!("fixtures/openai_text.sse").replace("data: [DONE]\n", "");
    let s = stub("/v1/chat/completions", vec![Canned::sse(&body)]).await;
    let events = collect(&provider(&s.base, None, None), req())
        .await
        .expect("events");
    assert!(matches!(
        events.last(),
        Some(Event::Completed {
            finish_reason: FinishReason::Stop,
            ..
        })
    ));
}

#[tokio::test]
async fn kernel_retries_5xx_but_not_quota() {
    let s = stub(
        "/v1/chat/completions",
        vec![
            Canned::json(500, "{}"),
            Canned::sse(include_str!("fixtures/openai_text.sse")),
        ],
    )
    .await;
    let mut cfg = NexusConfig {
        providers: vec![ProviderConfig {
            kind: ProviderKind::OpenaiCompatible,
            models: vec!["gpt-example".into()],
            ..ProviderConfig::mock("openai")
        }],
        ..NexusConfig::default()
    };
    cfg.kernel.retry.base_delay_ms = 1;
    let k = Kernel::new(
        &cfg,
        vec![Arc::new(provider(&s.base, None, None)) as Arc<dyn Provider>],
    )
    .await
    .expect("kernel");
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

    let q = stub(
        "/v1/chat/completions",
        vec![Canned::json(
            429,
            r#"{"error":{"message":"quota","code":"insufficient_quota"}}"#,
        )],
    )
    .await;
    let k = Kernel::new(
        &cfg,
        vec![Arc::new(provider(&q.base, None, None)) as Arc<dyn Provider>],
    )
    .await
    .expect("kernel");
    let events: Vec<Event> = k
        .submit(req(), CancellationToken::new())
        .expect("submit")
        .collect()
        .await;
    assert_eq!(q.calls(), 1);
    assert!(matches!(
        events.last(),
        Some(Event::Failed { error, attempts: 1 }) if error.kind == ErrorKind::Quota
    ));
}
