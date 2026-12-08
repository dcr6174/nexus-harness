//! Serialization round-trip tests for the normalized contracts.

use nexus_core::config::NexusConfig;
use nexus_core::types::*;
use nexus_core::{ErrorKind, NexusError};
use serde_json::json;

fn roundtrip<T>(value: &T) -> T
where
    T: serde::Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let text = serde_json::to_string(value).expect("serialize");
    let back: T = serde_json::from_str(&text).expect("deserialize");
    assert_eq!(&back, value, "round trip changed value: {text}");
    back
}

fn full_request() -> Request {
    Request {
        schema_version: SCHEMA_VERSION.into(),
        id: "req-1".into(),
        model: "smart".into(),
        messages: vec![
            Message::text(Role::System, "be brief"),
            Message {
                role: Role::User,
                content: vec![
                    ContentPart::Text {
                        text: "what is this?".into(),
                    },
                    ContentPart::Image {
                        source: ImageSource::Url {
                            url: "https://example.com/cat.png".into(),
                        },
                    },
                    ContentPart::Image {
                        source: ImageSource::Base64 {
                            media_type: "image/png".into(),
                            data: "iVBORw0KGgo=".into(),
                        },
                    },
                ],
            },
            Message {
                role: Role::Assistant,
                content: vec![ContentPart::ToolUse {
                    id: "call_1".into(),
                    name: "lookup".into(),
                    input: json!({"q": "cat"}),
                }],
            },
            Message {
                role: Role::Tool,
                content: vec![ContentPart::ToolResult {
                    tool_use_id: "call_1".into(),
                    content: "a cat".into(),
                    is_error: false,
                }],
            },
        ],
        tools: vec![ToolSpec {
            name: "lookup".into(),
            description: Some("search".into()),
            input_schema: json!({"type": "object", "properties": {"q": {"type": "string"}}}),
            side_effects: false,
        }],
        deadline_ms: Some(30_000),
        max_output_tokens: Some(256),
        temperature: Some(0.2),
        budget: Some(Budget {
            max_cost_usd: Some(0.05),
        }),
    }
}

#[test]
fn request_roundtrip() {
    roundtrip(&full_request());
    roundtrip(&Request::user_text("id", "mock", "hi"));
}

#[test]
fn minimal_request_json_gets_defaults() {
    let req: Request = serde_json::from_value(json!({
        "id": "r",
        "model": "mock",
        "messages": [{"role": "user", "content": [{"type": "text", "text": "hi"}]}]
    }))
    .expect("parse minimal");
    assert_eq!(req.schema_version, SCHEMA_VERSION);
    assert!(req.tools.is_empty());
    assert_eq!(req.deadline_ms, None);
}

#[test]
fn event_roundtrip_and_tags() {
    let events = vec![
        Event::Started {
            id: "r".into(),
            model: "mock".into(),
            provider: Some("mock".into()),
        },
        Event::TextDelta { text: "Hel".into() },
        Event::ToolCall {
            id: "call_1".into(),
            name: "lookup".into(),
            arguments: json!({"q": "x"}),
        },
        Event::Usage(Usage {
            input_tokens: 10,
            output_tokens: 3,
            cost_usd: Some(0.0001),
            raw: Some(
                json!({"input_tokens": 10, "output_tokens": 3, "cache_read_input_tokens": 0}),
            ),
        }),
        Event::Completed {
            finish_reason: FinishReason::Stop,
            raw_finish_reason: Some("end_turn".into()),
            attempts: 1,
        },
        Event::Failed {
            error: NexusError::RateLimited {
                message: "slow down".into(),
                retry_after: Some(std::time::Duration::from_secs(2)),
            }
            .to_info(),
            attempts: 3,
        },
    ];
    for e in &events {
        roundtrip(e);
    }
    let tags: Vec<String> = events
        .iter()
        .map(|e| {
            serde_json::to_value(e).expect("value")["type"]
                .as_str()
                .expect("tag")
                .to_string()
        })
        .collect();
    assert_eq!(
        tags,
        [
            "started",
            "text_delta",
            "tool_call",
            "usage",
            "completed",
            "failed"
        ]
    );
}

#[test]
fn failed_event_shape_is_stable() {
    let ev = Event::Failed {
        error: NexusError::Timeout.to_info(),
        attempts: 1,
    };
    assert_eq!(
        serde_json::to_value(&ev).expect("value"),
        json!({"type": "failed", "error": {"kind": "timeout", "message": "deadline exceeded"}, "attempts": 1})
    );
}

#[test]
fn capabilities_health_and_kinds_roundtrip() {
    roundtrip(&Capabilities {
        streaming: true,
        tools: true,
        modalities: vec![Modality::Text, Modality::Image],
        max_context_tokens: Some(200_000),
        models: vec!["m".into()],
    });
    roundtrip(&Health::Ok);
    roundtrip(&Health::Degraded {
        reason: "no key".into(),
    });
    for kind in [
        ErrorKind::Timeout,
        ErrorKind::Quota,
        ErrorKind::RateLimited,
        ErrorKind::Provider,
        ErrorKind::InvalidRequest,
        ErrorKind::ModelNotFound,
        ErrorKind::BudgetExceeded,
        ErrorKind::Cancelled,
    ] {
        let v = serde_json::to_value(kind).expect("value");
        assert_eq!(v.as_str(), Some(kind.as_str()));
        roundtrip(&kind);
    }
}

#[test]
fn config_roundtrips_through_toml() {
    let cfg =
        NexusConfig::from_toml_str(include_str!("../../../nexus.example.toml")).expect("parse");
    let text = toml::to_string(&cfg).expect("to toml");
    let back = NexusConfig::from_toml_str(&text).expect("reparse");
    assert_eq!(cfg, back);
}

/// The JSON examples in docs/schemas.md must parse into the contract types.
#[test]
fn documented_examples_parse() {
    let doc = include_str!("../../../docs/schemas.md");
    let mut blocks = Vec::new();
    let mut current: Option<String> = None;
    for line in doc.lines() {
        match (&mut current, line.trim_start()) {
            (None, l) if l.starts_with("```json") => current = Some(String::new()),
            (Some(buf), "```") => {
                blocks.push(std::mem::take(buf));
                current = None;
            }
            (Some(buf), _) => {
                buf.push_str(line);
                buf.push('\n');
            }
            _ => {}
        }
    }
    assert!(
        blocks.len() >= 3,
        "expected JSON examples in docs/schemas.md"
    );
    for block in blocks {
        let v: serde_json::Value = serde_json::from_str(&block).expect("valid JSON in docs");
        let parsed = if v.get("messages").is_some() {
            serde_json::from_value::<Request>(v).map(|_| ())
        } else if v.get("type").is_some() {
            serde_json::from_value::<Event>(v).map(|_| ())
        } else if v.get("streaming").is_some() {
            serde_json::from_value::<Capabilities>(v).map(|_| ())
        } else {
            panic!("unclassified example: {block}");
        };
        parsed.unwrap_or_else(|e| panic!("doc example does not parse: {e}\n{block}"));
    }
}
