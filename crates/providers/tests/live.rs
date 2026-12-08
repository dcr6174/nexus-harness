//! Optional live smoke tests against real providers. Ignored by default and
//! never run in CI unless explicitly requested:
//!
//! ```sh
//! ANTHROPIC_API_KEY=... NEXUS_LIVE_ANTHROPIC_MODEL=<model-id> \
//!   cargo test -p nexus-providers --test live -- --ignored anthropic
//! OPENAI_API_KEY=... NEXUS_LIVE_OPENAI_MODEL=<model-id> [NEXUS_LIVE_OPENAI_BASE_URL=...] \
//!   cargo test -p nexus-providers --test live -- --ignored openai
//! ```
//!
//! Each test sends one tiny prompt (max 16 output tokens) and costs real money.

use futures::StreamExt;
use nexus_core::Provider;
use nexus_core::redact::Secret;
use nexus_core::types::{Event, Request};
use nexus_providers::anthropic::AnthropicProvider;
use nexus_providers::openai::OpenAiCompatProvider;

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

async fn smoke(p: &dyn Provider, model: String) {
    let mut req = Request::user_text("live-smoke", model, "Reply with the single word: ok");
    req.max_output_tokens = Some(16);
    let events: Vec<_> = p.stream(req).await.expect("stream").collect().await;
    let events: Vec<Event> = events
        .into_iter()
        .collect::<Result<_, _>>()
        .expect("no errors");
    assert!(events.iter().any(|e| matches!(e, Event::TextDelta { .. })));
    assert!(events.iter().any(|e| matches!(e, Event::Usage(_))));
    assert!(matches!(events.last(), Some(Event::Completed { .. })));
}

#[tokio::test]
#[ignore = "live: needs ANTHROPIC_API_KEY and NEXUS_LIVE_ANTHROPIC_MODEL"]
async fn anthropic_live_smoke() {
    let (Some(key), Some(model)) = (env("ANTHROPIC_API_KEY"), env("NEXUS_LIVE_ANTHROPIC_MODEL"))
    else {
        eprintln!("skipping: ANTHROPIC_API_KEY / NEXUS_LIVE_ANTHROPIC_MODEL not set");
        return;
    };
    let p = AnthropicProvider::new(
        "anthropic",
        None,
        Some(Secret::new(key)),
        "ANTHROPIC_API_KEY",
        vec![],
        None,
    )
    .expect("provider");
    smoke(&p, model).await;
}

#[tokio::test]
#[ignore = "live: needs OPENAI_API_KEY and NEXUS_LIVE_OPENAI_MODEL"]
async fn openai_live_smoke() {
    let Some(model) = env("NEXUS_LIVE_OPENAI_MODEL") else {
        eprintln!("skipping: NEXUS_LIVE_OPENAI_MODEL not set");
        return;
    };
    let p = OpenAiCompatProvider::new(
        "openai",
        env("NEXUS_LIVE_OPENAI_BASE_URL"),
        env("OPENAI_API_KEY").map(Secret::new),
        None,
        vec![],
        None,
    )
    .expect("provider");
    smoke(&p, model).await;
}
