//! Deterministic mock provider for tests, demos and gateway benchmarks.
//!
//! No network, no keys. Output and token counts are a pure function of the
//! request and the scenario, so tests are reproducible.
//!
//! Built-in models (scenario chosen by model id):
//!
//! | model | behavior |
//! |---|---|
//! | `mock` | echoes the last user message word by word (`chunk_delay_ms` from config) |
//! | `mock-slow` | like `mock` with 100 ms between chunks |
//! | `mock-fail-start` | non-transient provider error before any output |
//! | `mock-fail-mid` | two chunks, then a transient error (never retried: output already sent) |
//! | `mock-flaky` | alternate calls fail with a transient 503 (first call fails), so a retry succeeds |
//! | `mock-hang` | one chunk, then stalls forever (exercises deadlines) |
//! | `mock-rate-limited` | always HTTP-429-style error with `retry_after` = 1 s |

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use nexus_core::types::{
    Capabilities, Event, FinishReason, Health, Modality, Request, Role, Usage,
};
use nexus_core::{EventStream, NexusError, Provider};

/// What text the mock produces.
#[derive(Debug, Clone, PartialEq)]
pub enum MockResponse {
    /// `"You said: <last user text>"`, one chunk per word.
    Echo,
    /// Exactly these chunks.
    Chunks(Vec<String>),
    /// `n` chunks of the form `"tok{i} "` (for benchmarks).
    Generated(usize),
}

/// Injected failure.
#[derive(Debug, Clone, PartialEq)]
pub enum MockFailure {
    /// Fail before any output. `transient` controls retryability.
    AtStart { transient: bool },
    /// Emit `after_chunks` chunks, then fail with a transient error.
    MidStream { after_chunks: usize },
    /// Emit `after_chunks` chunks, then never produce anything again.
    Hang { after_chunks: usize },
    /// Fail before output with a rate-limit error.
    RateLimited { retry_after_ms: u64 },
    /// Alternate calls to flaky scenarios fail with a transient error,
    /// starting with the first.
    Flaky,
}

/// Full behavior of one mock model.
#[derive(Debug, Clone, PartialEq)]
pub struct MockScenario {
    pub response: MockResponse,
    pub chunk_delay: Duration,
    pub failure: Option<MockFailure>,
    /// Override reported input tokens (default: whitespace-separated words in all messages).
    pub input_tokens: Option<u64>,
    /// Override reported output tokens (default: number of chunks).
    pub output_tokens: Option<u64>,
}

impl MockScenario {
    pub fn echo(chunk_delay: Duration) -> Self {
        Self {
            response: MockResponse::Echo,
            chunk_delay,
            failure: None,
            input_tokens: None,
            output_tokens: None,
        }
    }

    pub fn with_failure(mut self, failure: MockFailure) -> Self {
        self.failure = Some(failure);
        self
    }
}

/// The mock adapter.
#[derive(Debug)]
pub struct MockProvider {
    name: String,
    scenarios: BTreeMap<String, MockScenario>,
    attempts: AtomicU64,
    flaky_calls: AtomicU64,
    active: Arc<AtomicUsize>,
}

impl MockProvider {
    /// A provider with the built-in models listed in the module docs.
    pub fn with_builtin_models(name: impl Into<String>, chunk_delay: Duration) -> Self {
        let echo = MockScenario::echo(chunk_delay);
        let mut scenarios = BTreeMap::new();
        scenarios.insert("mock".to_string(), echo.clone());
        scenarios.insert(
            "mock-slow".to_string(),
            MockScenario::echo(Duration::from_millis(100)),
        );
        scenarios.insert(
            "mock-fail-start".to_string(),
            echo.clone()
                .with_failure(MockFailure::AtStart { transient: false }),
        );
        scenarios.insert(
            "mock-fail-mid".to_string(),
            echo.clone()
                .with_failure(MockFailure::MidStream { after_chunks: 2 }),
        );
        scenarios.insert(
            "mock-flaky".to_string(),
            echo.clone().with_failure(MockFailure::Flaky),
        );
        scenarios.insert(
            "mock-hang".to_string(),
            echo.clone()
                .with_failure(MockFailure::Hang { after_chunks: 1 }),
        );
        scenarios.insert(
            "mock-rate-limited".to_string(),
            echo.with_failure(MockFailure::RateLimited {
                retry_after_ms: 1_000,
            }),
        );
        Self::new(name, scenarios)
    }

    /// A provider serving exactly the given model -> scenario map.
    pub fn new(name: impl Into<String>, scenarios: BTreeMap<String, MockScenario>) -> Self {
        Self {
            name: name.into(),
            scenarios,
            attempts: AtomicU64::new(0),
            flaky_calls: AtomicU64::new(0),
            active: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Convenience: one model with one scenario.
    pub fn single(
        name: impl Into<String>,
        model: impl Into<String>,
        scenario: MockScenario,
    ) -> Self {
        let mut map = BTreeMap::new();
        map.insert(model.into(), scenario);
        Self::new(name, map)
    }

    /// Number of mock streams currently alive (not yet dropped). Lets tests
    /// assert that cancellation really tears down the upstream stream.
    pub fn active_streams(&self) -> usize {
        self.active.load(Ordering::SeqCst)
    }

    /// Shared handle to the active-stream gauge.
    pub fn active_gauge(&self) -> Arc<AtomicUsize> {
        self.active.clone()
    }

    /// Total `stream` calls so far.
    pub fn attempts(&self) -> u64 {
        self.attempts.load(Ordering::SeqCst)
    }
}

struct ActiveGuard(Arc<AtomicUsize>);
impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn chunks_for(scenario: &MockScenario, request: &Request) -> Vec<String> {
    match &scenario.response {
        MockResponse::Echo => {
            let last_user = request
                .messages
                .iter()
                .rev()
                .find(|m| m.role == Role::User)
                .map(|m| m.joined_text())
                .unwrap_or_default();
            format!("You said: {last_user}")
                .split_inclusive(' ')
                .map(str::to_string)
                .collect()
        }
        MockResponse::Chunks(c) => c.clone(),
        MockResponse::Generated(n) => (0..*n).map(|i| format!("tok{i} ")).collect(),
    }
}

fn mock_error(transient: bool) -> NexusError {
    NexusError::Provider {
        status: Some(if transient { 503 } else { 400 }),
        message: if transient {
            "mock transient failure".into()
        } else {
            "mock permanent failure".into()
        },
        transient,
    }
}

#[async_trait]
impl Provider for MockProvider {
    fn name(&self) -> &str {
        &self.name
    }

    async fn capabilities(&self) -> Capabilities {
        Capabilities {
            streaming: true,
            tools: false,
            modalities: vec![Modality::Text],
            max_context_tokens: None,
            models: self.scenarios.keys().cloned().collect(),
        }
    }

    async fn stream(&self, request: Request) -> Result<EventStream, NexusError> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        let scenario = self
            .scenarios
            .get(&request.model)
            .cloned()
            .ok_or_else(|| NexusError::ModelNotFound(request.model.clone()))?;
        match scenario.failure {
            Some(MockFailure::AtStart { transient }) => return Err(mock_error(transient)),
            Some(MockFailure::RateLimited { retry_after_ms }) => {
                return Err(NexusError::RateLimited {
                    message: "mock rate limit".into(),
                    retry_after: Some(Duration::from_millis(retry_after_ms)),
                });
            }
            Some(MockFailure::Flaky)
                if self
                    .flaky_calls
                    .fetch_add(1, Ordering::SeqCst)
                    .is_multiple_of(2) =>
            {
                return Err(mock_error(true));
            }
            _ => {}
        }

        let chunks = chunks_for(&scenario, &request);
        let input_tokens = scenario.input_tokens.unwrap_or_else(|| {
            request
                .messages
                .iter()
                .map(|m| m.joined_text().split_whitespace().count() as u64)
                .sum()
        });
        let output_tokens = scenario.output_tokens.unwrap_or(chunks.len() as u64);
        let max = request.max_output_tokens.map(|m| m as usize);
        self.active.fetch_add(1, Ordering::SeqCst);
        let guard = ActiveGuard(self.active.clone());
        let id = request.id.clone();
        let model = request.model.clone();

        Ok(Box::pin(async_stream::stream! {
            let _guard = guard;
            yield Ok(Event::Started { id, model, provider: None });
            let mut emitted = 0usize;
            let mut truncated = false;
            for chunk in chunks {
                if let Some(MockFailure::MidStream { after_chunks }) = scenario.failure
                    && emitted == after_chunks
                {
                    yield Err(mock_error(true));
                    return;
                }
                if let Some(MockFailure::Hang { after_chunks }) = scenario.failure
                    && emitted == after_chunks
                {
                    futures::future::pending::<()>().await;
                }
                if max.is_some_and(|m| emitted >= m) {
                    truncated = true;
                    break;
                }
                if !scenario.chunk_delay.is_zero() {
                    tokio::time::sleep(scenario.chunk_delay).await;
                }
                emitted += 1;
                yield Ok(Event::TextDelta { text: chunk });
            }
            let output_tokens = if truncated { emitted as u64 } else { output_tokens };
            yield Ok(Event::Usage(Usage {
                input_tokens,
                output_tokens,
                cost_usd: None,
                raw: Some(serde_json::json!({
                    "input_tokens": input_tokens,
                    "output_tokens": output_tokens,
                    "mock": true
                })),
            }));
            let (finish_reason, raw) = if truncated {
                (FinishReason::Length, "mock_max_tokens")
            } else {
                (FinishReason::Stop, "mock_stop")
            };
            yield Ok(Event::Completed {
                finish_reason,
                raw_finish_reason: Some(raw.to_string()),
                attempts: 0,
            });
        }))
    }

    async fn health(&self) -> Health {
        Health::Ok
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    async fn run(p: &MockProvider, model: &str, text: &str) -> Vec<Result<Event, NexusError>> {
        match p.stream(Request::user_text("t", model, text)).await {
            Ok(s) => s.collect().await,
            Err(e) => vec![Err(e)],
        }
    }

    #[tokio::test]
    async fn echo_is_deterministic() {
        let p = MockProvider::with_builtin_models("mock", Duration::ZERO);
        let a = run(&p, "mock", "hello world").await;
        let b = run(&p, "mock", "hello world").await;
        assert_eq!(a, b);
        let text: String = a
            .iter()
            .filter_map(|e| match e {
                Ok(Event::TextDelta { text }) => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(text, "You said: hello world");
        assert!(matches!(
            &a[a.len() - 2],
            Ok(Event::Usage(Usage {
                input_tokens: 2,
                output_tokens: 4,
                ..
            }))
        ));
        assert!(matches!(
            a.last(),
            Some(Ok(Event::Completed {
                finish_reason: FinishReason::Stop,
                ..
            }))
        ));
        assert_eq!(p.active_streams(), 0);
    }

    #[tokio::test]
    async fn max_output_tokens_truncates_with_length() {
        let p = MockProvider::with_builtin_models("mock", Duration::ZERO);
        let mut req = Request::user_text("t", "mock", "one two three four");
        req.max_output_tokens = Some(2);
        let events: Vec<_> = p.stream(req).await.expect("stream").collect().await;
        let deltas = events
            .iter()
            .filter(|e| matches!(e, Ok(Event::TextDelta { .. })))
            .count();
        assert_eq!(deltas, 2);
        assert!(matches!(
            events.last(),
            Some(Ok(Event::Completed {
                finish_reason: FinishReason::Length,
                ..
            }))
        ));
    }

    #[tokio::test]
    async fn configured_failures() {
        let p = MockProvider::with_builtin_models("mock", Duration::ZERO);
        assert!(matches!(
            run(&p, "mock-fail-start", "x").await.as_slice(),
            [Err(NexusError::Provider {
                transient: false,
                ..
            })]
        ));
        assert!(matches!(
            run(&p, "mock-rate-limited", "x").await.as_slice(),
            [Err(NexusError::RateLimited {
                retry_after: Some(_),
                ..
            })]
        ));
        let mid = run(&p, "mock-fail-mid", "a b c d").await;
        assert_eq!(mid.len(), 4); // started, 2 deltas, error
        assert!(matches!(
            mid.last(),
            Some(Err(NexusError::Provider {
                transient: true,
                ..
            }))
        ));
        assert!(matches!(
            run(&p, "unknown", "x").await.as_slice(),
            [Err(NexusError::ModelNotFound(_))]
        ));
    }

    #[tokio::test]
    async fn generated_chunks_and_token_override() {
        let scenario = MockScenario {
            response: MockResponse::Generated(5),
            chunk_delay: Duration::ZERO,
            failure: None,
            input_tokens: Some(100),
            output_tokens: Some(50),
        };
        let p = MockProvider::single("m", "gen", scenario);
        let events = run(&p, "gen", "x").await;
        assert_eq!(events.len(), 1 + 5 + 2);
        assert!(matches!(
            &events[6],
            Ok(Event::Usage(Usage {
                input_tokens: 100,
                output_tokens: 50,
                ..
            }))
        ));
    }
}
