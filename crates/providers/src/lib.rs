//! Provider adapters for NEXUS.
//!
//! - [`mock::MockProvider`]: deterministic, no network.
//! - [`anthropic::AnthropicProvider`]: Anthropic Messages API (streaming).
//! - [`openai::OpenAiCompatProvider`]: OpenAI-compatible chat completions
//!   (OpenAI, Ollama, vLLM, ... via `base_url`).

pub mod anthropic;
pub mod http;
pub mod mock;
pub mod openai;
pub mod sse;

use std::sync::Arc;
use std::time::Duration;

use nexus_core::Provider;
use nexus_core::config::{NexusConfig, ProviderConfig, ProviderKind};

/// Errors building adapters from configuration.
#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    #[error("provider {provider:?}: {message}")]
    Invalid { provider: String, message: String },
}

/// Instantiate one adapter per configured provider.
pub fn build_providers(config: &NexusConfig) -> Result<Vec<Arc<dyn Provider>>, BuildError> {
    config.providers.iter().map(build_provider).collect()
}

/// Instantiate a single adapter.
pub fn build_provider(pc: &ProviderConfig) -> Result<Arc<dyn Provider>, BuildError> {
    match pc.kind {
        ProviderKind::Mock => {
            let delay = Duration::from_millis(pc.chunk_delay_ms.unwrap_or(0));
            Ok(Arc::new(mock::MockProvider::with_builtin_models(
                &pc.name, delay,
            )))
        }
        ProviderKind::Anthropic => {
            let env = pc
                .api_key_env
                .clone()
                .unwrap_or_else(|| "ANTHROPIC_API_KEY".to_string());
            let key = read_key(&env);
            let p = anthropic::AnthropicProvider::new(
                &pc.name,
                pc.base_url.clone(),
                key,
                env,
                pc.models.clone(),
                pc.default_max_tokens,
            )
            .map_err(|e| invalid(pc, e))?;
            Ok(Arc::new(p))
        }
        ProviderKind::OpenaiCompatible => {
            let (key, missing) = match &pc.api_key_env {
                Some(env) => match read_key(env) {
                    Some(k) => (Some(k), None),
                    None => (None, Some(env.clone())),
                },
                None => (None, None),
            };
            if let Some(f) = &pc.max_tokens_field
                && f != "max_tokens"
                && f != "max_completion_tokens"
            {
                return Err(BuildError::Invalid {
                    provider: pc.name.clone(),
                    message: format!(
                        "max_tokens_field must be max_tokens or max_completion_tokens, got {f:?}"
                    ),
                });
            }
            let p = openai::OpenAiCompatProvider::new(
                &pc.name,
                pc.base_url.clone(),
                key,
                missing,
                pc.models.clone(),
                pc.max_tokens_field.clone(),
            )
            .map_err(|e| invalid(pc, e))?;
            Ok(Arc::new(p))
        }
    }
}

/// Read a non-empty secret from the environment.
fn read_key(env: &str) -> Option<nexus_core::redact::Secret> {
    std::env::var(env)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map(|v| nexus_core::redact::Secret::new(v.trim()))
}

fn invalid(pc: &ProviderConfig, e: reqwest::Error) -> BuildError {
    BuildError::Invalid {
        provider: pc.name.clone(),
        message: format!("cannot build HTTP client: {e}"),
    }
}
