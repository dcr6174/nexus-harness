//! Provider adapters for NEXUS.
//!
//! - [`mock::MockProvider`]: deterministic, no network.
//! - [`anthropic::AnthropicProvider`]: Anthropic Messages API (streaming).
//! - [`openai::OpenAiCompatProvider`]: OpenAI-compatible chat completions
//!   (OpenAI, Ollama, vLLM, ... via `base_url`).

pub mod mock;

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
        ProviderKind::Anthropic | ProviderKind::OpenaiCompatible => Err(BuildError::Invalid {
            provider: pc.name.clone(),
            message: "adapter not available in this build".into(),
        }),
    }
}
