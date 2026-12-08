//! Control-plane configuration loaded from `nexus.toml`.
//!
//! The configuration is read once at startup and is immutable on the hot
//! path. See `nexus.example.toml` for a documented example.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::cost::Price;
use crate::retry::RetryPolicy;

/// Errors loading or validating configuration.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read config file {path}: {source}")]
    Read {
        path: String,
        source: std::io::Error,
    },
    #[error("invalid config: {0}")]
    Parse(#[from] toml::de::Error),
    #[error("invalid config: {0}")]
    Invalid(String),
}

/// Root configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NexusConfig {
    pub server: ServerConfig,
    pub kernel: KernelConfig,
    pub providers: Vec<ProviderConfig>,
    /// Alias -> `provider/model` target, e.g. `fast = "openai/gpt-x"`.
    pub routes: BTreeMap<String, String>,
    /// Model-prefix rules evaluated in order, e.g. `claude-` -> `anthropic`.
    pub rules: Vec<PrefixRule>,
    /// Price table keyed by `provider/model`.
    pub prices: BTreeMap<String, Price>,
}

impl Default for NexusConfig {
    /// A mock-only configuration that needs no credentials.
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            kernel: KernelConfig::default(),
            providers: vec![ProviderConfig::mock("mock")],
            routes: BTreeMap::new(),
            rules: Vec::new(),
            prices: BTreeMap::new(),
        }
    }
}

impl NexusConfig {
    pub fn from_toml_str(s: &str) -> Result<Self, ConfigError> {
        let cfg: NexusConfig = toml::from_str(s)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.display().to_string(),
            source,
        })?;
        Self::from_toml_str(&text)
    }

    /// Structural validation (unique names, routes point at providers).
    pub fn validate(&self) -> Result<(), ConfigError> {
        let mut names = std::collections::BTreeSet::new();
        for p in &self.providers {
            if p.name.is_empty() || p.name.contains('/') {
                return Err(ConfigError::Invalid(format!(
                    "provider name {:?} must be non-empty and contain no '/'",
                    p.name
                )));
            }
            if !names.insert(p.name.as_str()) {
                return Err(ConfigError::Invalid(format!(
                    "duplicate provider name {:?}",
                    p.name
                )));
            }
        }
        for (alias, target) in &self.routes {
            let Some((provider, model)) = target.split_once('/') else {
                return Err(ConfigError::Invalid(format!(
                    "route {alias:?} target {target:?} must be \"provider/model\""
                )));
            };
            if model.is_empty() || !names.contains(provider) {
                return Err(ConfigError::Invalid(format!(
                    "route {alias:?} points at unknown provider {provider:?}"
                )));
            }
        }
        for rule in &self.rules {
            if !names.contains(rule.provider.as_str()) {
                return Err(ConfigError::Invalid(format!(
                    "rule for prefix {:?} points at unknown provider {:?}",
                    rule.prefix, rule.provider
                )));
            }
        }
        if self.kernel.channel_capacity == 0 {
            return Err(ConfigError::Invalid(
                "kernel.channel_capacity must be > 0".into(),
            ));
        }
        if self.kernel.retry.max_attempts == 0 {
            return Err(ConfigError::Invalid(
                "kernel.retry.max_attempts must be >= 1".into(),
            ));
        }
        Ok(())
    }
}

/// HTTP server settings (used by the gateway).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfig {
    pub bind: String,
    /// Maximum request body size in bytes.
    pub max_body_bytes: usize,
    /// Maximum number of messages per request.
    pub max_messages: usize,
    /// Maximum total characters of text content per request.
    pub max_input_chars: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:8080".into(),
            max_body_bytes: 1024 * 1024,
            max_messages: 256,
            max_input_chars: 400_000,
        }
    }
}

/// Execution-kernel settings.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct KernelConfig {
    /// Capacity of the bounded per-run event channel (backpressure point).
    pub channel_capacity: usize,
    /// Deadline applied when a request carries none, in milliseconds.
    pub default_deadline_ms: u64,
    /// Upper bound for client-supplied deadlines, in milliseconds.
    pub max_deadline_ms: u64,
    /// Output tokens assumed for budget estimates when the request sets none.
    pub default_max_output_tokens: u32,
    pub retry: RetryPolicy,
}

impl Default for KernelConfig {
    fn default() -> Self {
        Self {
            channel_capacity: 64,
            default_deadline_ms: 120_000,
            max_deadline_ms: 600_000,
            default_max_output_tokens: 1024,
            retry: RetryPolicy::default(),
        }
    }
}

/// Adapter kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    Mock,
    Anthropic,
    OpenaiCompatible,
}

/// One configured provider.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderConfig {
    /// Routing key, e.g. `"anthropic"`. Must not contain `/`.
    pub name: String,
    pub kind: ProviderKind,
    /// Model ids served by this provider (exposed by `/v1/models`).
    #[serde(default)]
    pub models: Vec<String>,
    /// Override the API base URL (OpenAI-compatible: include `/v1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    /// Name of the environment variable holding the API key. The key itself
    /// is never stored in config.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_env: Option<String>,
    /// OpenAI-compatible only: `"max_tokens"` (default) or `"max_completion_tokens"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens_field: Option<String>,
    /// Anthropic only: `max_tokens` sent when the request sets none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_max_tokens: Option<u32>,
    /// Mock only: delay between streamed chunks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_delay_ms: Option<u64>,
}

impl ProviderConfig {
    pub fn mock(name: &str) -> Self {
        Self {
            name: name.into(),
            kind: ProviderKind::Mock,
            models: Vec::new(),
            base_url: None,
            api_key_env: None,
            max_tokens_field: None,
            default_max_tokens: None,
            chunk_delay_ms: None,
        }
    }
}

/// Route any model starting with `prefix` to `provider`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrefixRule {
    pub prefix: String,
    pub provider: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_config_parses() {
        let text = include_str!("../../../nexus.example.toml");
        let cfg = NexusConfig::from_toml_str(text).expect("example config is valid");
        assert!(cfg.providers.iter().any(|p| p.kind == ProviderKind::Mock));
        assert!(
            cfg.providers
                .iter()
                .any(|p| p.kind == ProviderKind::Anthropic)
        );
        assert!(
            cfg.providers
                .iter()
                .any(|p| p.kind == ProviderKind::OpenaiCompatible)
        );
    }

    #[test]
    fn default_is_valid() {
        NexusConfig::default()
            .validate()
            .expect("default config valid");
    }

    #[test]
    fn rejects_bad_routes_and_duplicates() {
        let bad_route = r#"
            [[providers]]
            name = "mock"
            kind = "mock"
            [routes]
            fast = "nope/model"
        "#;
        assert!(NexusConfig::from_toml_str(bad_route).is_err());

        let dup = r#"
            [[providers]]
            name = "mock"
            kind = "mock"
            [[providers]]
            name = "mock"
            kind = "mock"
        "#;
        assert!(NexusConfig::from_toml_str(dup).is_err());

        let unknown_field = r#"
            [[providers]]
            name = "mock"
            kind = "mock"
            api_key = "do-not-put-keys-here"
        "#;
        assert!(NexusConfig::from_toml_str(unknown_field).is_err());
    }
}
