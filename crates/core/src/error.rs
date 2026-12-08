//! Typed errors shared by the kernel, adapters and gateway.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::types::ErrorInfo;

/// Machine-readable error category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    Timeout,
    Quota,
    RateLimited,
    Provider,
    InvalidRequest,
    ModelNotFound,
    BudgetExceeded,
    Cancelled,
}

impl ErrorKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            ErrorKind::Timeout => "timeout",
            ErrorKind::Quota => "quota",
            ErrorKind::RateLimited => "rate_limited",
            ErrorKind::Provider => "provider",
            ErrorKind::InvalidRequest => "invalid_request",
            ErrorKind::ModelNotFound => "model_not_found",
            ErrorKind::BudgetExceeded => "budget_exceeded",
            ErrorKind::Cancelled => "cancelled",
        }
    }
}

/// Errors produced anywhere on the request path.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum NexusError {
    /// The request deadline elapsed.
    #[error("deadline exceeded")]
    Timeout,
    /// The account quota or credit is exhausted (not retried).
    #[error("quota exhausted: {0}")]
    Quota(String),
    /// The provider asked us to slow down.
    #[error("rate limited: {message}")]
    RateLimited {
        message: String,
        retry_after: Option<Duration>,
    },
    /// The provider failed. `transient` errors may be retried.
    #[error("provider error{}: {message}", status.map(|s| format!(" (HTTP {s})")).unwrap_or_default())]
    Provider {
        status: Option<u16>,
        message: String,
        transient: bool,
    },
    /// The request is malformed or unsupported.
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    /// No route matches the requested model.
    #[error("model not found: {0}")]
    ModelNotFound(String),
    /// The pre-call estimate exceeds the request budget.
    #[error("estimated cost ${estimated_usd:.6} exceeds budget ${limit_usd:.6}")]
    BudgetExceeded { estimated_usd: f64, limit_usd: f64 },
    /// The caller cancelled the run (or disconnected).
    #[error("cancelled")]
    Cancelled,
}

impl NexusError {
    pub fn kind(&self) -> ErrorKind {
        match self {
            NexusError::Timeout => ErrorKind::Timeout,
            NexusError::Quota(_) => ErrorKind::Quota,
            NexusError::RateLimited { .. } => ErrorKind::RateLimited,
            NexusError::Provider { .. } => ErrorKind::Provider,
            NexusError::InvalidRequest(_) => ErrorKind::InvalidRequest,
            NexusError::ModelNotFound(_) => ErrorKind::ModelNotFound,
            NexusError::BudgetExceeded { .. } => ErrorKind::BudgetExceeded,
            NexusError::Cancelled => ErrorKind::Cancelled,
        }
    }

    /// Whether the kernel may retry this error (only before any output was
    /// forwarded to the caller).
    pub fn is_retryable(&self) -> bool {
        match self {
            NexusError::RateLimited { .. } => true,
            NexusError::Provider { transient, .. } => *transient,
            _ => false,
        }
    }

    /// Server-requested delay before retrying, if any.
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            NexusError::RateLimited { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    /// Convert into the serializable form used in `failed` events.
    pub fn to_info(&self) -> ErrorInfo {
        ErrorInfo {
            kind: self.kind(),
            message: self.to_string(),
            retry_after_ms: self.retry_after().map(|d| d.as_millis() as u64),
        }
    }

    /// Rebuild an error from its serialized form. Lossless for the kind,
    /// message text, HTTP status and retry-after; provider transience is not
    /// serialized and comes back as `false`. `from_info(&e.to_info())`
    /// displays exactly like `e`.
    pub fn from_info(info: &ErrorInfo) -> Self {
        let full = info.message.as_str();
        let strip = |prefix: &str| full.strip_prefix(prefix).unwrap_or(full).to_string();
        match info.kind {
            ErrorKind::Timeout => NexusError::Timeout,
            ErrorKind::Quota => NexusError::Quota(strip("quota exhausted: ")),
            ErrorKind::RateLimited => NexusError::RateLimited {
                message: strip("rate limited: "),
                retry_after: info.retry_after_ms.map(Duration::from_millis),
            },
            ErrorKind::Provider => {
                let rest = full.strip_prefix("provider error").unwrap_or(full);
                let (status, message) = match rest.strip_prefix(" (HTTP ") {
                    Some(r) => match r.split_once("): ") {
                        Some((code, msg)) => (code.parse().ok(), msg.to_string()),
                        None => (None, full.to_string()),
                    },
                    None => (None, rest.strip_prefix(": ").unwrap_or(full).to_string()),
                };
                NexusError::Provider {
                    status,
                    message,
                    transient: false,
                }
            }
            ErrorKind::InvalidRequest => NexusError::InvalidRequest(strip("invalid request: ")),
            ErrorKind::ModelNotFound => NexusError::ModelNotFound(strip("model not found: ")),
            ErrorKind::BudgetExceeded => {
                // "estimated cost $X exceeds budget $Y"
                let nums: Vec<f64> = full
                    .split('$')
                    .skip(1)
                    .filter_map(|p| p.split_whitespace().next()?.parse().ok())
                    .collect();
                NexusError::BudgetExceeded {
                    estimated_usd: nums.first().copied().unwrap_or(0.0),
                    limit_usd: nums.get(1).copied().unwrap_or(0.0),
                }
            }
            ErrorKind::Cancelled => NexusError::Cancelled,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryability() {
        assert!(
            NexusError::RateLimited {
                message: "slow down".into(),
                retry_after: None
            }
            .is_retryable()
        );
        assert!(
            NexusError::Provider {
                status: Some(503),
                message: "x".into(),
                transient: true
            }
            .is_retryable()
        );
        assert!(
            !NexusError::Provider {
                status: Some(400),
                message: "x".into(),
                transient: false
            }
            .is_retryable()
        );
        assert!(!NexusError::Quota("x".into()).is_retryable());
        assert!(!NexusError::Timeout.is_retryable());
        assert!(!NexusError::Cancelled.is_retryable());
        assert!(!NexusError::InvalidRequest("x".into()).is_retryable());
    }

    #[test]
    fn info_carries_retry_after() {
        let err = NexusError::RateLimited {
            message: "slow".into(),
            retry_after: Some(Duration::from_millis(1500)),
        };
        let info = err.to_info();
        assert_eq!(info.kind, ErrorKind::RateLimited);
        assert_eq!(info.retry_after_ms, Some(1500));
        assert_eq!(
            NexusError::from_info(&info).retry_after(),
            Some(Duration::from_millis(1500))
        );
    }

    #[test]
    fn info_roundtrip_preserves_display() {
        let errors = [
            NexusError::Timeout,
            NexusError::Quota("no credit".into()),
            NexusError::RateLimited {
                message: "slow".into(),
                retry_after: Some(Duration::from_secs(1)),
            },
            NexusError::Provider {
                status: Some(502),
                message: "bad: gateway".into(),
                transient: true,
            },
            NexusError::Provider {
                status: None,
                message: "reset".into(),
                transient: true,
            },
            NexusError::InvalidRequest("bad field".into()),
            NexusError::ModelNotFound("x".into()),
            NexusError::BudgetExceeded {
                estimated_usd: 0.5,
                limit_usd: 0.25,
            },
            NexusError::Cancelled,
        ];
        for e in errors {
            let back = NexusError::from_info(&e.to_info());
            assert_eq!(back.to_string(), e.to_string());
            assert_eq!(back.kind(), e.kind());
        }
    }

    #[test]
    fn provider_display_includes_status() {
        let err = NexusError::Provider {
            status: Some(502),
            message: "bad gateway".into(),
            transient: true,
        };
        assert_eq!(err.to_string(), "provider error (HTTP 502): bad gateway");
    }
}
