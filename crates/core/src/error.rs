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

    /// Rebuild an error from its serialized form (lossy for provider details).
    pub fn from_info(info: &ErrorInfo) -> Self {
        let message = info.message.clone();
        match info.kind {
            ErrorKind::Timeout => NexusError::Timeout,
            ErrorKind::Quota => NexusError::Quota(message),
            ErrorKind::RateLimited => NexusError::RateLimited {
                message,
                retry_after: info.retry_after_ms.map(Duration::from_millis),
            },
            ErrorKind::Provider => NexusError::Provider {
                status: None,
                message,
                transient: false,
            },
            ErrorKind::InvalidRequest => NexusError::InvalidRequest(message),
            ErrorKind::ModelNotFound => NexusError::ModelNotFound(message),
            ErrorKind::BudgetExceeded => NexusError::BudgetExceeded {
                estimated_usd: 0.0,
                limit_usd: 0.0,
            },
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
    fn provider_display_includes_status() {
        let err = NexusError::Provider {
            status: Some(502),
            message: "bad gateway".into(),
            transient: true,
        };
        assert_eq!(err.to_string(), "provider error (HTTP 502): bad gateway");
    }
}
