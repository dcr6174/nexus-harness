//! Bounded retries with jittered exponential backoff.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::NexusError;

/// Retry policy for transient provider errors.
///
/// Retries only happen before any output has been forwarded to the caller,
/// and never past the request deadline.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RetryPolicy {
    /// Total attempts including the first one (1 disables retries).
    pub max_attempts: u32,
    /// Base delay for exponential backoff.
    pub base_delay_ms: u64,
    /// Cap for a single backoff delay (a provider `Retry-After` may exceed it).
    pub max_delay_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            base_delay_ms: 200,
            max_delay_ms: 5_000,
        }
    }
}

impl RetryPolicy {
    /// Upper bound of the jitter window after `attempt` failed attempts.
    pub fn backoff_ceiling(&self, attempt: u32) -> Duration {
        let exp = attempt.saturating_sub(1).min(20);
        let ms = self
            .base_delay_ms
            .saturating_mul(1u64 << exp)
            .min(self.max_delay_ms);
        Duration::from_millis(ms)
    }

    /// Delay before the next attempt: "full jitter" in `[ceiling/2, ceiling]`,
    /// but never less than a server-provided `Retry-After`.
    pub fn delay_for(&self, attempt: u32, error: &NexusError) -> Duration {
        let ceiling = self.backoff_ceiling(attempt).as_millis() as u64;
        let jittered = if ceiling == 0 {
            0
        } else {
            fastrand::u64(ceiling / 2..=ceiling)
        };
        let delay = Duration::from_millis(jittered);
        match error.retry_after() {
            Some(server) if server > delay => server,
            _ => delay,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ceiling_grows_and_caps() {
        let p = RetryPolicy {
            max_attempts: 5,
            base_delay_ms: 100,
            max_delay_ms: 1_000,
        };
        assert_eq!(p.backoff_ceiling(1), Duration::from_millis(100));
        assert_eq!(p.backoff_ceiling(2), Duration::from_millis(200));
        assert_eq!(p.backoff_ceiling(4), Duration::from_millis(800));
        assert_eq!(p.backoff_ceiling(5), Duration::from_millis(1_000));
        assert_eq!(p.backoff_ceiling(60), Duration::from_millis(1_000));
    }

    #[test]
    fn jitter_stays_in_window() {
        let p = RetryPolicy::default();
        let err = NexusError::Provider {
            status: Some(503),
            message: "x".into(),
            transient: true,
        };
        for attempt in 1..6 {
            let c = p.backoff_ceiling(attempt);
            for _ in 0..50 {
                let d = p.delay_for(attempt, &err);
                assert!(d <= c && d >= c / 2, "{d:?} outside window of {c:?}");
            }
        }
    }

    #[test]
    fn retry_after_is_honored() {
        let p = RetryPolicy::default();
        let err = NexusError::RateLimited {
            message: "slow".into(),
            retry_after: Some(Duration::from_secs(30)),
        };
        assert_eq!(p.delay_for(1, &err), Duration::from_secs(30));
    }
}
