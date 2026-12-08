//! Optional gateway API-key authentication.
//!
//! Enabled when `NEXUS_API_KEYS` holds one or more comma-separated keys.
//! Clients send `Authorization: Bearer <key>`. Keys are compared in constant
//! time (per key; the number of configured keys and key lengths are not
//! secret). Key values are never logged.

use axum::extract::{Request, State};
use axum::http::header;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use subtle::ConstantTimeEq;

use nexus_core::redact::Secret;

use crate::AppState;
use crate::error::ApiError;

/// Parse a comma-separated key list, ignoring blanks.
pub fn parse_keys(raw: &str) -> Vec<Secret> {
    raw.split(',')
        .map(str::trim)
        .filter(|k| !k.is_empty())
        .map(Secret::new)
        .collect()
}

/// Read keys from `NEXUS_API_KEYS`. Empty means authentication is disabled.
pub fn keys_from_env() -> Vec<Secret> {
    std::env::var("NEXUS_API_KEYS")
        .map(|v| parse_keys(&v))
        .unwrap_or_default()
}

/// Constant-time check of a presented key against all configured keys.
pub fn key_matches(keys: &[Secret], presented: &str) -> bool {
    let mut ok = subtle::Choice::from(0u8);
    for k in keys {
        ok |= k.expose().as_bytes().ct_eq(presented.as_bytes());
    }
    ok.into()
}

pub async fn require_api_key(State(state): State<AppState>, req: Request, next: Next) -> Response {
    if state.api_keys.is_empty() {
        return next.run(req).await;
    }
    let presented = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim);
    match presented {
        Some(key) if key_matches(&state.api_keys, key) => next.run(req).await,
        _ => ApiError::unauthorized().into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_matches() {
        let keys = parse_keys(" a1 , ,b2,");
        assert_eq!(keys.len(), 2);
        assert!(key_matches(&keys, "a1"));
        assert!(key_matches(&keys, "b2"));
        assert!(!key_matches(&keys, "a"));
        assert!(!key_matches(&keys, "a1x"));
        assert!(!key_matches(&[], "a1"));
    }
}
