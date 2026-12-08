//! Shared HTTP plumbing: client construction and status -> error mapping.

use std::time::Duration;

use nexus_core::NexusError;
use nexus_core::redact::truncate_for_log;
use reqwest::header::HeaderMap;
use serde_json::Value;

/// Build the HTTP client used by hosted adapters. No overall timeout: the
/// kernel enforces the request deadline and dropping the stream aborts the call.
pub fn build_client() -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .pool_idle_timeout(Duration::from_secs(90))
        .user_agent(concat!("nexus-harness/", env!("CARGO_PKG_VERSION")))
        .build()
}

/// Map a transport-level failure (connect, reset, body read). Transient.
/// The message names the failure class only, never the URL or headers.
pub fn transport_error(e: &reqwest::Error) -> NexusError {
    let kind = if e.is_connect() {
        "connect failed"
    } else if e.is_timeout() {
        "timed out"
    } else if e.is_body() || e.is_decode() {
        "body read failed"
    } else {
        "request failed"
    };
    NexusError::Provider {
        status: None,
        message: format!("transport error: {kind}"),
        transient: true,
    }
}

/// Parse `retry-after-ms` or `retry-after` (delta-seconds form only).
pub fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let get = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
    };
    if let Some(ms) = get("retry-after-ms").and_then(|v| v.parse::<f64>().ok())
        && ms.is_finite()
        && ms >= 0.0
    {
        return Some(Duration::from_millis(ms as u64));
    }
    get("retry-after")
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|s| s.is_finite() && *s >= 0.0)
        .map(Duration::from_secs_f64)
}

/// Extract `error.message` (Anthropic and OpenAI share this shape).
pub fn error_message(body: &str) -> String {
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v["error"]["message"].as_str().map(str::to_string))
        .unwrap_or_else(|| truncate_for_log(body.trim(), 300))
}

/// Map a non-success HTTP status to a typed error.
pub fn status_error(status: u16, headers: &HeaderMap, body: &str) -> NexusError {
    let message = error_message(body);
    match status {
        429 => {
            let quota = serde_json::from_str::<Value>(body)
                .ok()
                .and_then(|v| v["error"]["code"].as_str().map(str::to_string))
                .is_some_and(|c| c == "insufficient_quota");
            if quota {
                NexusError::Quota(message)
            } else {
                NexusError::RateLimited {
                    message,
                    retry_after: retry_after(headers),
                }
            }
        }
        400 | 404 | 413 | 422 => {
            NexusError::InvalidRequest(format!("upstream HTTP {status}: {message}"))
        }
        401 | 403 => NexusError::Provider {
            status: Some(status),
            message: format!("authentication failed: {message}"),
            transient: false,
        },
        408 | 409 | 500 | 502 | 503 | 504 | 529 => NexusError::Provider {
            status: Some(status),
            message,
            transient: true,
        },
        _ => NexusError::Provider {
            status: Some(status),
            message,
            transient: false,
        },
    }
}

/// Send a request and turn non-2xx responses into typed errors.
pub async fn send(req: reqwest::RequestBuilder) -> Result<reqwest::Response, NexusError> {
    let resp = req.send().await.map_err(|e| transport_error(&e))?;
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let headers = resp.headers().clone();
    // Bound how much of an error body we read.
    let body = match resp.bytes().await {
        Ok(b) => String::from_utf8_lossy(&b[..b.len().min(64 * 1024)]).into_owned(),
        Err(_) => String::new(),
    };
    Err(status_error(status.as_u16(), &headers, &body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(*k, HeaderValue::from_static(v));
        }
        h
    }

    #[test]
    fn retry_after_parsing() {
        assert_eq!(
            retry_after(&headers(&[("retry-after", "7")])),
            Some(Duration::from_secs(7))
        );
        assert_eq!(
            retry_after(&headers(&[("retry-after-ms", "250"), ("retry-after", "7")])),
            Some(Duration::from_millis(250))
        );
        assert_eq!(
            retry_after(&headers(&[(
                "retry-after",
                "Wed, 21 Oct 2015 07:28:00 GMT"
            )])),
            None
        );
        assert_eq!(retry_after(&headers(&[])), None);
    }

    #[test]
    fn status_mapping() {
        let h = headers(&[("retry-after", "3")]);
        assert!(matches!(
            status_error(429, &h, r#"{"error":{"message":"slow"}}"#),
            NexusError::RateLimited { retry_after: Some(d), .. } if d == Duration::from_secs(3)
        ));
        assert!(matches!(
            status_error(
                429,
                &h,
                r#"{"error":{"message":"no credit","code":"insufficient_quota"}}"#
            ),
            NexusError::Quota(_)
        ));
        for s in [500, 502, 503, 504, 529] {
            assert!(status_error(s, &h, "").is_retryable(), "{s}");
        }
        for s in [400, 401, 403, 404, 422] {
            assert!(!status_error(s, &h, "").is_retryable(), "{s}");
        }
        assert!(matches!(
            status_error(400, &h, "{}"),
            NexusError::InvalidRequest(_)
        ));
    }
}
