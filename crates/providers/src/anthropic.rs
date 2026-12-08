//! Anthropic Messages API adapter (streaming).
//!
//! - Endpoint: `POST {base_url}/v1/messages` with `stream: true`
//!   (default base URL `https://api.anthropic.com`).
//! - Auth: `x-api-key` from the environment variable named by `api_key_env`
//!   (default `ANTHROPIC_API_KEY`) plus `anthropic-version: 2023-06-01`.
//! - Event mapping: `message_start` -> `started`; `text_delta` -> `text_delta`;
//!   `tool_use` blocks with `input_json_delta` -> one `tool_call` at
//!   `content_block_stop`; `message_delta` usage/stop reason + `message_stop`
//!   -> `usage` + `completed`; `error` events -> typed errors.
//! - `usage.input_tokens` is `input_tokens + cache_creation_input_tokens +
//!   cache_read_input_tokens`; the original object is kept in `usage.raw`.

use std::collections::BTreeMap;

use async_trait::async_trait;
use futures::StreamExt;
use nexus_core::redact::Secret;
use nexus_core::types::{
    Capabilities, ContentPart, Event, FinishReason, Health, ImageSource, Modality, Request, Role,
    Usage,
};
use nexus_core::{EventStream, NexusError, Provider};
use serde_json::{Map, Value, json};

use crate::http::{build_client, send};
use crate::sse::{DEFAULT_MAX_EVENT_BYTES, sse_events};

pub const DEFAULT_BASE_URL: &str = "https://api.anthropic.com";
pub const API_VERSION: &str = "2023-06-01";
const DEFAULT_MAX_TOKENS: u32 = 1024;

/// Anthropic adapter. `Debug` never prints the key.
#[derive(Debug)]
pub struct AnthropicProvider {
    name: String,
    base_url: String,
    api_key: Option<Secret>,
    api_key_env: String,
    models: Vec<String>,
    default_max_tokens: u32,
    client: reqwest::Client,
}

impl AnthropicProvider {
    pub fn new(
        name: impl Into<String>,
        base_url: Option<String>,
        api_key: Option<Secret>,
        api_key_env: impl Into<String>,
        models: Vec<String>,
        default_max_tokens: Option<u32>,
    ) -> Result<Self, reqwest::Error> {
        Ok(Self {
            name: name.into(),
            base_url: base_url
                .unwrap_or_else(|| DEFAULT_BASE_URL.to_string())
                .trim_end_matches('/')
                .to_string(),
            api_key,
            api_key_env: api_key_env.into(),
            models,
            default_max_tokens: default_max_tokens.unwrap_or(DEFAULT_MAX_TOKENS),
            client: build_client()?,
        })
    }

    /// Replace the HTTP client (e.g. custom proxy or TLS settings, tests).
    pub fn with_client(mut self, client: reqwest::Client) -> Self {
        self.client = client;
        self
    }

    /// Build the Messages API request body for a normalized request.
    pub fn request_body(&self, request: &Request) -> Value {
        let system: Vec<String> = request
            .messages
            .iter()
            .filter(|m| m.role == Role::System)
            .map(|m| m.joined_text())
            .collect();
        let messages: Vec<Value> = request
            .messages
            .iter()
            .filter(|m| m.role != Role::System)
            .map(|m| {
                let role = match m.role {
                    Role::Assistant => "assistant",
                    // Tool results travel in user turns in the Messages API.
                    _ => "user",
                };
                json!({"role": role, "content": m.content.iter().map(content_part).collect::<Vec<_>>()})
            })
            .collect();
        let mut body = json!({
            "model": request.model,
            "max_tokens": request.max_output_tokens.unwrap_or(self.default_max_tokens),
            "messages": messages,
            "stream": true,
        });
        if !system.is_empty() {
            body["system"] = json!(system.join("\n\n"));
        }
        if let Some(t) = request.temperature {
            body["temperature"] = json!(t);
        }
        if !request.tools.is_empty() {
            body["tools"] = request
                .tools
                .iter()
                .map(|t| {
                    let mut v = json!({"name": t.name, "input_schema": t.input_schema});
                    if let Some(d) = &t.description {
                        v["description"] = json!(d);
                    }
                    v
                })
                .collect();
        }
        body
    }
}

fn content_part(p: &ContentPart) -> Value {
    match p {
        ContentPart::Text { text } => json!({"type": "text", "text": text}),
        ContentPart::Image {
            source: ImageSource::Url { url },
        } => json!({"type": "image", "source": {"type": "url", "url": url}}),
        ContentPart::Image {
            source: ImageSource::Base64 { media_type, data },
        } => {
            json!({"type": "image", "source": {"type": "base64", "media_type": media_type, "data": data}})
        }
        ContentPart::ToolUse { id, name, input } => {
            json!({"type": "tool_use", "id": id, "name": name, "input": input})
        }
        ContentPart::ToolResult {
            tool_use_id,
            content,
            is_error,
        } => {
            json!({"type": "tool_result", "tool_use_id": tool_use_id, "content": content, "is_error": is_error})
        }
    }
}

/// Map Anthropic `stop_reason` to the normalized finish reason.
pub fn map_stop_reason(reason: &str) -> FinishReason {
    match reason {
        "end_turn" | "stop_sequence" | "pause_turn" => FinishReason::Stop,
        "max_tokens" | "model_context_window_exceeded" => FinishReason::Length,
        "tool_use" => FinishReason::ToolCalls,
        "refusal" => FinishReason::ContentFilter,
        _ => FinishReason::Other,
    }
}

/// Map an in-stream `error` event to a typed error.
fn stream_error(v: &Value) -> NexusError {
    let kind = v["error"]["type"].as_str().unwrap_or("");
    let message = v["error"]["message"]
        .as_str()
        .unwrap_or("stream error")
        .to_string();
    match kind {
        "rate_limit_error" => NexusError::RateLimited {
            message,
            retry_after: None,
        },
        "overloaded_error" | "api_error" => NexusError::Provider {
            status: None,
            message: format!("{kind}: {message}"),
            transient: true,
        },
        "invalid_request_error" => NexusError::InvalidRequest(message),
        _ => NexusError::Provider {
            status: None,
            message: format!("{kind}: {message}"),
            transient: false,
        },
    }
}

fn malformed(what: &str) -> NexusError {
    NexusError::Provider {
        status: None,
        message: format!("malformed Anthropic stream: {what}"),
        transient: false,
    }
}

/// Translates Anthropic SSE events into normalized events.
#[derive(Debug, Default)]
pub struct AnthropicStreamMapper {
    tool_blocks: BTreeMap<u64, (String, String, String)>,
    usage: Map<String, Value>,
    stop_reason: Option<String>,
}

impl AnthropicStreamMapper {
    /// Map one SSE `data` payload. Returns events plus whether the stream is done.
    pub fn map(&mut self, data: &str) -> Result<(Vec<Event>, bool), NexusError> {
        let v: Value = serde_json::from_str(data).map_err(|_| malformed("invalid JSON"))?;
        let mut out = Vec::new();
        match v["type"].as_str().unwrap_or("") {
            "message_start" => {
                if let Some(u) = v["message"]["usage"].as_object() {
                    self.usage.extend(u.clone());
                }
                out.push(Event::Started {
                    id: v["message"]["id"].as_str().unwrap_or_default().to_string(),
                    model: v["message"]["model"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string(),
                    provider: None,
                });
            }
            "content_block_start" => {
                let index = v["index"]
                    .as_u64()
                    .ok_or_else(|| malformed("missing index"))?;
                let block = &v["content_block"];
                match block["type"].as_str() {
                    Some("tool_use") => {
                        self.tool_blocks.insert(
                            index,
                            (
                                block["id"].as_str().unwrap_or_default().to_string(),
                                block["name"].as_str().unwrap_or_default().to_string(),
                                String::new(),
                            ),
                        );
                    }
                    Some("text") => {
                        if let Some(t) = block["text"].as_str().filter(|t| !t.is_empty()) {
                            out.push(Event::TextDelta {
                                text: t.to_string(),
                            });
                        }
                    }
                    _ => {}
                }
            }
            "content_block_delta" => {
                let delta = &v["delta"];
                match delta["type"].as_str() {
                    Some("text_delta") => {
                        if let Some(t) = delta["text"].as_str().filter(|t| !t.is_empty()) {
                            out.push(Event::TextDelta {
                                text: t.to_string(),
                            });
                        }
                    }
                    Some("input_json_delta") => {
                        let index = v["index"]
                            .as_u64()
                            .ok_or_else(|| malformed("missing index"))?;
                        if let Some(block) = self.tool_blocks.get_mut(&index) {
                            block
                                .2
                                .push_str(delta["partial_json"].as_str().unwrap_or(""));
                        }
                    }
                    // thinking / signature / citations deltas are not part of v0.1.
                    _ => {}
                }
            }
            "content_block_stop" => {
                let index = v["index"]
                    .as_u64()
                    .ok_or_else(|| malformed("missing index"))?;
                if let Some((id, name, json)) = self.tool_blocks.remove(&index) {
                    let arguments = if json.trim().is_empty() {
                        json!({})
                    } else {
                        serde_json::from_str(&json)
                            .map_err(|_| malformed("tool input is not valid JSON"))?
                    };
                    out.push(Event::ToolCall {
                        id,
                        name,
                        arguments,
                    });
                }
            }
            "message_delta" => {
                if let Some(r) = v["delta"]["stop_reason"].as_str() {
                    self.stop_reason = Some(r.to_string());
                }
                if let Some(u) = v["usage"].as_object() {
                    for (k, val) in u {
                        if !val.is_null() {
                            self.usage.insert(k.clone(), val.clone());
                        }
                    }
                }
            }
            "message_stop" => {
                let n = |k: &str| self.usage.get(k).and_then(Value::as_u64).unwrap_or(0);
                out.push(Event::Usage(Usage {
                    input_tokens: n("input_tokens")
                        + n("cache_creation_input_tokens")
                        + n("cache_read_input_tokens"),
                    output_tokens: n("output_tokens"),
                    cost_usd: None,
                    raw: Some(Value::Object(self.usage.clone())),
                }));
                let raw = self.stop_reason.clone();
                out.push(Event::Completed {
                    finish_reason: raw
                        .as_deref()
                        .map(map_stop_reason)
                        .unwrap_or(FinishReason::Other),
                    raw_finish_reason: raw,
                    attempts: 0,
                });
                return Ok((out, true));
            }
            "error" => return Err(stream_error(&v)),
            // ping and unknown future event types are ignored.
            _ => {}
        }
        Ok((out, false))
    }
}

#[async_trait]
impl Provider for AnthropicProvider {
    fn name(&self) -> &str {
        &self.name
    }

    async fn capabilities(&self) -> Capabilities {
        Capabilities {
            streaming: true,
            tools: true,
            modalities: vec![Modality::Text, Modality::Image],
            max_context_tokens: None,
            models: self.models.clone(),
        }
    }

    async fn stream(&self, request: Request) -> Result<EventStream, NexusError> {
        let Some(key) = &self.api_key else {
            return Err(NexusError::Provider {
                status: None,
                message: format!("{} is not set", self.api_key_env),
                transient: false,
            });
        };
        let body = self.request_body(&request);
        let req = self
            .client
            .post(format!("{}/v1/messages", self.base_url))
            .header("x-api-key", key.expose())
            .header("anthropic-version", API_VERSION)
            .header("accept", "text/event-stream")
            .json(&body);
        let resp = send(req).await?;
        let events = sse_events(resp.bytes_stream(), DEFAULT_MAX_EVENT_BYTES);
        Ok(Box::pin(async_stream::stream! {
            let mut mapper = AnthropicStreamMapper::default();
            let mut events = Box::pin(events);
            while let Some(ev) = events.next().await {
                let ev = match ev {
                    Ok(ev) => ev,
                    Err(e) => { yield Err(e); return; }
                };
                match mapper.map(&ev.data) {
                    Ok((out, done)) => {
                        for e in out { yield Ok(e); }
                        if done { return; }
                    }
                    Err(e) => { yield Err(e); return; }
                }
            }
        }))
    }

    async fn health(&self) -> Health {
        match self.api_key {
            Some(_) => Health::Ok,
            None => Health::Degraded {
                reason: format!("{} is not set", self.api_key_env),
            },
        }
    }
}
