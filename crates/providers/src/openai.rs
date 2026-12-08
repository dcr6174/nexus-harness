//! OpenAI-compatible chat-completions adapter (streaming).
//!
//! Works with any server implementing `POST {base_url}/chat/completions` with
//! SSE streaming: OpenAI (`https://api.openai.com/v1`), Ollama
//! (`http://localhost:11434/v1`), vLLM (`http://host:8000/v1`), and others.
//!
//! - Auth: optional `Authorization: Bearer` from the env var named by `api_key_env`.
//! - Sends `stream: true` and `stream_options.include_usage: true`.
//! - Maps `delta.content` -> `text_delta`; accumulates `delta.tool_calls`
//!   fragments per index and emits complete `tool_call` events when the
//!   choice finishes; the usage chunk -> `usage`; `[DONE]` -> `completed`.

use std::collections::BTreeMap;

use async_trait::async_trait;
use futures::StreamExt;
use nexus_core::redact::Secret;
use nexus_core::types::{
    Capabilities, ContentPart, Event, FinishReason, Health, ImageSource, Modality, Request, Role,
    Usage,
};
use nexus_core::{EventStream, NexusError, Provider};
use serde_json::{Value, json};

use crate::http::{build_client, send};
use crate::sse::{DEFAULT_MAX_EVENT_BYTES, sse_events};

pub const DEFAULT_BASE_URL: &str = "https://api.openai.com/v1";

/// OpenAI-compatible adapter. `Debug` never prints the key.
#[derive(Debug)]
pub struct OpenAiCompatProvider {
    name: String,
    base_url: String,
    api_key: Option<Secret>,
    /// Env var that was configured but is empty/missing (for health reporting).
    missing_key_env: Option<String>,
    models: Vec<String>,
    max_tokens_field: String,
    client: reqwest::Client,
}

impl OpenAiCompatProvider {
    pub fn new(
        name: impl Into<String>,
        base_url: Option<String>,
        api_key: Option<Secret>,
        missing_key_env: Option<String>,
        models: Vec<String>,
        max_tokens_field: Option<String>,
    ) -> Result<Self, reqwest::Error> {
        Ok(Self {
            name: name.into(),
            base_url: base_url
                .unwrap_or_else(|| DEFAULT_BASE_URL.to_string())
                .trim_end_matches('/')
                .to_string(),
            api_key,
            missing_key_env,
            models,
            max_tokens_field: max_tokens_field.unwrap_or_else(|| "max_tokens".to_string()),
            client: build_client()?,
        })
    }

    /// Replace the HTTP client (e.g. custom proxy or TLS settings, tests).
    pub fn with_client(mut self, client: reqwest::Client) -> Self {
        self.client = client;
        self
    }

    /// Build the chat-completions request body for a normalized request.
    pub fn request_body(&self, request: &Request) -> Value {
        let mut messages = Vec::new();
        for m in &request.messages {
            match m.role {
                Role::System => {
                    messages.push(json!({"role": "system", "content": m.joined_text()}))
                }
                Role::User => {
                    messages.push(json!({"role": "user", "content": user_content(&m.content)}))
                }
                Role::Assistant => {
                    let text = m.joined_text();
                    let calls: Vec<Value> = m
                        .content
                        .iter()
                        .filter_map(|p| match p {
                            ContentPart::ToolUse { id, name, input } => Some(json!({
                                "id": id,
                                "type": "function",
                                "function": {"name": name, "arguments": input.to_string()}
                            })),
                            _ => None,
                        })
                        .collect();
                    let mut msg = json!({"role": "assistant", "content": if text.is_empty() && !calls.is_empty() { Value::Null } else { json!(text) }});
                    if !calls.is_empty() {
                        msg["tool_calls"] = Value::Array(calls);
                    }
                    messages.push(msg);
                }
                Role::Tool => {
                    for p in &m.content {
                        if let ContentPart::ToolResult {
                            tool_use_id,
                            content,
                            ..
                        } = p
                        {
                            messages.push(json!({"role": "tool", "tool_call_id": tool_use_id, "content": content}));
                        }
                    }
                }
            }
        }
        let mut body = json!({
            "model": request.model,
            "messages": messages,
            "stream": true,
            "stream_options": {"include_usage": true},
        });
        if let Some(n) = request.max_output_tokens {
            body[self.max_tokens_field.as_str()] = json!(n);
        }
        if let Some(t) = request.temperature {
            body["temperature"] = json!(t);
        }
        if !request.tools.is_empty() {
            body["tools"] = request
                .tools
                .iter()
                .map(|t| {
                    let mut f = json!({"name": t.name, "parameters": t.input_schema});
                    if let Some(d) = &t.description {
                        f["description"] = json!(d);
                    }
                    json!({"type": "function", "function": f})
                })
                .collect();
        }
        body
    }
}

fn user_content(parts: &[ContentPart]) -> Value {
    if parts.iter().all(|p| matches!(p, ContentPart::Text { .. })) {
        let text: String = parts
            .iter()
            .filter_map(|p| match p {
                ContentPart::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        return json!(text);
    }
    parts
        .iter()
        .filter_map(|p| match p {
            ContentPart::Text { text } => Some(json!({"type": "text", "text": text})),
            ContentPart::Image { source } => {
                let url = match source {
                    ImageSource::Url { url } => url.clone(),
                    ImageSource::Base64 { media_type, data } => {
                        format!("data:{media_type};base64,{data}")
                    }
                };
                Some(json!({"type": "image_url", "image_url": {"url": url}}))
            }
            _ => None,
        })
        .collect()
}

/// Map an OpenAI `finish_reason` to the normalized finish reason.
pub fn map_finish_reason(reason: &str) -> FinishReason {
    match reason {
        "stop" => FinishReason::Stop,
        "length" => FinishReason::Length,
        "tool_calls" | "function_call" => FinishReason::ToolCalls,
        "content_filter" => FinishReason::ContentFilter,
        _ => FinishReason::Other,
    }
}

fn malformed(what: &str) -> NexusError {
    NexusError::Provider {
        status: None,
        message: format!("malformed chat-completions stream: {what}"),
        transient: false,
    }
}

/// Translates chat-completion chunks into normalized events.
#[derive(Debug, Default)]
pub struct OpenAiStreamMapper {
    started: bool,
    tool_calls: BTreeMap<u64, (String, String, String)>,
    finish_reason: Option<String>,
    usage: Option<Value>,
}

impl OpenAiStreamMapper {
    fn flush_tool_calls(&mut self, out: &mut Vec<Event>) {
        for (_, (id, name, args)) in std::mem::take(&mut self.tool_calls) {
            // Keep unparseable arguments verbatim rather than failing the run.
            let arguments = if args.trim().is_empty() {
                json!({})
            } else {
                serde_json::from_str(&args).unwrap_or(Value::String(args))
            };
            out.push(Event::ToolCall {
                id,
                name,
                arguments,
            });
        }
    }

    /// Final events (`usage`, `completed`) once the stream is over.
    pub fn finish(&mut self) -> Vec<Event> {
        let mut out = Vec::new();
        self.flush_tool_calls(&mut out);
        if let Some(raw) = self.usage.take() {
            out.push(Event::Usage(Usage {
                input_tokens: raw["prompt_tokens"].as_u64().unwrap_or(0),
                output_tokens: raw["completion_tokens"].as_u64().unwrap_or(0),
                cost_usd: None,
                raw: Some(raw),
            }));
        }
        let raw = self.finish_reason.clone();
        out.push(Event::Completed {
            finish_reason: raw
                .as_deref()
                .map(map_finish_reason)
                .unwrap_or(FinishReason::Other),
            raw_finish_reason: raw,
            attempts: 0,
        });
        out
    }

    /// Whether a finish reason has been seen (lenient end-of-stream handling).
    pub fn saw_finish(&self) -> bool {
        self.finish_reason.is_some()
    }

    /// Map one SSE `data` payload. Returns events plus whether the stream is done.
    pub fn map(&mut self, data: &str) -> Result<(Vec<Event>, bool), NexusError> {
        if data.trim() == "[DONE]" {
            return Ok((self.finish(), true));
        }
        let v: Value = serde_json::from_str(data).map_err(|_| malformed("invalid JSON"))?;
        if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
            let message = err["message"]
                .as_str()
                .unwrap_or("stream error")
                .to_string();
            return Err(NexusError::Provider {
                status: None,
                message,
                transient: false,
            });
        }
        let mut out = Vec::new();
        if !self.started {
            self.started = true;
            out.push(Event::Started {
                id: v["id"].as_str().unwrap_or_default().to_string(),
                model: v["model"].as_str().unwrap_or_default().to_string(),
                provider: None,
            });
        }
        if let Some(u) = v.get("usage").filter(|u| u.is_object()) {
            self.usage = Some(u.clone());
        }
        if let Some(choice) = v["choices"].as_array().and_then(|c| c.first()) {
            let delta = &choice["delta"];
            if let Some(t) = delta["content"].as_str().filter(|t| !t.is_empty()) {
                out.push(Event::TextDelta {
                    text: t.to_string(),
                });
            }
            for call in delta["tool_calls"].as_array().into_iter().flatten() {
                let index = call["index"].as_u64().unwrap_or(0);
                let entry = self.tool_calls.entry(index).or_default();
                if let Some(id) = call["id"].as_str() {
                    entry.0 = id.to_string();
                }
                if let Some(name) = call["function"]["name"].as_str() {
                    entry.1.push_str(name);
                }
                if let Some(args) = call["function"]["arguments"].as_str() {
                    entry.2.push_str(args);
                }
            }
            if let Some(r) = choice["finish_reason"].as_str() {
                self.finish_reason = Some(r.to_string());
                self.flush_tool_calls(&mut out);
            }
        }
        Ok((out, false))
    }
}

#[async_trait]
impl Provider for OpenAiCompatProvider {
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
        let body = self.request_body(&request);
        let mut req = self
            .client
            .post(format!("{}/chat/completions", self.base_url))
            .header("accept", "text/event-stream")
            .json(&body);
        if let Some(key) = &self.api_key {
            req = req.bearer_auth(key.expose());
        }
        let resp = send(req).await?;
        let events = sse_events(resp.bytes_stream(), DEFAULT_MAX_EVENT_BYTES);
        Ok(Box::pin(async_stream::stream! {
            let mut mapper = OpenAiStreamMapper::default();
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
            // Some servers omit [DONE]; accept a clean end after a finish reason.
            if mapper.saw_finish() {
                for e in mapper.finish() { yield Ok(e); }
            }
        }))
    }

    async fn health(&self) -> Health {
        match &self.missing_key_env {
            Some(env) => Health::Degraded {
                reason: format!("{env} is not set"),
            },
            None => Health::Ok,
        }
    }
}
