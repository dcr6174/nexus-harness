//! OpenAI chat-completions compatibility subset.
//!
//! Supported request fields (anything else is rejected with HTTP 400 so that
//! clients never silently lose a parameter):
//!
//! - `model` (string, required)
//! - `messages` (required): roles `system`, `developer` (treated as system),
//!   `user`, `assistant`; `content` as a string or an array of
//!   `{"type": "text", "text": ...}` parts. `name` is accepted and ignored.
//! - `stream` (bool), `stream_options.include_usage` (bool)
//! - `max_tokens` / `max_completion_tokens` (integer)
//! - `temperature` (number)
//! - `n` (only `1`), `user` (accepted, ignored)
//! - NEXUS extensions: `nexus_deadline_ms` (integer), `nexus_max_cost_usd` (number)

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use nexus_core::types::{
    Budget, ContentPart, FinishReason, Message, Request, Role, SCHEMA_VERSION, Usage,
};

/// Incoming `POST /v1/chat/completions` body.
#[derive(Debug, Deserialize)]
pub struct ChatCompletionRequest {
    pub model: String,
    pub messages: Vec<ChatMessage>,
    #[serde(default)]
    pub stream: bool,
    #[serde(default)]
    pub stream_options: Option<StreamOptions>,
    #[serde(default)]
    pub max_tokens: Option<u32>,
    #[serde(default)]
    pub max_completion_tokens: Option<u32>,
    #[serde(default)]
    pub temperature: Option<f32>,
    #[serde(default)]
    pub n: Option<u32>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub nexus_deadline_ms: Option<u64>,
    #[serde(default)]
    pub nexus_max_cost_usd: Option<f64>,
    /// Captures unsupported fields so they can be rejected explicitly.
    #[serde(flatten)]
    pub unsupported: Map<String, Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamOptions {
    #[serde(default)]
    pub include_usage: bool,
}

#[derive(Debug, Deserialize)]
pub struct ChatMessage {
    pub role: String,
    pub content: ChatContent,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(flatten)]
    pub unsupported: Map<String, Value>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum ChatContent {
    Text(String),
    Parts(Vec<Value>),
}

impl ChatCompletionRequest {
    pub fn include_usage(&self) -> bool {
        self.stream_options
            .as_ref()
            .is_some_and(|o| o.include_usage)
    }

    /// Convert into a normalized request, rejecting unsupported features.
    pub fn into_request(self, id: String) -> Result<Request, String> {
        if !self.unsupported.is_empty() {
            let mut keys: Vec<&str> = self.unsupported.keys().map(String::as_str).collect();
            keys.sort_unstable();
            return Err(format!(
                "unsupported field(s): {} (see README 'OpenAI compatibility subset')",
                keys.join(", ")
            ));
        }
        if self.n.is_some_and(|n| n != 1) {
            return Err("only n = 1 is supported".into());
        }
        if self.max_tokens.is_some() && self.max_completion_tokens.is_some() {
            return Err("set only one of max_tokens and max_completion_tokens".into());
        }
        let mut messages = Vec::with_capacity(self.messages.len());
        for (i, m) in self.messages.into_iter().enumerate() {
            if !m.unsupported.is_empty() {
                let mut keys: Vec<&str> = m.unsupported.keys().map(String::as_str).collect();
                keys.sort_unstable();
                return Err(format!(
                    "messages[{i}]: unsupported field(s): {}",
                    keys.join(", ")
                ));
            }
            let role = match m.role.as_str() {
                "system" | "developer" => Role::System,
                "user" => Role::User,
                "assistant" => Role::Assistant,
                other => return Err(format!("messages[{i}]: unsupported role {other:?}")),
            };
            let text = match m.content {
                ChatContent::Text(t) => t,
                ChatContent::Parts(parts) => {
                    let mut out = String::new();
                    for part in parts {
                        match (part.get("type").and_then(Value::as_str), part.get("text")) {
                            (Some("text"), Some(Value::String(t))) => out.push_str(t),
                            (Some(kind), _) => {
                                return Err(format!(
                                    "messages[{i}]: unsupported content part type {kind:?}"
                                ));
                            }
                            _ => return Err(format!("messages[{i}]: malformed content part")),
                        }
                    }
                    out
                }
            };
            messages.push(Message {
                role,
                content: vec![ContentPart::Text { text }],
            });
        }
        Ok(Request {
            schema_version: SCHEMA_VERSION.to_string(),
            id,
            model: self.model,
            messages,
            tools: Vec::new(),
            deadline_ms: self.nexus_deadline_ms,
            max_output_tokens: self.max_completion_tokens.or(self.max_tokens),
            temperature: self.temperature,
            budget: self.nexus_max_cost_usd.map(|c| Budget {
                max_cost_usd: Some(c),
            }),
        })
    }
}

/// OpenAI-style usage object.
pub fn usage_json(u: &Usage) -> Value {
    json!({
        "prompt_tokens": u.input_tokens,
        "completion_tokens": u.output_tokens,
        "total_tokens": u.input_tokens + u.output_tokens,
    })
}

/// Builder for `chat.completion.chunk` objects of one response.
#[derive(Debug, Clone)]
pub struct ChunkWriter {
    pub id: String,
    pub created: u64,
    pub model: String,
}

impl ChunkWriter {
    fn chunk(&self, choices: Value) -> Value {
        json!({
            "id": self.id,
            "object": "chat.completion.chunk",
            "created": self.created,
            "model": self.model,
            "choices": choices,
        })
    }

    pub fn role(&self) -> Value {
        self.chunk(json!([{"index": 0, "delta": {"role": "assistant", "content": ""}, "finish_reason": null}]))
    }

    pub fn content(&self, text: &str) -> Value {
        self.chunk(json!([{"index": 0, "delta": {"content": text}, "finish_reason": null}]))
    }

    pub fn tool_call(&self, index: usize, id: &str, name: &str, arguments: &Value) -> Value {
        self.chunk(json!([{"index": 0, "delta": {"tool_calls": [{
            "index": index,
            "id": id,
            "type": "function",
            "function": {"name": name, "arguments": arguments.to_string()}
        }]}, "finish_reason": null}]))
    }

    pub fn finish(&self, reason: FinishReason) -> Value {
        self.chunk(json!([{"index": 0, "delta": {}, "finish_reason": reason.as_openai()}]))
    }

    pub fn usage(&self, u: &Usage) -> Value {
        let mut v = self.chunk(json!([]));
        v["usage"] = usage_json(u);
        v
    }
}

/// Non-streaming `chat.completion` response.
#[derive(Debug, Serialize)]
pub struct ChatCompletion {
    pub id: String,
    pub object: &'static str,
    pub created: u64,
    pub model: String,
    pub choices: Vec<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Value>,
    /// NEXUS extension: routing, attempts, estimated cost, original finish reason.
    pub nexus: Value,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(v: Value) -> ChatCompletionRequest {
        serde_json::from_value(v).expect("parse")
    }

    #[test]
    fn converts_supported_subset() {
        let req = parse(json!({
            "model": "mock",
            "messages": [
                {"role": "developer", "content": "be brief"},
                {"role": "user", "content": [{"type": "text", "text": "hi "}, {"type": "text", "text": "there"}], "name": "bob"}
            ],
            "stream": true,
            "stream_options": {"include_usage": true},
            "max_completion_tokens": 9,
            "temperature": 0.5,
            "n": 1,
            "nexus_deadline_ms": 1000,
            "nexus_max_cost_usd": 0.5
        }));
        assert!(req.include_usage());
        let r = req.into_request("id".into()).expect("convert");
        assert_eq!(r.messages[0].role, Role::System);
        assert_eq!(r.messages[1].joined_text(), "hi there");
        assert_eq!(r.max_output_tokens, Some(9));
        assert_eq!(r.deadline_ms, Some(1000));
        assert_eq!(r.budget.and_then(|b| b.max_cost_usd), Some(0.5));
    }

    #[test]
    fn rejects_unsupported_features() {
        let cases = [
            json!({"model": "m", "messages": [{"role": "user", "content": "x"}], "tools": []}),
            json!({"model": "m", "messages": [{"role": "user", "content": "x"}], "n": 2}),
            json!({"model": "m", "messages": [{"role": "tool", "content": "x"}]}),
            json!({"model": "m", "messages": [{"role": "user", "content": [{"type": "image_url", "image_url": {"url": "u"}}]}]}),
            json!({"model": "m", "messages": [{"role": "assistant", "content": "x", "tool_calls": []}]}),
            json!({"model": "m", "messages": [{"role": "user", "content": "x"}], "max_tokens": 1, "max_completion_tokens": 1}),
        ];
        for c in cases {
            let text = c.to_string();
            assert!(
                parse(c).into_request("id".into()).is_err(),
                "accepted: {text}"
            );
        }
    }
}
