//! Normalized request, event and capability contracts.
//!
//! Every type here is (de)serializable with serde and versioned through
//! [`SCHEMA_VERSION`]. Field names are `snake_case`; enums are tagged with a
//! `type` field. See `docs/schemas.md` for JSON examples.

use serde::{Deserialize, Serialize};

use crate::error::ErrorKind;

/// Version of the normalized wire contract. Bumped on breaking changes.
pub const SCHEMA_VERSION: &str = "nexus.v0";

fn default_schema_version() -> String {
    SCHEMA_VERSION.to_string()
}

/// A normalized model request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Request {
    /// Contract version; defaults to [`SCHEMA_VERSION`] when absent.
    #[serde(default = "default_schema_version")]
    pub schema_version: String,
    /// Caller- or gateway-assigned request id.
    pub id: String,
    /// Model preference: an alias, a `provider/model` pair or a bare model id.
    pub model: String,
    /// Conversation messages in order.
    pub messages: Vec<Message>,
    /// Tool definitions offered to the model. NEXUS never executes tools in v0.1.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<ToolSpec>,
    /// Maximum wall time for the whole run (all attempts), in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
    /// Maximum number of output tokens requested from the model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    /// Sampling temperature, passed through to providers that support it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f32>,
    /// Spend limits for this request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<Budget>,
}

impl Request {
    /// Convenience constructor for a single user text message.
    pub fn user_text(
        id: impl Into<String>,
        model: impl Into<String>,
        text: impl Into<String>,
    ) -> Self {
        Self {
            schema_version: SCHEMA_VERSION.to_string(),
            id: id.into(),
            model: model.into(),
            messages: vec![Message::text(Role::User, text)],
            tools: Vec::new(),
            deadline_ms: None,
            max_output_tokens: None,
            temperature: None,
            budget: None,
        }
    }

    /// Total characters of text content across all messages (used for size
    /// limits and rough token estimates).
    pub fn text_chars(&self) -> usize {
        self.messages
            .iter()
            .flat_map(|m| m.content.iter())
            .map(ContentPart::text_len)
            .sum()
    }
}

/// Spend limits for a request.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Budget {
    /// Reject the request if the pre-call cost estimate exceeds this (USD).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cost_usd: Option<f64>,
}

/// Message author role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    System,
    User,
    Assistant,
    Tool,
}

/// One conversation message made of typed content parts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Message {
    pub role: Role,
    pub content: Vec<ContentPart>,
}

impl Message {
    /// A message with a single text part.
    pub fn text(role: Role, text: impl Into<String>) -> Self {
        Self {
            role,
            content: vec![ContentPart::Text { text: text.into() }],
        }
    }

    /// Concatenated text of all text parts.
    pub fn joined_text(&self) -> String {
        self.content
            .iter()
            .filter_map(|p| match p {
                ContentPart::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("")
    }
}

/// A typed piece of message content.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentPart {
    Text {
        text: String,
    },
    Image {
        source: ImageSource,
    },
    /// A tool invocation previously emitted by the model (assistant turn).
    ToolUse {
        id: String,
        name: String,
        input: serde_json::Value,
    },
    /// The result of a tool invocation (tool turn).
    ToolResult {
        tool_use_id: String,
        content: String,
        #[serde(default)]
        is_error: bool,
    },
}

impl ContentPart {
    fn text_len(&self) -> usize {
        match self {
            ContentPart::Text { text } => text.len(),
            ContentPart::ToolResult { content, .. } => content.len(),
            ContentPart::ToolUse { input, .. } => input.to_string().len(),
            ContentPart::Image { .. } => 0,
        }
    }
}

/// Where an image comes from.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ImageSource {
    Url { url: String },
    Base64 { media_type: String, data: String },
}

/// A tool definition offered to the model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolSpec {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// JSON Schema for the tool arguments.
    pub input_schema: serde_json::Value,
    /// Whether invoking the tool has external side effects. Side-effecting
    /// tools are never retried and require explicit approval once tool
    /// execution exists.
    #[serde(default)]
    pub side_effects: bool,
}

/// Normalized reason a model stopped producing output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    Stop,
    Length,
    ToolCalls,
    ContentFilter,
    Other,
}

impl FinishReason {
    /// The normalized name (`stop`, `length`, ...), as serialized.
    pub fn as_str(&self) -> &'static str {
        match self {
            FinishReason::Stop => "stop",
            FinishReason::Length => "length",
            FinishReason::ToolCalls => "tool_calls",
            FinishReason::ContentFilter => "content_filter",
            FinishReason::Other => "other",
        }
    }

    /// OpenAI-style string for the compatibility layer.
    pub fn as_openai(&self) -> &'static str {
        match self {
            FinishReason::Stop | FinishReason::Other => "stop",
            FinishReason::Length => "length",
            FinishReason::ToolCalls => "tool_calls",
            FinishReason::ContentFilter => "content_filter",
        }
    }
}

/// Token usage, with the provider's original usage payload preserved.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// Estimated cost in USD from the configured price table, if priced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    /// Provider-specific usage object exactly as received.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw: Option<serde_json::Value>,
}

/// Serializable error description carried by [`Event::Failed`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ErrorInfo {
    pub kind: ErrorKind,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
}

/// A normalized streaming response event.
///
/// A well-formed run emits `started`, then any number of `text_delta` and
/// `tool_call` events, then optionally `usage`, then exactly one of
/// `completed` or `failed`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    Started {
        id: String,
        model: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider: Option<String>,
    },
    TextDelta {
        text: String,
    },
    ToolCall {
        id: String,
        name: String,
        arguments: serde_json::Value,
    },
    Usage(Usage),
    Completed {
        finish_reason: FinishReason,
        /// The provider's original finish/stop reason string.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        raw_finish_reason: Option<String>,
        /// Number of provider attempts made by the kernel (0 when emitted by a provider).
        #[serde(default)]
        attempts: u32,
    },
    Failed {
        error: ErrorInfo,
        #[serde(default)]
        attempts: u32,
    },
}

impl Event {
    /// True for `completed` and `failed`.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Event::Completed { .. } | Event::Failed { .. })
    }
}

/// Input modality supported by a provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Modality {
    Text,
    Image,
}

/// What a provider adapter can do.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Capabilities {
    pub streaming: bool,
    pub tools: bool,
    pub modalities: Vec<Modality>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_context_tokens: Option<u32>,
    /// Model ids this adapter is configured to serve.
    pub models: Vec<String>,
}

/// Result of a provider health probe.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Health {
    /// The adapter is configured and believed usable.
    Ok,
    /// The adapter is configured but degraded or unconfigured (e.g. no key).
    Degraded { reason: String },
}

/// A routable model as listed by `/v1/models`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelInfo {
    /// The id clients send as `model`.
    pub id: String,
    pub provider: String,
    /// The upstream model id the provider receives.
    pub upstream_model: String,
}
