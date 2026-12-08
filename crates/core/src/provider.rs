//! The provider adapter contract.

use std::pin::Pin;

use async_trait::async_trait;
use futures::Stream;

use crate::error::NexusError;
use crate::types::{Capabilities, Event, Health, Request};

/// A boxed stream of normalized events from one provider attempt.
pub type EventStream = Pin<Box<dyn Stream<Item = Result<Event, NexusError>> + Send>>;

/// An adapter that maps a normalized [`Request`] onto one model provider.
///
/// Contract for `stream`:
/// - Errors that happen before any output (connection, HTTP status) are
///   returned as `Err` from `stream` itself or as the first stream item.
/// - The stream yields `started`, then `text_delta` / `tool_call` events,
///   then at most one `usage`, then `completed`. A mid-stream failure is
///   yielded as an `Err` item (or a `failed` event) and ends the stream.
/// - `request.model` already holds the upstream model id chosen by the router.
/// - Dropping the stream must abort the upstream call.
#[async_trait]
pub trait Provider: Send + Sync + 'static {
    /// Configured provider name (the routing key, e.g. `"anthropic"`).
    fn name(&self) -> &str;
    /// Static capabilities of this adapter.
    async fn capabilities(&self) -> Capabilities;
    /// Start one streaming attempt.
    async fn stream(&self, request: Request) -> Result<EventStream, NexusError>;
    /// Cheap readiness probe. Must not spend tokens.
    async fn health(&self) -> Health;
}
