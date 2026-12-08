//! Minimal, bounded Server-Sent Events parser for provider responses.

use bytes::Bytes;
use futures::{Stream, StreamExt};
use nexus_core::NexusError;

use crate::http::transport_error;

/// One dispatched SSE event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    /// The `event:` field, if present.
    pub event: Option<String>,
    /// `data:` lines joined with `\n`.
    pub data: String,
}

/// Default upper bound for a single event (protects against unbounded buffering).
pub const DEFAULT_MAX_EVENT_BYTES: usize = 4 * 1024 * 1024;

/// Incremental parser state, usable without any I/O (unit-testable).
#[derive(Debug, Default)]
pub struct SseParser {
    buf: Vec<u8>,
    event: Option<String>,
    data: Vec<String>,
    max_event_bytes: usize,
}

impl SseParser {
    pub fn new(max_event_bytes: usize) -> Self {
        Self {
            max_event_bytes,
            ..Self::default()
        }
    }

    /// Feed bytes; returns all events completed by this chunk.
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, NexusError> {
        self.buf.extend_from_slice(chunk);
        let mut out = Vec::new();
        while let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
            let mut line: Vec<u8> = self.buf.drain(..=pos).collect();
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            let line = String::from_utf8_lossy(&line).into_owned();
            if let Some(ev) = self.line(&line) {
                out.push(ev);
            }
        }
        let pending: usize = self.buf.len() + self.data.iter().map(String::len).sum::<usize>();
        if pending > self.max_event_bytes {
            return Err(NexusError::Provider {
                status: None,
                message: format!("SSE event exceeds {} bytes", self.max_event_bytes),
                transient: false,
            });
        }
        Ok(out)
    }

    /// Flush at end of stream.
    pub fn finish(&mut self) -> Option<SseEvent> {
        if !self.buf.is_empty() {
            let rest = String::from_utf8_lossy(&std::mem::take(&mut self.buf)).into_owned();
            if let Some(ev) = self.line(rest.trim_end_matches('\r')) {
                return Some(ev);
            }
        }
        self.dispatch()
    }

    fn line(&mut self, line: &str) -> Option<SseEvent> {
        if line.is_empty() {
            return self.dispatch();
        }
        if line.starts_with(':') {
            return None;
        }
        let (field, value) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line, ""),
        };
        match field {
            "data" => self.data.push(value.to_string()),
            "event" => self.event = Some(value.to_string()),
            _ => {}
        }
        None
    }

    fn dispatch(&mut self) -> Option<SseEvent> {
        if self.data.is_empty() && self.event.is_none() {
            return None;
        }
        let ev = SseEvent {
            event: self.event.take(),
            data: std::mem::take(&mut self.data).join("\n"),
        };
        Some(ev)
    }
}

/// Turn a byte stream into a stream of SSE events.
pub fn sse_events<S>(
    bytes: S,
    max_event_bytes: usize,
) -> impl Stream<Item = Result<SseEvent, NexusError>> + Send
where
    S: Stream<Item = Result<Bytes, reqwest::Error>> + Send + 'static,
{
    async_stream::stream! {
        let mut parser = SseParser::new(max_event_bytes);
        let mut bytes = Box::pin(bytes);
        while let Some(chunk) = bytes.next().await {
            let chunk = match chunk {
                Ok(c) => c,
                Err(e) => { yield Err(transport_error(&e)); return; }
            };
            match parser.push(&chunk) {
                Ok(events) => for ev in events { yield Ok(ev) },
                Err(e) => { yield Err(e); return; }
            }
        }
        if let Some(ev) = parser.finish() {
            yield Ok(ev);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_split_chunks_comments_and_crlf() {
        let mut p = SseParser::new(1024);
        let mut events = p
            .push(b": keep-alive\r\nevent: ping\r\ndata: {\"a\"")
            .expect("push");
        assert!(events.is_empty());
        events.extend(
            p.push(b":1}\r\n\r\ndata: line1\ndata:line2\n\n")
                .expect("push"),
        );
        assert_eq!(
            events,
            vec![
                SseEvent {
                    event: Some("ping".into()),
                    data: "{\"a\":1}".into()
                },
                SseEvent {
                    event: None,
                    data: "line1\nline2".into()
                },
            ]
        );
        assert_eq!(p.finish(), None);
    }

    #[test]
    fn flushes_trailing_event_without_blank_line() {
        let mut p = SseParser::new(1024);
        assert!(p.push(b"data: [DONE]").expect("push").is_empty());
        assert_eq!(
            p.finish(),
            Some(SseEvent {
                event: None,
                data: "[DONE]".into()
            })
        );
    }

    #[test]
    fn rejects_oversized_events() {
        let mut p = SseParser::new(16);
        assert!(p.push(&[b'x'; 64]).is_err());
    }
}
