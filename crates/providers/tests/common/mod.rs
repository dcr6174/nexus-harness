//! In-process HTTP stub that replays canned responses and records requests.

#![allow(dead_code)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;

#[derive(Clone, Debug)]
pub struct Canned {
    pub status: u16,
    pub headers: Vec<(&'static str, String)>,
    pub body: String,
}

impl Canned {
    pub fn sse(body: &str) -> Self {
        Self {
            status: 200,
            headers: vec![("content-type", "text/event-stream".into())],
            body: body.to_string(),
        }
    }

    pub fn json(status: u16, body: &str) -> Self {
        Self {
            status,
            headers: vec![("content-type", "application/json".into())],
            body: body.to_string(),
        }
    }

    pub fn header(mut self, k: &'static str, v: &str) -> Self {
        self.headers.push((k, v.to_string()));
        self
    }
}

#[derive(Clone, Debug)]
pub struct Recorded {
    pub headers: HeaderMap,
    pub body: serde_json::Value,
}

#[derive(Clone, Default)]
struct StubState {
    responses: Arc<Mutex<VecDeque<Canned>>>,
    recorded: Arc<Mutex<Vec<Recorded>>>,
}

pub struct Stub {
    pub base: String,
    recorded: Arc<Mutex<Vec<Recorded>>>,
}

impl Stub {
    pub fn calls(&self) -> usize {
        self.recorded.lock().expect("lock").len()
    }

    pub fn last(&self) -> Recorded {
        self.recorded
            .lock()
            .expect("lock")
            .last()
            .cloned()
            .expect("a recorded call")
    }
}

async fn handle(State(state): State<StubState>, headers: HeaderMap, body: Bytes) -> Response {
    state.recorded.lock().expect("lock").push(Recorded {
        headers,
        body: serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null),
    });
    let canned = {
        let mut q = state.responses.lock().expect("lock");
        if q.len() > 1 {
            q.pop_front()
        } else {
            q.front().cloned()
        }
    };
    let Some(c) = canned else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "no canned response").into_response();
    };
    let mut resp = (StatusCode::from_u16(c.status).expect("status"), c.body).into_response();
    for (k, v) in c.headers {
        resp.headers_mut()
            .insert(k, v.parse().expect("header value"));
    }
    resp
}

/// Serve `responses` in order on `path` (the last one repeats).
pub async fn stub(path: &str, responses: Vec<Canned>) -> Stub {
    let state = StubState {
        responses: Arc::new(Mutex::new(responses.into())),
        recorded: Arc::default(),
    };
    let recorded = state.recorded.clone();
    let app = axum::Router::new()
        .route(path, post(handle))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Stub {
        base: format!("http://{addr}"),
        recorded,
    }
}
