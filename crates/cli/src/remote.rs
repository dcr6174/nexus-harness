//! HTTP client mode: talk to a running gateway.

use std::io::Write;

use anyhow::{Context, Result, bail};
use futures::StreamExt;
use serde_json::{Value, json};

/// Largest SSE frame we buffer before giving up (no unbounded buffering).
const MAX_FRAME_BYTES: usize = 1024 * 1024;

pub struct ChatOptions<'a> {
    pub model: &'a str,
    pub system: Option<&'a str>,
    pub prompt: &'a str,
    pub max_tokens: Option<u32>,
    pub temperature: Option<f32>,
    pub deadline_ms: Option<u64>,
    pub max_cost_usd: Option<f64>,
}

fn client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .build()
        .context("building HTTP client")
}

fn with_auth(req: reqwest::RequestBuilder, key: Option<&str>) -> reqwest::RequestBuilder {
    match key {
        Some(k) => req.bearer_auth(k),
        None => req,
    }
}

fn base(url: &str) -> &str {
    url.trim_end_matches('/')
}

async fn error_text(resp: reqwest::Response) -> String {
    let status = resp.status();
    let body: Value = resp.json().await.unwrap_or(Value::Null);
    let msg = body["error"]["message"]
        .as_str()
        .unwrap_or("request failed");
    format!("HTTP {status}: {msg}")
}

pub async fn health(url: &str) -> Result<()> {
    let resp = client()?
        .get(format!("{}/healthz", base(url)))
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
        .context("gateway unreachable")?;
    if !resp.status().is_success() {
        bail!("unhealthy: HTTP {}", resp.status());
    }
    println!("{}", resp.text().await.unwrap_or_default());
    Ok(())
}

pub async fn models(url: &str, key: Option<&str>) -> Result<()> {
    let resp = with_auth(client()?.get(format!("{}/v1/models", base(url))), key)
        .send()
        .await
        .context("gateway unreachable")?;
    if !resp.status().is_success() {
        bail!("{}", error_text(resp).await);
    }
    let body: Value = resp.json().await.context("decoding models")?;
    for m in body["data"].as_array().into_iter().flatten() {
        println!(
            "{:<24} {:<12} {}",
            m["id"].as_str().unwrap_or(""),
            m["owned_by"].as_str().unwrap_or(""),
            m["nexus_upstream_model"].as_str().unwrap_or("")
        );
    }
    Ok(())
}

pub async fn chat(url: &str, key: Option<&str>, opts: ChatOptions<'_>) -> Result<()> {
    let mut messages = Vec::new();
    if let Some(s) = opts.system {
        messages.push(json!({"role": "system", "content": s}));
    }
    messages.push(json!({"role": "user", "content": opts.prompt}));
    let mut body = json!({
        "model": opts.model,
        "messages": messages,
        "stream": true,
        "stream_options": {"include_usage": true},
    });
    if let Some(v) = opts.max_tokens {
        body["max_tokens"] = json!(v);
    }
    if let Some(v) = opts.temperature {
        body["temperature"] = json!(v);
    }
    if let Some(v) = opts.deadline_ms {
        body["nexus_deadline_ms"] = json!(v);
    }
    if let Some(v) = opts.max_cost_usd {
        body["nexus_max_cost_usd"] = json!(v);
    }
    let resp = with_auth(
        client()?.post(format!("{}/v1/chat/completions", base(url))),
        key,
    )
    .json(&body)
    .send()
    .await
    .context("gateway unreachable")?;
    if !resp.status().is_success() {
        bail!("{}", error_text(resp).await);
    }

    let mut stdout = std::io::stdout().lock();
    let mut buf = String::new();
    let mut bytes = resp.bytes_stream();
    let mut finish = None;
    let mut usage = Value::Null;
    while let Some(chunk) = bytes.next().await {
        let chunk = chunk.context("reading stream")?;
        buf.push_str(&String::from_utf8_lossy(&chunk));
        if buf.len() > MAX_FRAME_BYTES {
            bail!("SSE frame exceeds {MAX_FRAME_BYTES} bytes");
        }
        while let Some(pos) = buf.find("\n\n") {
            let frame: String = buf.drain(..pos + 2).collect();
            for line in frame.lines() {
                let Some(data) = line.strip_prefix("data:").map(str::trim_start) else {
                    continue;
                };
                if data == "[DONE]" {
                    writeln!(stdout)?;
                    let fr = finish.as_deref().unwrap_or("unknown");
                    eprintln!(
                        "[finish={fr} input_tokens={} output_tokens={}]",
                        usage["prompt_tokens"], usage["completion_tokens"]
                    );
                    return Ok(());
                }
                let v: Value = serde_json::from_str(data).context("decoding chunk")?;
                if let Some(err) = v.get("error") {
                    writeln!(stdout)?;
                    bail!(
                        "{} (kind={})",
                        err["message"].as_str().unwrap_or("stream failed"),
                        err["code"].as_str().unwrap_or("unknown")
                    );
                }
                if let Some(text) = v["choices"][0]["delta"]["content"].as_str() {
                    write!(stdout, "{text}")?;
                    stdout.flush()?;
                }
                if let Some(fr) = v["choices"][0]["finish_reason"].as_str() {
                    finish = Some(fr.to_string());
                }
                if v.get("usage").is_some_and(|u| !u.is_null()) {
                    usage = v["usage"].clone();
                }
            }
        }
    }
    bail!("stream ended before [DONE]")
}
