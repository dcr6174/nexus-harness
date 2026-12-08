//! `nexus bench`: measure gateway overhead against the mock provider.
//!
//! Three layers are timed with identical mock workloads so the differences
//! isolate each layer's cost:
//! 1. `provider`: the mock adapter's stream consumed directly (no kernel);
//! 2. `kernel`: the execution kernel in-process (routing, channel, task);
//! 3. `http`: full gateway over loopback HTTP with SSE, using a reqwest client
//!    in the same process.
//!
//! The mock uses zero delay, so the numbers are pure harness overhead, not
//! model performance. Client and server share the machine (and process), so
//! treat results as an upper bound on overhead for this machine only.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::Args;
use futures::StreamExt;
use nexus_core::config::NexusConfig;
use nexus_core::types::{Event, Request};
use nexus_core::{Kernel, Provider};
use nexus_gateway::{AppState, bind, serve};
use nexus_providers::mock::{MockProvider, MockResponse, MockScenario};
use serde_json::json;
use tokio_util::sync::CancellationToken;

#[derive(Args, Debug, Clone)]
pub struct BenchArgs {
    /// Measured requests per layer.
    #[arg(long, default_value_t = 2000)]
    requests: usize,
    /// Concurrent in-flight requests.
    #[arg(long, default_value_t = 16)]
    concurrency: usize,
    /// Text chunks (events) streamed per response.
    #[arg(long, default_value_t = 32)]
    chunks: usize,
    /// Unmeasured warm-up requests per layer.
    #[arg(long, default_value_t = 200)]
    warmup: usize,
    /// Print results as JSON.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Clone, Copy)]
struct Sample {
    total: Duration,
    ttft: Duration,
    events: usize,
}

#[derive(Debug, serde::Serialize)]
struct LayerReport {
    layer: &'static str,
    requests: usize,
    wall_ms: f64,
    requests_per_sec: f64,
    events_per_sec: f64,
    latency_ms: Percentiles,
    ttft_ms: Percentiles,
    /// Text events expected but not received, summed over all requests.
    dropped_events: usize,
}

#[derive(Debug, serde::Serialize)]
struct Percentiles {
    p50: f64,
    p95: f64,
    p99: f64,
    max: f64,
}

fn percentiles(mut v: Vec<Duration>) -> Percentiles {
    v.sort_unstable();
    let pick = |p: f64| {
        if v.is_empty() {
            return 0.0;
        }
        let idx = ((p * v.len() as f64).ceil() as usize).clamp(1, v.len()) - 1;
        v[idx].as_secs_f64() * 1000.0
    };
    Percentiles {
        p50: pick(0.50),
        p95: pick(0.95),
        p99: pick(0.99),
        max: pick(1.0),
    }
}

fn report(
    layer: &'static str,
    samples: Vec<Sample>,
    wall: Duration,
    dropped: usize,
) -> LayerReport {
    let events: usize = samples.iter().map(|s| s.events).sum();
    let secs = wall.as_secs_f64().max(f64::EPSILON);
    LayerReport {
        layer,
        requests: samples.len(),
        wall_ms: secs * 1000.0,
        requests_per_sec: samples.len() as f64 / secs,
        events_per_sec: events as f64 / secs,
        latency_ms: percentiles(samples.iter().map(|s| s.total).collect()),
        ttft_ms: percentiles(samples.iter().map(|s| s.ttft).collect()),
        dropped_events: dropped,
    }
}

async fn run_layer<F, Fut>(n: usize, concurrency: usize, f: F) -> Result<(Vec<Sample>, Duration)>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<Sample>>,
{
    let start = Instant::now();
    let results: Vec<Result<Sample>> = futures::stream::iter(0..n)
        .map(|_| f())
        .buffer_unordered(concurrency)
        .collect()
        .await;
    let wall = start.elapsed();
    let samples = results.into_iter().collect::<Result<Vec<_>>>()?;
    Ok((samples, wall))
}

fn request() -> Request {
    Request::user_text("bench", "bench", "benchmark prompt")
}

async fn provider_sample(p: Arc<MockProvider>) -> Result<Sample> {
    let start = Instant::now();
    let mut ttft = None;
    let mut events = 0;
    let mut s = p.stream(request()).await?;
    while let Some(ev) = s.next().await {
        if let Ok(Event::TextDelta { .. }) = ev {
            ttft.get_or_insert_with(|| start.elapsed());
            events += 1;
        }
    }
    Ok(Sample {
        total: start.elapsed(),
        ttft: ttft.unwrap_or_default(),
        events,
    })
}

async fn kernel_sample(k: Arc<Kernel>) -> Result<Sample> {
    let start = Instant::now();
    let mut ttft = None;
    let mut events = 0;
    let mut run = k.submit(request(), CancellationToken::new())?;
    while let Some(ev) = run.next().await {
        match ev {
            Event::TextDelta { .. } => {
                ttft.get_or_insert_with(|| start.elapsed());
                events += 1;
            }
            Event::Failed { error, .. } => bail!("kernel run failed: {}", error.message),
            _ => {}
        }
    }
    Ok(Sample {
        total: start.elapsed(),
        ttft: ttft.unwrap_or_default(),
        events,
    })
}

async fn http_sample(client: reqwest::Client, url: Arc<String>) -> Result<Sample> {
    let body = json!({
        "model": "bench",
        "messages": [{"role": "user", "content": "benchmark prompt"}],
        "stream": true
    });
    let start = Instant::now();
    let resp = client.post(url.as_str()).json(&body).send().await?;
    if !resp.status().is_success() {
        bail!("HTTP {}", resp.status());
    }
    let mut ttft = None;
    let mut events = 0;
    let mut buf = String::new();
    let mut bytes = resp.bytes_stream();
    let mut done = false;
    while let Some(chunk) = bytes.next().await {
        buf.push_str(&String::from_utf8_lossy(&chunk?));
        while let Some(pos) = buf.find("\n\n") {
            let frame: String = buf.drain(..pos + 2).collect();
            if frame.contains("\"content\":\"tok") {
                ttft.get_or_insert_with(|| start.elapsed());
                events += 1;
            }
            if frame.contains("[DONE]") {
                done = true;
            }
        }
    }
    if !done {
        bail!("stream ended without [DONE]");
    }
    Ok(Sample {
        total: start.elapsed(),
        ttft: ttft.unwrap_or_default(),
        events,
    })
}

pub async fn run(args: BenchArgs) -> Result<()> {
    if args.requests == 0 || args.concurrency == 0 {
        bail!("--requests and --concurrency must be > 0");
    }
    let scenario = MockScenario {
        response: MockResponse::Generated(args.chunks),
        chunk_delay: Duration::ZERO,
        failure: None,
        input_tokens: None,
        output_tokens: None,
    };
    let mock = Arc::new(MockProvider::single("mock", "bench", scenario));
    let config = NexusConfig::default();
    let state =
        AppState::with_providers(&config, vec![mock.clone() as Arc<dyn Provider>], Vec::new())
            .await?;
    let kernel = state.kernel.clone();
    let (listener, addr) = bind("127.0.0.1:0").await?;
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(listener, state, async {
        let _ = stop_rx.await;
    }));
    let client = reqwest::Client::builder()
        .no_proxy()
        .pool_max_idle_per_host(args.concurrency)
        .build()
        .context("building client")?;
    let url = Arc::new(format!("http://{addr}/v1/chat/completions"));

    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    let configuration = json!({
        "requests_per_layer": args.requests,
        "warmup_per_layer": args.warmup,
        "concurrency": args.concurrency,
        "chunks_per_response": args.chunks,
        "mock_chunk_delay_ms": 0,
        "kernel_channel_capacity": config.kernel.channel_capacity,
        "transport": "HTTP/1.1 loopback, SSE, client and server in one process",
        "tokio_runtime": "multi-thread, default worker count",
        "available_parallelism": cpus,
        "build_profile": profile,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "nexus_version": env!("CARGO_PKG_VERSION"),
    });
    if !args.json {
        println!(
            "configuration: {}",
            serde_json::to_string_pretty(&configuration)?
        );
        if profile == "debug" {
            println!(
                "WARNING: debug build; use `cargo run --release -p nexus-cli -- bench` for meaningful numbers"
            );
        }
    }

    let mut reports = Vec::new();
    for layer in ["provider", "kernel", "http"] {
        let (n, c) = (args.requests, args.concurrency);
        let measure = |count: usize| {
            let mock = mock.clone();
            let kernel = kernel.clone();
            let client = client.clone();
            let url = url.clone();
            async move {
                match layer {
                    "provider" => run_layer(count, c, || provider_sample(mock.clone())).await,
                    "kernel" => run_layer(count, c, || kernel_sample(kernel.clone())).await,
                    _ => run_layer(count, c, || http_sample(client.clone(), url.clone())).await,
                }
            }
        };
        if args.warmup > 0 {
            measure(args.warmup).await?;
        }
        let (samples, wall) = measure(n).await?;
        let expected = args.chunks;
        let dropped: usize = samples
            .iter()
            .map(|s| expected.saturating_sub(s.events))
            .sum();
        if let Some(bad) = samples.iter().find(|s| s.events > expected) {
            bail!(
                "{layer}: duplicated events: got {} of {expected}",
                bad.events
            );
        }
        reports.push(report(layer, samples, wall, dropped));
    }
    let _ = stop_tx.send(());
    let _ = server.await;

    let p50 = |l: &str| {
        reports
            .iter()
            .find(|r| r.layer == l)
            .map(|r| r.latency_ms.p50)
            .unwrap_or(0.0)
    };
    let p95 = |l: &str| {
        reports
            .iter()
            .find(|r| r.layer == l)
            .map(|r| r.latency_ms.p95)
            .unwrap_or(0.0)
    };
    let overhead = json!({
        "kernel_minus_provider_p50_ms": p50("kernel") - p50("provider"),
        "http_minus_provider_p50_ms": p50("http") - p50("provider"),
        "http_minus_provider_p95_ms": p95("http") - p95("provider"),
    });

    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "configuration": configuration,
                "layers": reports,
                "overhead_estimate": overhead,
            }))?
        );
        return Ok(());
    }
    println!();
    println!(
        "{:<9} {:>9} {:>11} {:>10} {:>10} {:>10} {:>10} {:>10} {:>12}",
        "layer",
        "req/s",
        "events/s",
        "p50 ms",
        "p95 ms",
        "p99 ms",
        "ttft p50",
        "ttft p95",
        "dropped"
    );
    for r in &reports {
        println!(
            "{:<9} {:>9.0} {:>11.0} {:>10.3} {:>10.3} {:>10.3} {:>10.3} {:>10.3} {:>12}",
            r.layer,
            r.requests_per_sec,
            r.events_per_sec,
            r.latency_ms.p50,
            r.latency_ms.p95,
            r.latency_ms.p99,
            r.ttft_ms.p50,
            r.ttft_ms.p95,
            r.dropped_events
        );
    }
    println!();
    println!("overhead estimate: {}", serde_json::to_string(&overhead)?);
    Ok(())
}
