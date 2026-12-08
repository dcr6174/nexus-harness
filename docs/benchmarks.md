# Benchmarks: gateway overhead against the mock provider

**Scope:** these numbers measure the harness's *own* overhead (adapter
interface, kernel, HTTP/SSE gateway) with a zero-delay mock provider. They
say nothing about model latency, real provider throughput or production
capacity. They were measured on one development VM and are not a
performance claim. The blueprint's provisional target is under 10 ms p95
internal gateway overhead at modest load. That target is still open until
it is measured on a documented, dedicated machine with a separate load
generator.

## Method

`nexus bench` (source: [`crates/cli/src/bench.rs`](../crates/cli/src/bench.rs))
runs the same workload through three layers:

| Layer | What is timed |
|---|---|
| `provider` | `MockProvider::stream()` consumed directly. Baseline: no kernel, no HTTP. |
| `kernel` | `Kernel::submit()` in-process: routing, spawned run task, bounded channel, usage accounting. |
| `http` | The full gateway on `127.0.0.1` (ephemeral port): JSON parsing, compatibility layer, kernel, SSE encoding, and a reqwest client reading the stream. |

For every request:

- **latency** runs from just before the call to the end of the response
  (`completed` event, or `[DONE]` for HTTP);
- **ttft** (time to first token) runs to the first text chunk;
- **events/s** is the number of text chunks received across all requests,
  divided by wall time;
- **dropped** counts text chunks expected but not received. Duplicates
  abort the run.

The load generator is a single Tokio task driving `buffer_unordered(concurrency)`
in the same process as the server. At high concurrency the client becomes a
bottleneck and inflates the latencies, so treat the results as an upper bound
on overhead.

Reproduce:

```sh
cargo build --release -p nexus-cli
./target/release/nexus bench --requests 2000 --concurrency 16 --chunks 32 --warmup 200
./target/release/nexus bench --json ...   # machine-readable output
```

The command prints its full configuration before the results. For the runs
below it was:

```json
{
  "arch": "x86_64",
  "available_parallelism": 4,
  "build_profile": "release",
  "chunks_per_response": 32,
  "concurrency": 16,
  "kernel_channel_capacity": 64,
  "mock_chunk_delay_ms": 0,
  "nexus_version": "0.1.0",
  "os": "linux",
  "requests_per_layer": 2000,
  "tokio_runtime": "multi-thread, default worker count",
  "transport": "HTTP/1.1 loopback, SSE, client and server in one process",
  "warmup_per_layer": 200
}
```

(`concurrency` was changed for the c=1 and c=64 runs.)

## Measured results (development VM, 2026-12-08)

Machine: cloud VM, 4 vCPUs (`nproc` = 4, reported as "Intel Xeon Processor
@ 2.10GHz"), 15 GiB RAM, Linux 6.18. It was shared and not isolated, so
expect noise. Toolchain: Rust 1.97.0, release profile (thin LTO,
`codegen-units = 1`). 2000 measured requests per layer after 200 warm-up
requests; 32 text chunks per response.

### Concurrency 16, three consecutive runs

| Run | Layer | req/s | events/s | p50 ms | p95 ms | p99 ms | ttft p50 ms | ttft p95 ms | dropped |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | provider | 163,873 | 5,243,950 | 0.004 | 0.005 | 0.008 | 0.002 | 0.003 | 0 |
| 1 | kernel | 17,972 | 575,104 | 0.729 | 1.800 | 3.168 | 0.538 | 1.531 | 0 |
| 1 | http | 6,253 | 200,081 | 2.475 | 3.409 | 4.358 | 0.493 | 1.005 | 0 |
| 2 | provider | 251,948 | 8,062,331 | 0.004 | 0.004 | 0.008 | 0.002 | 0.002 | 0 |
| 2 | kernel | 16,081 | 514,588 | 0.786 | 2.132 | 3.037 | 0.584 | 1.816 | 0 |
| 2 | http | 5,738 | 183,608 | 2.645 | 3.805 | 4.741 | 0.518 | 1.030 | 0 |
| 3 | provider | 244,685 | 7,829,908 | 0.004 | 0.006 | 0.008 | 0.002 | 0.003 | 0 |
| 3 | kernel | 13,678 | 437,698 | 0.904 | 2.566 | 3.826 | 0.676 | 2.167 | 0 |
| 3 | http | 5,770 | 184,637 | 2.499 | 3.722 | 5.141 | 0.514 | 1.062 | 0 |

### Concurrency 1 (unloaded) and 64

| Concurrency | Layer | req/s | events/s | p50 ms | p95 ms | p99 ms | ttft p50 ms | ttft p95 ms | dropped |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | provider | 250,973 | 8,031,150 | 0.004 | 0.005 | 0.007 | 0.002 | 0.003 | 0 |
| 1 | kernel | 8,311 | 265,937 | 0.110 | 0.149 | 0.269 | 0.050 | 0.068 | 0 |
| 1 | http | 569 | 18,214 | 1.597 | 2.261 | 3.640 | 0.355 | 0.556 | 0 |
| 64 | provider | 254,360 | 8,139,509 | 0.004 | 0.004 | 0.007 | 0.002 | 0.002 | 0 |
| 64 | kernel | 16,145 | 516,650 | 3.091 | 8.651 | 12.310 | 2.879 | 8.363 | 0 |
| 64 | http | 8,336 | 266,760 | 7.211 | 10.302 | 12.628 | 0.952 | 3.158 | 0 |

### Reading the numbers

- With one request at a time, a 32-chunk streamed response through the full
  HTTP path took 1.6 ms at p50 and 2.3 ms at p95 end to end. The first chunk
  arrived after 0.36 ms (p50).
- At concurrency 16, p95 end-to-end latency over HTTP was 3.4 to 3.8 ms
  across the three runs. Subtracting the provider baseline (a few
  microseconds) gives about the same figure as gateway overhead.
- At concurrency 64 on 4 vCPUs, p95 rose to about 10 ms. This is mostly
  queueing on a saturated machine where client and server share four cores.
- No events were dropped in any run.
- The kernel layer's own cost per run (task spawn plus one channel send per
  event) is visible at concurrency 1 (0.11 ms p50 for 32 events). This is a
  candidate for profiling before any optimization, as the blueprint requires.

### Finding: TCP_NODELAY

The first benchmark run, before the gateway set `TCP_NODELAY` on accepted
connections, measured **44 ms p50** for the HTTP layer at concurrency 16,
despite a sub-millisecond TTFT. The cause was Nagle's algorithm combined with
delayed ACKs holding back the final small SSE frames. The gateway now sets
`TCP_NODELAY`. This finding is why each layer is measured separately.

## Not measured yet

- Real providers (model throughput is reported separately from gateway
  overhead, as the blueprint requires).
- Memory usage, long-duration soak and queue growth under overload.
- A separate load-generator process or machine, HTTP/2, TLS termination.
- Cached replay (no cache exists yet).
