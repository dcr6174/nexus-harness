# NEXUS: Universal AI Harness

[![CI](https://github.com/dcr6174/nexus-harness/actions/workflows/ci.yml/badge.svg)](https://github.com/dcr6174/nexus-harness/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

NEXUS is an open-source, model-independent execution layer for AI workloads.
The goal is to make AI calls reliable, measurable, secure and economical.
It is a small Rust gateway first; it grows only where benchmarks justify the
added complexity. The full plan is in the
[technical blueprint](docs/blueprint-v0.1.pdf).

> **Status: alpha, design stage.** This repository contains the first sprint
> of the blueprint: core contracts, a deterministic mock provider, two hosted
> provider adapters, an HTTP gateway and a CLI. It has **not** been used in
> production, and the live provider adapters have only been tested against
> local stubs replaying the documented wire format (see
> [Testing](#testing)). The only performance numbers are the
> [mock-provider overhead measurements](docs/benchmarks.md) taken on one
> development machine.

## What works today

- **Normalized contracts** (`nexus.v0`): requests, streaming events
  (`started`, `text_delta`, `tool_call`, `usage`, `completed`, `failed`),
  capabilities and typed errors. See [docs/schemas.md](docs/schemas.md).
- **Execution kernel**: per-request deadlines, cancellation, bounded retries
  with jittered exponential backoff that honor `Retry-After`, no retry once
  output has started, bounded channels for backpressure, usage and cost
  accounting.
- **Deterministic router**: aliases, `provider/model` pairs, served model
  lists and prefix rules from `nexus.toml`. Requests whose cost estimate
  exceeds their budget are rejected before any provider call.
- **Provider adapters**: a mock (no network), the Anthropic Messages API, and
  any OpenAI-compatible chat-completions server (OpenAI, Ollama, vLLM, ...).
- **HTTP gateway** (Axum): `GET /healthz`, `GET /v1/models`,
  `GET /v1/usage`, and a documented subset of `POST /v1/chat/completions`,
  streaming over SSE or returning a single JSON response.
- **CLI** (`nexus`): `serve`, `chat`, `models`, `health`, `bench`.

## Quickstart

You need the Rust toolchain. `rust-toolchain.toml` pins 1.97.0, and rustup
installs it automatically. Every command below was run from a clean checkout.

```sh
git clone https://github.com/dcr6174/nexus-harness
cd nexus-harness
cargo build --workspace

# One prompt, in-process, against the deterministic mock provider:
cargo run -p nexus-cli -- chat --model mock "hello nexus"
# You said: hello nexus
# [provider=mock finish=stop attempts=1 input_tokens=2 output_tokens=4]

# Run the gateway (mock-only defaults; no keys needed):
cargo run -p nexus-cli -- serve            # listens on 127.0.0.1:8080

# In another terminal:
curl -s http://127.0.0.1:8080/healthz
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"model":"mock","messages":[{"role":"user","content":"hello"}],"stream":true}'
cargo run -p nexus-cli -- chat --url http://127.0.0.1:8080 --model mock "hello over http"

# Tests (no network or API keys needed):
cargo test --workspace
```

The binary is also available as `target/debug/nexus`. `nexus-gateway` is a
thin binary that does the same thing as `nexus serve`.

### Try the failure modes

The mock provider has built-in models that exercise each failure path:

| Model | Behavior |
|---|---|
| `mock` | Echoes the last user message word by word. |
| `mock-slow` | Same, with 100 ms between chunks (try Ctrl-C or closing `curl`). |
| `mock-flaky` | Every other call fails with a transient 503, so the kernel retries (`attempts=2`). |
| `mock-fail-start` | Permanent provider error before any output (HTTP 502). |
| `mock-fail-mid` | Two chunks, then a transient error. Never retried, because output was already sent. |
| `mock-hang` | One chunk, then a stall. Try it with `--deadline-ms 500` (HTTP 504). |
| `mock-rate-limited` | Rate-limit error with `Retry-After: 1`. |

```sh
cargo run -p nexus-cli -- chat --model mock-flaky --json "retry me"
cargo run -p nexus-cli -- chat --model mock-hang --deadline-ms 300 "x"   # exits 1, kind=timeout
```

### Hosted providers

Copy `nexus.example.toml` to `nexus.toml`, list the models your account can
use, and export the keys named by `api_key_env`:

```sh
cp nexus.example.toml nexus.toml
export ANTHROPIC_API_KEY=...        # never put keys in nexus.toml (it is rejected)
cargo run -p nexus-cli -- chat --model smart "hello"
```

For a local Ollama server, set `base_url = "http://localhost:11434/v1"` on an
`openai_compatible` provider and omit `api_key_env`.

### Docker

```sh
docker build -t nexus-harness .
docker run --rm -p 8080:8080 nexus-harness       # serves on 0.0.0.0:8080 inside the container
docker run --rm -p 8080:8080 -v $PWD/nexus.toml:/etc/nexus/nexus.toml:ro \
  -e NEXUS_CONFIG=/etc/nexus/nexus.toml -e ANTHROPIC_API_KEY nexus-harness
```

The image is multi-stage, runs as a non-root user (uid 10001) and defines a
`HEALTHCHECK` that runs `nexus health`.

## Architecture

```mermaid
flowchart LR
    C[Client / nexus CLI] -->|OpenAI-compatible HTTP, SSE| G[Gateway<br/>Axum]
    G --> A[Auth and limits<br/>NEXUS_API_KEYS, body/input caps]
    A --> K[Execution kernel<br/>deadline, retries, cancellation,<br/>bounded channel]
    K --> R[Router<br/>aliases, prefixes, budget check]
    R --> P{Provider adapters}
    P --> M[Mock]
    P --> AN[Anthropic Messages]
    P --> OA[OpenAI-compatible<br/>OpenAI, Ollama, vLLM]
    K -.usage.-> U[(In-memory usage ledger)]
    CFG[nexus.toml<br/>control plane] -.loaded once.-> R
    CFG -.-> K
```

- `crates/core`: contracts, errors, the `Provider` trait, router, config,
  cost, lifecycle and kernel. No HTTP.
- `crates/providers`: mock, Anthropic and OpenAI-compatible adapters, plus a
  bounded SSE parser.
- `crates/gateway`: Axum app, the OpenAI compatibility layer and auth (lib
  plus the `nexus-gateway` binary).
- `crates/cli`: the `nexus` binary.

Configuration is the control plane. It is read once at startup and is
immutable on the request path. Each request runs as one spawned task that
forwards events through a bounded channel (`kernel.channel_capacity`). When
the client reads slowly, backpressure reaches the provider stream. When the
client disconnects, the run is dropped, which cancels the task and closes the
upstream connection.

## OpenAI compatibility subset

`POST /v1/chat/completions` accepts **only** the fields below. Any other
field returns HTTP 400 naming the field, so a client never silently loses a
parameter.

| Field | Support |
|---|---|
| `model` | Required. An alias, a `provider/model` pair or a model id. |
| `messages[].role` | `system`, `developer` (treated as system), `user`, `assistant`. `tool` is rejected. |
| `messages[].content` | A string, or an array of `{"type":"text","text":...}` parts. Image parts are rejected. |
| `messages[].name` | Accepted and ignored. |
| `stream` | `true` streams SSE `chat.completion.chunk` objects ending with `data: [DONE]`. |
| `stream_options.include_usage` | Adds a final usage chunk (`choices: []`). |
| `max_tokens`, `max_completion_tokens` | Either one, not both. |
| `temperature` | Passed through. |
| `n` | Only `1`. |
| `user` | Accepted and ignored. |
| `nexus_deadline_ms` | Extension: wall-time limit for the whole run. |
| `nexus_max_cost_usd` | Extension: reject if the cost estimate exceeds this. |

Not supported yet: `tools`, `tool_choice`, tool/function messages, images,
`response_format`, `logprobs`, `stop`, `seed`, penalties and `top_p`. The
core contracts and both hosted adapters already carry tool definitions,
tool calls and images; only the HTTP compatibility layer does not expose
them yet.

Responses include an extra `nexus` object (non-streaming) with the provider,
attempt count, original finish reason and estimated cost. Each response also
has an `x-request-id` header.

## Failure behavior

| Situation | Behavior |
|---|---|
| Transient error before any output (5xx, 529, connection failure, rate limit) | Retried up to `kernel.retry.max_attempts` times, with jittered exponential backoff. |
| `Retry-After` / `retry-after-ms` from the provider | The kernel waits at least that long. If the wait does not fit inside the deadline, it fails immediately and returns `retry_after_ms`. |
| Error after output has started | Never retried or restarted. Streaming clients get an in-band `{"error":...}` frame and no `[DONE]`. |
| 4xx (except 429), quota exhaustion, authentication failure | Not retried. |
| Deadline elapses | `timeout` (HTTP 504 if no output was sent yet). The upstream call is aborted. |
| Client disconnects | The run is cancelled and the upstream stream is dropped. |
| Failure before any output | A proper HTTP status (402, 404, 429, 502, 504) with an OpenAI-style error body. |

Every run records its attempt count (`attempts`) in the terminal event and
in the usage ledger. The status mapping is listed in
[docs/schemas.md](docs/schemas.md#error-kinds).

## Configuration reference

The configuration is `nexus.toml`. It is found via `--config`,
`NEXUS_CONFIG` or `./nexus.toml`; without one, built-in mock-only defaults
are used. Unknown keys are rejected, which also stops anyone from pasting an
API key into the file. See [`nexus.example.toml`](nexus.example.toml) for a
commented example.

| Key | Default | Meaning |
|---|---|---|
| `server.bind` | `127.0.0.1:8080` | Listen address. |
| `server.max_body_bytes` | `1048576` | Request body limit (HTTP 413). |
| `server.max_messages` | `256` | Message count limit (HTTP 400). |
| `server.max_input_chars` | `400000` | Total text limit (HTTP 413). |
| `kernel.channel_capacity` | `64` | Bounded per-run event channel. |
| `kernel.default_deadline_ms` | `120000` | Deadline used when the request sets none. |
| `kernel.max_deadline_ms` | `600000` | Upper limit for client deadlines. |
| `kernel.default_max_output_tokens` | `1024` | Output size assumed by budget estimates. |
| `kernel.retry.max_attempts` | `3` | Total attempts, including the first. |
| `kernel.retry.base_delay_ms` / `max_delay_ms` | `200` / `5000` | Backoff window. |
| `[[providers]]` | one `mock` | `name`, `kind` (`mock`, `anthropic`, `openai_compatible`), `models`, `base_url`, `api_key_env`, `max_tokens_field`, `default_max_tokens`, `chunk_delay_ms`. |
| `[routes]` | none | `alias = "provider/model"`. |
| `[[rules]]` | none | `prefix` -> `provider`, evaluated in order. |
| `[prices."provider/model"]` | none | `input_per_million`, `output_per_million` in USD. |

The cost estimate is
`input_tokens / 1e6 * input_per_million + output_tokens / 1e6 * output_per_million`.
The prices in the example file are **placeholders**: check current provider
pricing before relying on them. Before a call, input tokens are estimated at
about four characters per token, which is only used for budget checks. After
the call, the kernel records the provider's reported usage.

Environment variables:

| Variable | Meaning |
|---|---|
| `NEXUS_CONFIG` | Config file path. |
| `NEXUS_API_KEYS` | Comma-separated gateway keys. When set, `/v1/*` requires `Authorization: Bearer <key>`. `/healthz` stays open. |
| `NEXUS_API_KEY` | Key the CLI sends with `--url`. |
| `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, ... | Provider keys, named per provider via `api_key_env`. |
| `RUST_LOG` | Log filter (default `info`). Logs never contain prompts, headers or keys. |

## Testing

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The tests need no network access and no keys. They cover:

- Contract round-trips, including every JSON example in `docs/schemas.md`.
- Kernel retry, deadline, cancellation and backpressure semantics.
- The mock adapter's failure modes.
- End-to-end gateway tests over real HTTP on an ephemeral port.
- CLI tests that run the real binary.
- Both hosted adapters against in-process HTTP stubs that replay SSE
  fixtures, including error mapping.
- Log-capture tests proving that gateway and provider keys never appear in
  logs.

Optional live smoke tests cost real money and are `#[ignore]`d:

```sh
ANTHROPIC_API_KEY=... NEXUS_LIVE_ANTHROPIC_MODEL=<model-id> \
  cargo test -p nexus-providers --test live -- --ignored anthropic
```

## Benchmarks

`nexus bench` measures the harness's own overhead against a zero-delay mock
provider. It prints the exact configuration it used. See
[docs/benchmarks.md](docs/benchmarks.md) for the methodology and the numbers
measured so far, all on one 4-vCPU development VM. These are not model or
production performance claims.

```sh
cargo run --release -p nexus-cli -- bench --requests 2000 --concurrency 16 --chunks 32
```

## Roadmap

The order follows the [blueprint](docs/blueprint-v0.1.pdf), section 9.

- **Next: tag `v0.1.0-alpha`** once CI is green on GitHub and another
  developer has reproduced the mock demo from this README.
- Tools in the HTTP compatibility layer (`tools`, tool messages, images).
  Tool execution with a registry, approvals bound to exact arguments, and
  never retrying side-effecting tools.
- SQLite persistence for run records and terminal states. The usage ledger
  is in memory today.
- `POST /v1/runs` and `GET /v1/runs/{id}`.
- Capability-aware routing (modalities, tools, context size) and budget
  reservation per run.
- Exact-match request caching for explicitly eligible requests.
- Telemetry (OpenTelemetry), circuit breakers, per-key quotas.
- Benchmarks against real providers, with a separate load generator process.

## Contributing and security

- [CONTRIBUTING.md](CONTRIBUTING.md): development workflow and the quality bar.
- [SECURITY.md](SECURITY.md): how to report vulnerabilities.
- [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)
- [CHANGELOG.md](CHANGELOG.md)
- Architecture decisions: [docs/adr/](docs/adr/)

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
