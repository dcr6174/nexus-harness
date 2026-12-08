# NEXUS normalized contracts (schema `nexus.v0`)

These are the provider-independent types defined in
[`crates/core/src/types.rs`](../crates/core/src/types.rs) and
[`crates/core/src/error.rs`](../crates/core/src/error.rs). They are the
contract between the gateway, the execution kernel and provider adapters.
Every JSON example in this file is parsed by the test
`documented_examples_parse` in `crates/core/tests/contracts.rs`, so the
examples cannot silently drift from the code.

Conventions:

- Field names are `snake_case`. Tagged enums use a `type` field.
- Optional fields are omitted when empty.
- `schema_version` defaults to `"nexus.v0"`. Requests with a different
  `major.minor` (e.g. `nexus.v1`) are rejected with `invalid_request`.
- While the version is `v0`, breaking changes are possible; they will be
  noted in `CHANGELOG.md`.

## Request

| Field | Type | Required | Meaning |
|---|---|---|---|
| `schema_version` | string | no | Contract version, default `nexus.v0`. |
| `id` | string | yes | Request id (the gateway generates one for HTTP calls). |
| `model` | string | yes | Alias, `provider/model`, or bare model id. See routing in the README. |
| `messages` | Message[] | yes | Non-empty conversation. |
| `tools` | ToolSpec[] | no | Tool definitions offered to the model. NEXUS v0.1 never executes tools. |
| `deadline_ms` | integer | no | Wall-time limit for the whole run, all attempts included. Capped by `kernel.max_deadline_ms`. |
| `max_output_tokens` | integer | no | Upper bound on generated tokens. |
| `temperature` | number | no | Passed through to providers. |
| `budget.max_cost_usd` | number | no | Reject before calling the provider if the cost estimate exceeds this. |

`Message` = `{ "role": "system" | "user" | "assistant" | "tool", "content": ContentPart[] }`.

`ContentPart` is one of:

- `{"type": "text", "text": "..."}`
- `{"type": "image", "source": {"type": "url", "url": "..."}}` or
  `{"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "..."}}`
- `{"type": "tool_use", "id": "...", "name": "...", "input": {...}}` (assistant turns)
- `{"type": "tool_result", "tool_use_id": "...", "content": "...", "is_error": false}` (tool turns)

`ToolSpec` = `{ "name", "description"?, "input_schema": <JSON Schema>, "side_effects": bool }`.
`side_effects: true` marks tools that must never be retried and will require
explicit approval once tool execution exists.

```json
{
  "schema_version": "nexus.v0",
  "id": "req-123",
  "model": "smart",
  "messages": [
    {"role": "system", "content": [{"type": "text", "text": "Answer briefly."}]},
    {"role": "user", "content": [{"type": "text", "text": "What is backpressure?"}]}
  ],
  "deadline_ms": 30000,
  "max_output_tokens": 256,
  "budget": {"max_cost_usd": 0.01}
}
```

## Events

A run produces a stream of events in this order:

```
started -> (text_delta | tool_call)* -> usage? -> completed
                                               \-> failed   (at any point after started)
```

Exactly one terminal event (`completed` or `failed`) ends every run.

```json
{"type": "started", "id": "req-123", "model": "smart", "provider": "anthropic"}
```

```json
{"type": "text_delta", "text": "Backpressure is "}
```

```json
{"type": "tool_call", "id": "toolu_01", "name": "lookup", "arguments": {"q": "backpressure"}}
```

`usage.raw` preserves the provider's original usage object; `cost_usd` is an
estimate computed from the configured price table and is present only for
priced routes.

```json
{"type": "usage", "input_tokens": 21, "output_tokens": 48, "cost_usd": 0.000783, "raw": {"input_tokens": 21, "output_tokens": 48}}
```

`finish_reason` is normalized (`stop`, `length`, `tool_calls`,
`content_filter`, `other`); `raw_finish_reason` is the provider's original
string. `attempts` is the number of provider attempts the kernel made.

```json
{"type": "completed", "finish_reason": "stop", "raw_finish_reason": "end_turn", "attempts": 1}
```

```json
{"type": "failed", "error": {"kind": "rate_limited", "message": "rate limited: slow down", "retry_after_ms": 2000}, "attempts": 3}
```

## Error kinds

| `kind` | Retried by kernel? | HTTP status (gateway) | Meaning |
|---|---|---|---|
| `timeout` | no | 504 | The request deadline elapsed. |
| `quota` | no | 429 | Account quota/credit exhausted. |
| `rate_limited` | yes (honors `Retry-After`) | 429 | Provider throttled the request. |
| `provider` | only if transient (5xx, overload, connection errors) | 502 | Upstream failure. |
| `invalid_request` | no | 400 | Malformed or unsupported request. |
| `model_not_found` | no | 404 | No route for the model. |
| `budget_exceeded` | no | 402 | Cost estimate is over the request budget. |
| `cancelled` | no | 499 (logged only) | Caller cancelled or disconnected. |

Retries happen only before any `text_delta` / `tool_call` has been forwarded,
and only if the backoff still fits inside the deadline. A stream that has
started emitting content is never restarted.

## Capabilities

```json
{"streaming": true, "tools": true, "modalities": ["text", "image"], "max_context_tokens": 200000, "models": ["claude-sonnet-5-5"]}
```

## Lifecycle states

`accepted -> queued -> running -> (waiting_for_tool -> running)* -> completed | failed | cancelled`.
Implemented in `crates/core/src/lifecycle.rs`; `waiting_for_tool` is reserved
for the tool executor, which is not part of v0.1. Terminal states are kept in
memory only in v0.1 (persistence is on the roadmap).
