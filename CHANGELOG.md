# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
aims to follow [Semantic Versioning](https://semver.org/) once it is
released. While the version is `0.x` and the schema is `nexus.v0`, breaking
changes may happen in any release.

## [Unreleased]

First sprint from the blueprint (issues 1 to 6). Not tagged yet; the next
step is `v0.1.0-alpha`.

### Added

- Rust workspace (`core`, `providers`, `gateway`, `cli`), pinned toolchain,
  and CI with fmt, clippy, tests, a release build and a non-blocking
  dependency audit.
- Normalized contracts (`nexus.v0`): request, content parts, tools, budget,
  events, capabilities, typed errors and lifecycle states. Includes
  round-trip tests and `docs/schemas.md`.
- Execution kernel: deadlines, cancellation, bounded jittered retries that
  honor `Retry-After`, no restart after output, bounded channels, usage
  ledger, cost estimates.
- `nexus.toml` configuration and a deterministic router (aliases,
  `provider/model`, served models, prefix rules) with pre-call budget
  enforcement.
- Mock provider with deterministic output and injectable failures.
- Anthropic Messages and OpenAI-compatible streaming adapters, tested
  against SSE fixtures.
- Axum gateway: `/healthz`, `/v1/models`, `/v1/usage`, and an
  OpenAI-compatible subset of `/v1/chat/completions` (SSE and JSON).
  Optional API-key auth and size limits.
- `nexus` CLI: `serve`, `chat`, `models`, `health`, `bench`.
- Multi-stage, non-root Dockerfile with a health check. Devcontainer.
- Benchmark methodology and first measurements on a development VM.
