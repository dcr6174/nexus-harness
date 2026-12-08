# ADR 0001: Rust workspace with four initial crates

- Status: accepted
- Date: 2026-12-08

## Context

The blueprint calls for a small, measurable gateway first, written in Rust
with Tokio, Axum, Reqwest, Serde, Clap and tracing. It names eight eventual
crates (core, providers, gateway, cli, router, tools, storage, evals) but asks
for only the first four at the start. The solo-developer constraint favors
fewer moving parts. CI must enforce formatting, lints and tests from the
first commit.

## Decision

- One Cargo workspace (`resolver = "2"`, edition 2024) with four crates:
  - `nexus-core`: contracts, errors, the `Provider` trait, config, router,
    cost, lifecycle and the execution kernel. No HTTP dependencies, so it can
    be reused by any front end.
  - `nexus-providers`: adapter implementations (mock, Anthropic,
    OpenAI-compatible). Only this crate talks to upstream HTTP APIs.
  - `nexus-gateway`: the Axum HTTP surface, as a library plus a thin
    `nexus-gateway` binary, so tests, the CLI and benchmarks can embed it.
  - `nexus-cli`: the `nexus` binary (`serve`, `chat`, `models`, `health`,
    `bench`).
- Routing lives in `nexus-core` until it needs learned or capability-scored
  routing. At that point it moves into `crates/router`.
- Toolchain pinned with `rust-toolchain.toml` (1.97.0, rustfmt and clippy)
  and `Cargo.lock` committed. CI builds with `--locked`.
- Libraries use `thiserror` typed errors. Only binaries use `anyhow`.
- Shared dependency versions are declared once in `[workspace.dependencies]`.

## Consequences

- Crate boundaries already separate the control plane (config, router) from
  the hot path (kernel, adapters, gateway), without the cost of many crates.
- Splitting `router`, `tools`, `storage` and `evals` out later changes import
  paths but not the contracts, because the contracts live in `nexus-core`.
- Running the gateway in-process (tests, `nexus bench`, `nexus chat`) keeps
  end-to-end tests fast and hermetic.
