# Contributing to NEXUS

Thanks for your interest. NEXUS is an alpha, design-stage project, and small,
well-tested changes are the easiest to review and merge.

## Workflow

1. Open an issue describing the problem or proposal and its acceptance
   criteria, or comment on an existing one.
2. Create a feature branch from `main`; `main` is protected.
3. Keep pull requests focused. Update docs, `CHANGELOG.md` (under
   *Unreleased*) and, for architectural decisions, add an ADR under
   `docs/adr/`.
4. CI must pass: formatting, clippy, tests and a release build.

## Local checks

These are the same commands CI runs:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The toolchain is pinned in `rust-toolchain.toml`; rustup installs it
automatically. A devcontainer is provided in `.devcontainer/`.

## Quality bar

- Tests must be reproducible: no network, no real API keys, no reliance on
  timing beyond generous bounds. Use the mock provider or the in-process
  HTTP stubs in `crates/providers/tests/common`.
- Live provider tests go in `crates/providers/tests/live.rs`, marked
  `#[ignore]` and gated on environment variables.
- Libraries return typed errors (`thiserror`); `anyhow` is for binaries only.
- No `unwrap()`/`expect()` outside tests when the error can actually happen.
- No unbounded buffering on the request path. Use bounded channels and
  limits.
- Never log prompts, request bodies, headers or credentials. Wrap secrets in
  `nexus_core::redact::Secret`.
- Do not claim performance you have not measured. Benchmark numbers belong
  in `docs/benchmarks.md`, together with the configuration and machine.
- Tools with external side effects must never be retried automatically, and
  will require explicit approval once tool execution exists.

## Commit messages

Use the imperative mood ("Add X", "Fix Y") with a short summary line and an
explanatory body when useful.

## License

By contributing, you agree that your contributions are licensed under the
Apache License 2.0.
