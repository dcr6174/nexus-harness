# syntax=docker/dockerfile:1
# Multi-stage build: compile with the pinned toolchain, ship a small non-root image.

FROM rust:1.97.0-slim-bookworm AS build
WORKDIR /src
# Use the image toolchain as-is (skip rustup component sync for rustfmt/clippy).
ENV RUSTUP_TOOLCHAIN=1.97.0
COPY . .
RUN cargo build --release --locked -p nexus-cli -p nexus-gateway

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin nexus
COPY --from=build /src/target/release/nexus /usr/local/bin/nexus
COPY --from=build /src/target/release/nexus-gateway /usr/local/bin/nexus-gateway
USER 10001
EXPOSE 8080
ENV RUST_LOG=info
# Mount a config at /etc/nexus/nexus.toml and set NEXUS_CONFIG to use it;
# without one the built-in mock-only configuration is used.
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD ["nexus", "health", "--url", "http://127.0.0.1:8080"]
ENTRYPOINT ["nexus"]
CMD ["serve", "--bind", "0.0.0.0:8080"]
