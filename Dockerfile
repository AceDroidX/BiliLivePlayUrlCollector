# syntax=docker/dockerfile:1

FROM rust:1-trixie AS builder

WORKDIR /src

# Pre-build dependencies for better Docker layer caching
COPY Cargo.toml Cargo.lock ./
COPY crates/bilibili-live-ws/Cargo.toml crates/bilibili-live-ws/Cargo.toml
COPY crates/collector/Cargo.toml crates/collector/Cargo.toml

RUN mkdir -p crates/bilibili-live-ws/src crates/collector/src \
    && echo "pub fn _dummy() {}" > crates/bilibili-live-ws/src/lib.rs \
    && echo "pub fn _dummy() {}" > crates/collector/src/lib.rs \
    && echo "fn main() {}" > crates/collector/src/main.rs \
    && cargo build --release --bin collector \
    && rm -rf crates/bilibili-live-ws/src crates/collector/src

# Copy full workspace source (including migrations and embedded web assets)
COPY crates ./crates

RUN touch crates/bilibili-live-ws/src/lib.rs crates/collector/src/lib.rs crates/collector/src/main.rs \
    && cargo build --release --bin collector \
    && strip /src/target/release/collector

FROM debian:trixie-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /app/data

WORKDIR /app

COPY --from=builder /src/target/release/collector /usr/local/bin/collector

ENV CONFIG_PATH=/app/config.toml \
    DATABASE_URL=sqlite:///app/data/collector.db \
    HTTP_BIND=0.0.0.0:8080 \
    RUST_LOG=info,collector=info,bilibili_live_ws=info

EXPOSE 8080
VOLUME ["/app/data"]

ENTRYPOINT ["/usr/local/bin/collector"]
