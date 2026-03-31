# ── Build Stage ────────────────────────────────────────────
FROM rust:1.77-slim-bookworm AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock* ./
# Pre-build dependencies (cache layer)
RUN mkdir src && echo "fn main() {}" > src/main.rs && cargo build --release && rm -rf src

COPY src/ src/
RUN touch src/main.rs && cargo build --release

# ── Runtime Stage ─────────────────────────────────────────
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/rise-indexer /usr/local/bin/

RUN useradd -m appuser
USER appuser
WORKDIR /data

ENV DB_PATH=/data/rise_index.db
ENV RPC_PORT=8545
ENV METRICS_PORT=9090
ENV RUST_LOG=rise_indexer=info,tower_http=info

EXPOSE 8545 9090

ENTRYPOINT ["rise-indexer"]
