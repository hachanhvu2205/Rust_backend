# RISE Testnet Indexer & JSON-RPC Proxy

A Rust transaction indexer and Ethereum JSON-RPC caching proxy for the [RISE Testnet](https://testnet.riselabs.xyz). Designed to minimize upstream node hits by serving historical and static requests from a local indexed database.

## Architecture

```
                          ┌──────────────────────────────┐
     Client Request ─────►│     RPC Server (:8545)       │
                          │  ┌────────────────────────┐  │
                          │  │ eth_getTransactionByHash│  │
                          │  │ eth_getTransactionReceipt│ │
                          │  │      ↓                   │ │
                          │  │  SQLite Pool ──hit──► respond
                          │  │      │miss               │ │
                          │  │      ↓                   │ │
                          │  │  UpstreamClient ──────► respond + index
                          │  └────────────────────────┘  │
                          │  ┌────────────────────────┐  │
                          │  │ other methods           │  │
                          │  │      ↓                   │ │
                          │  │  transparent proxy ────► respond
                          │  └────────────────────────┘  │
                          └──────────────┬───────────────┘
                                         │ on-demand indexing
                                         ▼
                                ┌─────────────────┐
                                │  SQLite (WAL)   │◄── r2d2 pool
                                │  + indexer_state │    batch inserts
                                └────────┬────────┘
                                         ▲
                          ┌──────────────┴──────────────┐
                          │         Indexer              │
                          │  ┌────────────┐ ┌─────────┐ │
                          │  │ Real-time  │ │Backfill │ │
                          │  │ shreds     │ │scanner  │ │
                          │  │ WebSocket  │ │(best    │ │
                          │  │ ~10ms      │ │ effort) │ │
                          │  │ latency    │ │         │ │
                          │  └────────────┘ └─────────┘ │
                          └─────────────────────────────┘
                                         │
                          ┌──────────────┴──────────────┐
                          │   Prometheus Metrics (:9090) │
                          │   cache hits/misses, errors, │
                          │   blocks indexed, RPC counts  │
                          └──────────────────────────────┘
```

## Project Structure

```
src/
├── main.rs          # Entry: config → logging → metrics → DB → indexer → RPC + graceful shutdown
├── config.rs        # Strongly-typed CLI/env config via clap (15+ tunable params)
├── error.rs         # Typed error hierarchy (thiserror) with JSON-RPC error codes
├── db.rs            # r2d2 connection pool, batch inserts, state persistence, stats
├── upstream.rs      # HTTP client with exponential-backoff retry, gzip, connection pooling
├── indexer.rs       # Shreds WebSocket indexer + backfiller + on-demand fetch-and-cache helpers
├── rpc.rs           # Axum router, request-id tracing, JSON-RPC dispatch
├── types.rs         # JSON-RPC protocol types + internal indexed record types
└── telemetry.rs     # Prometheus exporter setup
tests/
└── verify.sh        # Smoke-test script against a running server
```

## Design Decisions

| Decision | Rationale |
|---|---|
| **Shreds WebSocket** | Subscribes to `eth_subscribe("shreds")` on `wss://testnet.riselabs.xyz/ws` for ~10ms transaction delivery. Auto-reconnects on disconnect. |
| **SQLite + WAL mode** | Zero-config, single-file DB. WAL allows concurrent reads during writes. Sufficient for indexer throughput. |
| **r2d2 connection pool** | Avoids single-mutex bottleneck. Configurable pool size for read-heavy workloads. |
| **Batch inserts** | All transactions in a shred are written in a single SQLite transaction — 10-50x faster than individual inserts. |
| **JSON blob storage** | Stores raw RPC responses as-is. No lossy schema mapping, zero deserialization cost on cache hits. |
| **On-demand caching** | Cache misses fetch from upstream and index the result, so every query enriches the local index. |
| **Typed errors (thiserror)** | No `anyhow` sprawl — every error variant has a JSON-RPC error code for spec-compliant responses. |
| **Exponential backoff retry** | Upstream transient failures don't crash the indexer. Configurable max retries. |
| **State persistence** | `indexer_state` table tracks `last_indexed_block` — survives restarts, no duplicate work. |
| **Graceful shutdown** | SIGINT/SIGTERM handling. In-flight requests complete before exit. |
| **Prometheus metrics** | Production observability: cache hit ratio, upstream errors, indexing rate. |

## Prerequisites

- **Rust** >= 1.77 (2024 edition)
- No external database — SQLite is bundled at compile time.

## Quick Start

```bash
# Build
cargo build --release

# Run with defaults (port 8545, SQLite at ./rise_index.db)
./target/release/rise-indexer

# Or with full configuration
./target/release/rise-indexer \
  --rpc-port 8545 \
  --db-path ./data/index.db \
  --upstream-url https://testnet.riselabs.xyz \
  --db-pool-size 16 \
  --backfill-depth 1000 \
  --metrics-port 9090
```

All flags can also be set via environment variables:

```bash
RPC_PORT=8545 \
DB_PATH=./data/index.db \
UPSTREAM_RPC_URL=https://testnet.riselabs.xyz \
DB_POOL_SIZE=16 \
BACKFILL_DEPTH=1000 \
RUST_LOG=rise_indexer=info,tower_http=info \
./target/release/rise-indexer
```

## Docker

```bash
# Build and run
docker compose up -d

# Or standalone
docker build -t rise-indexer .
docker run -p 8545:8545 -p 9090:9090 -v indexer-data:/data rise-indexer
```

## Configuration Reference

| Flag | Env Var | Default | Description |
|---|---|---|---|
| `--rpc-port` | `RPC_PORT` | `8545` | JSON-RPC listen port |
| `--db-path` | `DB_PATH` | `rise_index.db` | SQLite file path |
| `--upstream-url` | `UPSTREAM_RPC_URL` | `https://testnet.riselabs.xyz` | Upstream RPC URL |
| `--upstream-timeout-secs` | `UPSTREAM_TIMEOUT_SECS` | `15` | Request timeout |
| `--upstream-max-retries` | `UPSTREAM_MAX_RETRIES` | `3` | Max retry attempts |
| `--backfill-depth` | `BACKFILL_DEPTH` | `500` | Historical blocks to backfill |
| `--backfill-delay-ms` | `BACKFILL_DELAY_MS` | `200` | Rate limit between backfill blocks |
| `--backfill-startup-delay-secs` | `BACKFILL_STARTUP_DELAY_SECS` | `5` | Delay before backfill starts |
| `--db-pool-size` | `DB_POOL_SIZE` | `8` | SQLite connection pool size |
| `--metrics-port` | `METRICS_PORT` | `9090` | Prometheus port (0 = disabled) |
| `--log-format` | `LOG_FORMAT` | `text` | `text` or `json` |

## Endpoints

### JSON-RPC (POST /)

Standard Ethereum JSON-RPC. Cached methods:

| Method | Behavior |
|---|---|
| `eth_getTransactionByHash` | SQLite cache → upstream fallback (indexes on miss) |
| `eth_getTransactionReceipt` | SQLite cache → upstream fallback (indexes on miss) |
| All other methods | Transparent proxy to upstream |

### Health (GET /health)

```json
{ "status": "ok" }
```

### Stats (GET /stats)

```json
{
  "indexed_transactions": 12345,
  "indexed_receipts": 12340,
  "latest_indexed_block": 567890,
  "earliest_indexed_block": 567390,
  "db_size_bytes": 52428800
}
```

### Prometheus Metrics (GET :9090/metrics)

Key metrics:
- `rpc_requests_total{method}` — request count per JSON-RPC method
- `rpc_errors_total{method}` — error count per method
- `db_cache_hits{type}` — cache hit count (transaction/receipt)
- `db_cache_misses{type}` — cache miss count
- `db_writes_total{table}` — write count per table
- `upstream_rpc_calls_total{method}` — upstream calls
- `upstream_rpc_errors_total{method}` — upstream failures
- `indexer_blocks_indexed_total` — total blocks indexed
- `indexer_txs_indexed_total` — total transactions indexed
- `indexer_head_block` (gauge) — latest indexed block number

## Quick Verification

```bash
# Start the server
cargo run --release &

# 1. Health check
curl -s http://localhost:8545/health | jq .

# 2. Block number (proxied to upstream)
curl -s -X POST http://localhost:8545 \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}' | jq .

# 3. Fetch a transaction (1st call: cache miss → upstream, indexes it)
curl -s -X POST http://localhost:8545 \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","method":"eth_getTransactionByHash","params":["<TX_HASH>"],"id":1}' | jq .

# 4. Fetch same transaction again (2nd call: served from cache — check logs)
curl -s -X POST http://localhost:8545 \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","method":"eth_getTransactionByHash","params":["<TX_HASH>"],"id":1}' | jq .

# 5. Check indexer stats
curl -s http://localhost:8545/stats | jq .

# 6. Check Prometheus metrics
curl -s http://localhost:9090/metrics | grep -E "cache_hits|cache_misses|indexed"

# Automated verification script:
bash tests/verify.sh
```

## How It Works

### Indexer

Two concurrent background tasks:

1. **Shreds real-time indexer**: Subscribes to `eth_subscribe("shreds")` over WebSocket at `wss://testnet.riselabs.xyz/ws`. Each shred notification delivers transactions with ~10ms latency. Transactions are batch-written immediately; full receipts are fetched from upstream in a background task (shred receipts are partial). Auto-reconnects with 2s delay on disconnect. Progress persisted to `indexer_state` table — survives restarts.

2. **Backfiller**: After a startup delay, walks backward from `head - backfill_depth` to block 1. Rate-limited via `backfill_delay_ms`. Skips already-indexed ranges. Progress also persisted.

### RPC Server

For `eth_getTransactionByHash` and `eth_getTransactionReceipt`:
1. Check SQLite cache (connection pool, prepared statements)
2. On hit → return immediately (zero upstream calls)
3. On miss → fetch from upstream with retry → store in DB → return

All other methods are transparently proxied to the upstream RISE testnet node.

### Error Handling

Every error variant maps to a specific JSON-RPC error code:
- `-32602` — invalid params
- `-32003` — upstream/HTTP errors
- `-32603` — internal errors

Upstream transient failures use exponential backoff retry (configurable attempts).

## Out of Scope (Per Requirements)

- Reorg handling
- Testing and benchmarking
- Production monitoring dashboards (Grafana, etc.)
