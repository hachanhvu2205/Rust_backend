#!/usr/bin/env bash
# Smoke-test the running rise-indexer server.
# Usage: bash tests/verify.sh [HOST] [PORT]
set -euo pipefail

HOST="${1:-localhost}"
PORT="${2:-8545}"
BASE="http://$HOST:$PORT"

pass() { echo "[PASS] $1"; }
fail() { echo "[FAIL] $1"; exit 1; }

rpc() {
    curl -sf -X POST "$BASE" \
        -H "Content-Type: application/json" \
        -d "$1"
}

echo "=== rise-indexer smoke tests against $BASE ==="

# 1. Health
status=$(curl -sf -o /dev/null -w "%{http_code}" "$BASE/health")
[ "$status" = "200" ] && pass "GET /health → 200" || fail "GET /health → $status"

# 2. Stats endpoint exists and returns JSON
curl -sf "$BASE/stats" | grep -q "indexed_transactions" \
    && pass "GET /stats → valid JSON" \
    || fail "GET /stats → unexpected response"

# 3. eth_blockNumber (transparent proxy)
result=$(rpc '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}')
echo "$result" | grep -q '"result"' \
    && pass "eth_blockNumber → has result field" \
    || fail "eth_blockNumber → $result"

# 4. Unknown method returns JSON-RPC error or proxied result
result=$(rpc '{"jsonrpc":"2.0","method":"eth_chainId","params":[],"id":2}')
echo "$result" | grep -qE '"result"|"error"' \
    && pass "eth_chainId → valid JSON-RPC response" \
    || fail "eth_chainId → $result"

# 5. Missing hash parameter returns -32602
result=$(rpc '{"jsonrpc":"2.0","method":"eth_getTransactionByHash","params":[],"id":3}')
echo "$result" | grep -q '"-32602"\|-32602' \
    && pass "eth_getTransactionByHash (no params) → -32602" \
    || fail "eth_getTransactionByHash (no params) → $result"

echo ""
echo "All checks passed."
