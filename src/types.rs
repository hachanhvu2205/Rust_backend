use serde::{Deserialize, Serialize};

// ─── JSON-RPC Protocol ───────────────────────────────────

#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default)]
    pub params: serde_json::Value,
    pub id: serde_json::Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
    pub id: serde_json::Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
}

impl JsonRpcResponse {
    pub fn success(id: serde_json::Value, result: serde_json::Value) -> Self {
        Self {
            jsonrpc: "2.0".into(),
            result: Some(result),
            error: None,
            id,
        }
    }

    pub fn error(id: serde_json::Value, code: i64, message: impl Into<String>) -> Self {
        Self {
            jsonrpc: "2.0".into(),
            result: None,
            error: Some(JsonRpcError { code, message: message.into() }),
            id,
        }
    }

    /// Method not found (-32601).
    #[allow(dead_code)]
    pub fn method_not_found(id: serde_json::Value) -> Self {
        Self::error(id, -32601, "Method not found")
    }

    /// Invalid params (-32602).
    #[allow(dead_code)]
    pub fn invalid_params(id: serde_json::Value, msg: impl Into<String>) -> Self {
        Self::error(id, -32602, msg)
    }
}

// ─── Indexer Internal Types ──────────────────────────────

/// Lightweight record stored alongside the JSON blob for queries.
#[derive(Debug, Clone)]
pub struct IndexedTx {
    pub hash: String,
    pub block_number: Option<u64>,
    pub data: String, // raw JSON-RPC response
}

#[derive(Debug, Clone)]
pub struct IndexedReceipt {
    pub tx_hash: String,
    pub block_number: Option<u64>,
    pub data: String,
}

// ─── Stats ───────────────────────────────────────────────

#[derive(Debug, Serialize)]
pub struct IndexerStats {
    pub indexed_transactions: u64,
    pub indexed_receipts: u64,
    pub latest_indexed_block: Option<u64>,
    pub earliest_indexed_block: Option<u64>,
    pub db_size_bytes: u64,
}
