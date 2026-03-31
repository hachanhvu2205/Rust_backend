use crate::db::Database;
use crate::indexer::{fetch_and_cache_receipt, fetch_and_cache_tx};
use crate::types::{JsonRpcRequest, JsonRpcResponse};
use crate::upstream::UpstreamClient;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;
use tracing::{info, warn};

// ─── Shared State ────────────────────────────────────────

#[derive(Clone)]
pub struct AppState {
    pub db: Database,
    pub upstream: UpstreamClient,
}

// ─── Router ──────────────────────────────────────────────

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", post(handle_rpc))
        .route("/health", get(health))
        .route("/stats", get(stats))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

// ─── Handlers ────────────────────────────────────────────

async fn health() -> (StatusCode, Json<serde_json::Value>) {
    (StatusCode::OK, Json(serde_json::json!({ "status": "ok" })))
}

async fn stats(State(state): State<AppState>) -> (StatusCode, Json<serde_json::Value>) {
    match state.db.stats() {
        Ok(s) => (StatusCode::OK, Json(serde_json::to_value(s).unwrap())),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn handle_rpc(
    State(state): State<AppState>,
    Json(req): Json<JsonRpcRequest>,
) -> (StatusCode, Json<JsonRpcResponse>) {
    let id = req.id.clone();
    let method = req.method.as_str();

    let result = match method {
        "eth_getTransactionByHash" => handle_get_tx(&state, &req).await,
        "eth_getTransactionReceipt" => handle_get_receipt(&state, &req).await,
        _ => {
            // Transparent proxy for all other methods
            match state.upstream.proxy_request(method, &req.params).await {
                Ok(v) => Ok(v),
                Err(e) => Err(e),
            }
        }
    };

    match result {
        Ok(value) => (StatusCode::OK, Json(JsonRpcResponse::success(id, value))),
        Err(e) => {
            warn!(method, err = %e, "RPC handler error");
            (
                StatusCode::OK, // JSON-RPC always returns 200 even for errors
                Json(JsonRpcResponse::error(id, e.rpc_code(), e.to_string())),
            )
        }
    }
}

// ─── Method Handlers ─────────────────────────────────────

async fn handle_get_tx(
    state: &AppState,
    req: &JsonRpcRequest,
) -> Result<serde_json::Value, crate::error::AppError> {
    let hash = extract_hash(&req.params)?;

    // 1) Cache hit
    if let Some(data) = state.db.get_transaction(&hash)? {
        info!(hash, "tx: cache hit");
        return Ok(serde_json::from_str(&data)?);
    }

    // 2) Cache miss → fetch from upstream, index on demand
    info!(hash, "tx: cache miss → upstream");
    match fetch_and_cache_tx(&state.upstream, &state.db, &hash).await? {
        Some(tx) => Ok(tx),
        None => Ok(serde_json::Value::Null),
    }
}

async fn handle_get_receipt(
    state: &AppState,
    req: &JsonRpcRequest,
) -> Result<serde_json::Value, crate::error::AppError> {
    let hash = extract_hash(&req.params)?;

    // 1) Cache hit
    if let Some(data) = state.db.get_receipt(&hash)? {
        info!(hash, "receipt: cache hit");
        return Ok(serde_json::from_str(&data)?);
    }

    // 2) Cache miss → fetch from upstream, index on demand
    info!(hash, "receipt: cache miss → upstream");
    match fetch_and_cache_receipt(&state.upstream, &state.db, &hash).await? {
        Some(receipt) => Ok(receipt),
        None => Ok(serde_json::Value::Null),
    }
}

// ─── Helpers ─────────────────────────────────────────────

fn extract_hash(params: &serde_json::Value) -> Result<String, crate::error::AppError> {
    params
        .as_array()
        .and_then(|arr| arr.first())
        .and_then(|v| v.as_str())
        .map(|s| s.to_lowercase())
        .ok_or_else(|| crate::error::AppError::InvalidParams("Missing or invalid hash parameter".into()))
}
