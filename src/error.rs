use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;

/// Application-level errors with typed variants.
#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("Database error: {0}")]
    Database(#[from] rusqlite::Error),

    #[error("Database pool error: {0}")]
    Pool(#[from] r2d2::Error),

    #[error("Upstream RPC error: {0}")]
    Upstream(String),

    #[error("Upstream HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("JSON serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("Invalid params: {0}")]
    InvalidParams(String),

    #[error("Internal error: {0}")]
    Internal(String),
}

/// JSON-RPC error codes following the Ethereum JSON-RPC spec.
impl AppError {
    pub fn rpc_code(&self) -> i64 {
        match self {
            AppError::InvalidParams(_) => -32602,
            AppError::Upstream(_) => -32003,
            AppError::Http(_) => -32003,
            _ => -32603,
        }
    }
}

/// Allow `AppError` to be returned directly from axum handlers.
impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let status = match &self {
            AppError::InvalidParams(_) => StatusCode::BAD_REQUEST,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "error": {
                "code": self.rpc_code(),
                "message": self.to_string(),
            },
            "id": null,
        });

        (status, Json(body)).into_response()
    }
}

pub type Result<T> = std::result::Result<T, AppError>;
