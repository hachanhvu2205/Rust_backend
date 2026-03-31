// Integration tests for the error module.
//
// Tests cover:
//   - rpc_code() returns the correct JSON-RPC error code per variant
//   - Display / to_string() formats the message correctly
//   - The Result<T> type alias works as expected

use rise_indexer::error::{AppError, Result};

// ─── rpc_code() ──────────────────────────────────────────
// JSON-RPC spec codes:
//   -32602  Invalid params
//   -32003  Upstream / network error
//   -32603  Internal / default

#[test]
fn test_rpc_code_invalid_params_is_32602() {
    let err = AppError::InvalidParams("missing field".to_string());
    assert_eq!(err.rpc_code(), -32602);
}

#[test]
fn test_rpc_code_upstream_is_32003() {
    let err = AppError::Upstream("node timed out".to_string());
    assert_eq!(err.rpc_code(), -32003);
}

#[test]
fn test_rpc_code_internal_falls_back_to_32603() {
    let err = AppError::Internal("unexpected state".to_string());
    assert_eq!(err.rpc_code(), -32603);
}

#[test]
fn test_rpc_code_serialization_falls_back_to_32603() {
    // Create a serde_json error by trying to parse invalid JSON
    let json_err = serde_json::from_str::<serde_json::Value>("not json").unwrap_err();
    let err = AppError::Serialization(json_err);
    assert_eq!(err.rpc_code(), -32603);
}

// ─── Display / to_string() ───────────────────────────────
// The #[error("...")] attribute on each variant controls this output.

#[test]
fn test_display_invalid_params_includes_message() {
    let err = AppError::InvalidParams("hash is required".to_string());
    assert_eq!(err.to_string(), "Invalid params: hash is required");
}

#[test]
fn test_display_upstream_includes_message() {
    let err = AppError::Upstream("503 Service Unavailable".to_string());
    assert_eq!(err.to_string(), "Upstream RPC error: 503 Service Unavailable");
}

#[test]
fn test_display_internal_includes_message() {
    let err = AppError::Internal("pool exhausted".to_string());
    assert_eq!(err.to_string(), "Internal error: pool exhausted");
}

#[test]
fn test_display_serialization_error() {
    let json_err = serde_json::from_str::<serde_json::Value>("{bad}").unwrap_err();
    let err = AppError::Serialization(json_err);
    // The message comes from serde_json — just assert the prefix is there
    assert!(
        err.to_string().starts_with("JSON serialization error:"),
        "got: {}",
        err
    );
}

// ─── Result<T> type alias ────────────────────────────────

#[test]
fn test_result_ok_wraps_value() {
    let r: Result<i32> = Ok(99);
    assert_eq!(r.unwrap(), 99);
}

#[test]
fn test_result_err_wraps_app_error() {
    let r: Result<i32> = Err(AppError::Internal("oops".to_string()));
    assert!(r.is_err());
    assert_eq!(r.unwrap_err().to_string(), "Internal error: oops");
}

#[test]
fn test_result_question_mark_propagates_error() {
    fn may_fail(fail: bool) -> Result<u32> {
        if fail {
            return Err(AppError::InvalidParams("forced".to_string()));
        }
        Ok(42)
    }

    fn caller() -> Result<u32> {
        let v = may_fail(true)?; // ? should propagate the Err
        Ok(v + 1)
    }

    let result = caller();
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().rpc_code(), -32602);
}

// ─── From conversions (#[from]) ──────────────────────────

#[test]
fn test_from_serde_json_error_into_app_error() {
    // The #[from] attribute on AppError::Serialization means a
    // serde_json::Error can be converted with `.into()` or `?`
    let json_err = serde_json::from_str::<serde_json::Value>("bad").unwrap_err();
    let app_err: AppError = json_err.into();
    assert!(matches!(app_err, AppError::Serialization(_)));
}

#[test]
fn test_from_rusqlite_error_into_app_error() {
    use rusqlite::Connection;
    // Force a rusqlite error by querying a non-existent table
    let conn = Connection::open_in_memory().unwrap();
    let db_err = conn
        .execute("SELECT * FROM nonexistent_table", [])
        .unwrap_err();
    let app_err: AppError = db_err.into();
    assert!(matches!(app_err, AppError::Database(_)));
}
