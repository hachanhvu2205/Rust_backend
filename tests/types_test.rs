// Integration tests for the types module.
//
// Tests cover:
//   - JsonRpcResponse::success / error / method_not_found / invalid_params
//   - Correct JSON serialization (skip_serializing_if = None)
//   - IndexedTx and IndexedReceipt field access

use rise_indexer::types::{IndexedReceipt, IndexedTx, JsonRpcResponse};
use serde_json::{json, Value};

// ─── JsonRpcResponse::success ────────────────────────────

#[test]
fn test_success_response_has_result_and_no_error() {
    let resp = JsonRpcResponse::success(json!(1), json!("0x123abc"));
    assert!(resp.result.is_some(), "success should have a result");
    assert!(resp.error.is_none(), "success should have no error");
}

#[test]
fn test_success_response_jsonrpc_version_is_2_0() {
    let resp = JsonRpcResponse::success(json!(1), json!(null));
    assert_eq!(resp.jsonrpc, "2.0");
}

#[test]
fn test_success_response_preserves_numeric_id() {
    let resp = JsonRpcResponse::success(json!(42), json!("ok"));
    assert_eq!(resp.id, json!(42));
}

#[test]
fn test_success_response_preserves_string_id() {
    let resp = JsonRpcResponse::success(json!("req-abc"), json!("ok"));
    assert_eq!(resp.id, json!("req-abc"));
}

#[test]
fn test_success_response_preserves_null_id() {
    let resp = JsonRpcResponse::success(json!(null), json!("ok"));
    assert_eq!(resp.id, json!(null));
}

#[test]
fn test_success_response_with_object_result() {
    let result = json!({"hash": "0xabc", "blockNumber": "0x1"});
    let resp = JsonRpcResponse::success(json!(1), result.clone());
    assert_eq!(resp.result.unwrap(), result);
}

#[test]
fn test_success_response_with_array_result() {
    let result = json!([1, 2, 3]);
    let resp = JsonRpcResponse::success(json!(1), result.clone());
    assert_eq!(resp.result.unwrap(), result);
}

#[test]
fn test_success_response_with_null_result() {
    // eth_getTransactionByHash returns null when not found
    let resp = JsonRpcResponse::success(json!(1), json!(null));
    assert_eq!(resp.result.unwrap(), json!(null));
}

// ─── JsonRpcResponse::error ──────────────────────────────

#[test]
fn test_error_response_has_error_and_no_result() {
    let resp = JsonRpcResponse::error(json!(1), -32603, "internal");
    assert!(resp.result.is_none(), "error response should have no result");
    assert!(resp.error.is_some(), "error response should have an error field");
}

#[test]
fn test_error_response_code_is_correct() {
    let resp = JsonRpcResponse::error(json!(1), -32602, "bad params");
    assert_eq!(resp.error.unwrap().code, -32602);
}

#[test]
fn test_error_response_message_is_correct() {
    let resp = JsonRpcResponse::error(json!(1), -32603, "something went wrong");
    assert_eq!(resp.error.unwrap().message, "something went wrong");
}

#[test]
fn test_error_response_jsonrpc_version_is_2_0() {
    let resp = JsonRpcResponse::error(json!(null), -32603, "err");
    assert_eq!(resp.jsonrpc, "2.0");
}

// ─── JsonRpcResponse::method_not_found ───────────────────

#[test]
fn test_method_not_found_code_is_32601() {
    let resp = JsonRpcResponse::method_not_found(json!(1));
    assert_eq!(resp.error.as_ref().unwrap().code, -32601);
}

#[test]
fn test_method_not_found_message() {
    let resp = JsonRpcResponse::method_not_found(json!(1));
    assert_eq!(resp.error.unwrap().message, "Method not found");
}

// ─── JsonRpcResponse::invalid_params ────────────────────

#[test]
fn test_invalid_params_code_is_32602() {
    let resp = JsonRpcResponse::invalid_params(json!(1), "hash required");
    assert_eq!(resp.error.as_ref().unwrap().code, -32602);
}

#[test]
fn test_invalid_params_message_is_preserved() {
    let resp = JsonRpcResponse::invalid_params(json!(1), "missing hash parameter");
    assert!(resp.error.unwrap().message.contains("missing hash parameter"));
}

// ─── Serialization (skip_serializing_if) ─────────────────
// The struct uses #[serde(skip_serializing_if = "Option::is_none")]
// so "result" should not appear in an error response, and "error"
// should not appear in a success response.

#[test]
fn test_success_serializes_without_error_key() {
    let resp = JsonRpcResponse::success(json!(1), json!("0x1"));
    let json_str = serde_json::to_string(&resp).unwrap();
    assert!(
        !json_str.contains("\"error\""),
        "success response JSON should not contain 'error' key"
    );
    assert!(json_str.contains("\"result\""));
}

#[test]
fn test_error_serializes_without_result_key() {
    let resp = JsonRpcResponse::error(json!(1), -32603, "oops");
    let json_str = serde_json::to_string(&resp).unwrap();
    assert!(
        !json_str.contains("\"result\""),
        "error response JSON should not contain 'result' key"
    );
    assert!(json_str.contains("\"error\""));
}

#[test]
fn test_success_serialized_has_jsonrpc_field() {
    let resp = JsonRpcResponse::success(json!(1), json!(true));
    let value: Value = serde_json::to_value(&resp).unwrap();
    assert_eq!(value["jsonrpc"], "2.0");
}

#[test]
fn test_error_serialized_has_correct_structure() {
    let resp = JsonRpcResponse::error(json!(7), -32602, "bad input");
    let value: Value = serde_json::to_value(&resp).unwrap();

    assert_eq!(value["jsonrpc"], "2.0");
    assert_eq!(value["id"], 7);
    assert_eq!(value["error"]["code"], -32602);
    assert_eq!(value["error"]["message"], "bad input");
}

// ─── IndexedTx ───────────────────────────────────────────

#[test]
fn test_indexed_tx_stores_all_fields() {
    let tx = IndexedTx {
        hash: "0xabc".to_string(),
        block_number: Some(100),
        data: r#"{"raw":"data"}"#.to_string(),
    };

    assert_eq!(tx.hash, "0xabc");
    assert_eq!(tx.block_number, Some(100));
    assert_eq!(tx.data, r#"{"raw":"data"}"#);
}

#[test]
fn test_indexed_tx_block_number_can_be_none() {
    // Pending transactions have no block number yet
    let tx = IndexedTx {
        hash: "0xpending".to_string(),
        block_number: None,
        data: "{}".to_string(),
    };
    assert!(tx.block_number.is_none());
}

#[test]
fn test_indexed_tx_clone() {
    let tx = IndexedTx {
        hash: "0xabc".to_string(),
        block_number: Some(1),
        data: "{}".to_string(),
    };
    let cloned = tx.clone();
    assert_eq!(cloned.hash, tx.hash);
    assert_eq!(cloned.block_number, tx.block_number);
}

// ─── IndexedReceipt ──────────────────────────────────────

#[test]
fn test_indexed_receipt_stores_all_fields() {
    let r = IndexedReceipt {
        tx_hash: "0xdef".to_string(),
        block_number: Some(200),
        data: r#"{"status":"0x1"}"#.to_string(),
    };

    assert_eq!(r.tx_hash, "0xdef");
    assert_eq!(r.block_number, Some(200));
}

#[test]
fn test_indexed_receipt_block_number_can_be_none() {
    let r = IndexedReceipt {
        tx_hash: "0xpending".to_string(),
        block_number: None,
        data: "{}".to_string(),
    };
    assert!(r.block_number.is_none());
}

#[test]
fn test_indexed_receipt_clone() {
    let r = IndexedReceipt {
        tx_hash: "0xabc".to_string(),
        block_number: Some(5),
        data: "{}".to_string(),
    };
    let cloned = r.clone();
    assert_eq!(cloned.tx_hash, r.tx_hash);
}
