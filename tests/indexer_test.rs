// Integration tests for the indexer module.
//
// Tests cover:
//   - shreds_ws_url() URL conversion helper
//   - handle_shred_message() parsing and DB persistence
//     using the EXACT wire format captured from wss://testnet.riselabs.xyz/ws
//
// Key insight from inspecting real shred data:
//   - Each entry in "transactions" is { "transaction": {...}, "receipt": {...} }
//   - "blockNumber" is a plain integer, NOT a hex string
//   - Receipts are bundled in the shred — no separate fetch needed

use rise_indexer::config::Config;
use rise_indexer::db::Database;
use rise_indexer::indexer::{shreds_ws_url, Indexer};
use rise_indexer::upstream::UpstreamClient;
use std::sync::Arc;

// ─── Helpers ─────────────────────────────────────────────

fn test_config() -> Arc<Config> {
    Arc::new(Config {
        db_path: ":memory:".to_string(),
        db_pool_size: 1,
        rpc_port: 8545,
        upstream_url: "https://testnet.riselabs.xyz".to_string(),
        upstream_timeout_secs: 15,
        upstream_max_retries: 3,
        backfill_depth: 500,
        backfill_delay_ms: 200,
        backfill_startup_delay_secs: 5,
        log_format: "text".to_string(),
    })
}

/// Build a test Indexer with an in-memory DB.
/// Returns both the Indexer and a cloned DB handle for inspecting results
/// (Database is Clone and shares the same connection pool).
fn test_indexer() -> (Indexer, Database) {
    let config = test_config();
    let db = Database::open(&config).unwrap();
    let db_check = db.clone();
    let upstream = UpstreamClient::new(&config);
    (Indexer::new(db, upstream, config), db_check)
}

/// Real shred notification captured from wss://testnet.riselabs.xyz/ws
/// with a single transaction+receipt entry.
fn real_shred_one_tx() -> String {
    serde_json::json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {
            "subscription": "0x52091aca0e78d509de1976d929f8a5c9",
            "result": {
                "blockNumber": 39862230,
                "blockTimestamp": 1774950990,
                "shredIdx": 662,
                "startingLogIndex": 1031,
                "transactions": [
                    {
                        "transaction": {
                            "hash": "0x5a20c8284600291c4ab6005820279dc4f6c55d93813adf61985004011b853e09",
                            "type": "0x0",
                            "chainId": "0xaa39db",
                            "nonce": "0x710b44",
                            "gasPrice": "0x9",
                            "gas": "0xf42400",
                            "to": "0xf9e74825e16e8079d721231d8d5bb58ab8b596e7",
                            "value": "0x0",
                            "signer": "0x660e43b91e4a60a34e5332c08acbc7f3b5c9be0e"
                        },
                        "receipt": {
                            "type": "0x0",
                            "status": "0x1",
                            "cumulativeGasUsed": "0x1f8aedc1",
                            "logs": []
                        }
                    }
                ]
            }
        }
    })
    .to_string()
}

/// Shred with multiple transactions (like a busy block).
fn real_shred_multi_tx() -> String {
    serde_json::json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {
            "subscription": "0xabc",
            "result": {
                "blockNumber": 39862231,
                "blockTimestamp": 1774950991,
                "shredIdx": 663,
                "startingLogIndex": 0,
                "transactions": [
                    {
                        "transaction": {
                            "hash": "0xaaaa000000000000000000000000000000000000000000000000000000000001",
                            "nonce": "0x1",
                            "gasPrice": "0x9",
                            "gas": "0x5208",
                            "to": "0xdead",
                            "value": "0x1",
                            "signer": "0x1111"
                        },
                        "receipt": { "status": "0x1", "logs": [] }
                    },
                    {
                        "transaction": {
                            "hash": "0xaaaa000000000000000000000000000000000000000000000000000000000002",
                            "nonce": "0x2",
                            "gasPrice": "0x9",
                            "gas": "0x5208",
                            "to": "0xbeef",
                            "value": "0x2",
                            "signer": "0x2222"
                        },
                        "receipt": { "status": "0x0", "logs": [] }
                    },
                    {
                        "transaction": {
                            "hash": "0xaaaa000000000000000000000000000000000000000000000000000000000003",
                            "nonce": "0x3",
                            "gasPrice": "0x9",
                            "gas": "0x5208",
                            "to": "0xcafe",
                            "value": "0x3",
                            "signer": "0x3333"
                        },
                        "receipt": { "status": "0x1", "logs": [] }
                    }
                ]
            }
        }
    })
    .to_string()
}

// ─── shreds_ws_url() ─────────────────────────────────────

#[test]
fn test_ws_url_converts_https_to_wss() {
    assert_eq!(
        shreds_ws_url("https://testnet.riselabs.xyz"),
        "wss://testnet.riselabs.xyz/ws"
    );
}

#[test]
fn test_ws_url_converts_http_to_ws() {
    assert_eq!(
        shreds_ws_url("http://localhost:8545"),
        "ws://localhost:8545/ws"
    );
}

#[test]
fn test_ws_url_strips_trailing_slash() {
    assert_eq!(
        shreds_ws_url("https://testnet.riselabs.xyz/"),
        "wss://testnet.riselabs.xyz/ws"
    );
}

#[test]
fn test_ws_url_appends_ws_path() {
    let url = shreds_ws_url("https://example.com");
    assert!(url.ends_with("/ws"));
}

// ─── handle_shred_message — happy path ───────────────────

#[tokio::test]
async fn test_shred_indexes_transaction_into_db() {
    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&real_shred_one_tx()).await.unwrap();

    let tx = db
        .get_transaction("0x5a20c8284600291c4ab6005820279dc4f6c55d93813adf61985004011b853e09")
        .unwrap();
    assert!(tx.is_some(), "transaction should be in DB after shred");
}

#[tokio::test]
async fn test_shred_does_not_store_partial_receipt() {
    // Shred receipts are partial (missing transactionHash, blockHash, gasUsed, etc).
    // We discard them and fetch full receipts from upstream in a background task.
    // In this test the upstream URL is fake so no receipt arrives — that is correct.
    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&real_shred_one_tx()).await.unwrap();

    // Give any background task a moment — should still be None since upstream is fake
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    let receipt = db
        .get_receipt("0x5a20c8284600291c4ab6005820279dc4f6c55d93813adf61985004011b853e09")
        .unwrap();
    assert!(
        receipt.is_none(),
        "partial shred receipt must NOT be stored; full receipt comes from upstream"
    );
}

#[tokio::test]
async fn test_shred_transaction_data_contains_correct_fields() {
    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&real_shred_one_tx()).await.unwrap();

    let raw = db
        .get_transaction("0x5a20c8284600291c4ab6005820279dc4f6c55d93813adf61985004011b853e09")
        .unwrap()
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();

    assert_eq!(parsed["nonce"], "0x710b44");
    assert_eq!(parsed["gas"], "0xf42400");
    assert_eq!(parsed["to"], "0xf9e74825e16e8079d721231d8d5bb58ab8b596e7");
}

#[tokio::test]
async fn test_shred_transaction_data_is_complete() {
    // Transaction data from shreds contains all expected fields
    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&real_shred_one_tx()).await.unwrap();

    let raw = db
        .get_transaction("0x5a20c8284600291c4ab6005820279dc4f6c55d93813adf61985004011b853e09")
        .unwrap()
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();

    // All key transaction fields must be present
    assert_eq!(parsed["nonce"], "0x710b44");
    assert_eq!(parsed["gas"], "0xf42400");
    assert_eq!(parsed["to"], "0xf9e74825e16e8079d721231d8d5bb58ab8b596e7");
    assert!(parsed.get("hash").is_some());
    assert!(parsed.get("gasPrice").is_some());
}

#[tokio::test]
async fn test_shred_block_number_stored_as_integer_not_hex() {
    // blockNumber in shreds is a plain integer (39862230), unlike
    // eth_getBlock* which returns it as "0x..." hex.
    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&real_shred_one_tx()).await.unwrap();

    let stats = db.stats().unwrap();
    assert_eq!(stats.latest_indexed_block, Some(39862230));
    assert_eq!(stats.earliest_indexed_block, Some(39862230));
}

#[tokio::test]
async fn test_shred_hash_stored_lowercase() {
    // Uppercase hash in the shred should be normalised to lowercase
    let msg = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {
            "subscription": "0xabc",
            "result": {
                "blockNumber": 1,
                "transactions": [{
                    "transaction": { "hash": "0xABCDEF1234567890ABCDEF1234567890ABCDEF1234567890ABCDEF1234567890AB" },
                    "receipt": { "status": "0x1", "logs": [] }
                }]
            }
        }
    }).to_string();

    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&msg).await.unwrap();

    // Lowercase lookup must find it
    let result = db
        .get_transaction("0xabcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890ab")
        .unwrap();
    assert!(result.is_some(), "hash should be stored/looked up case-insensitively");
}

// ─── handle_shred_message — multi-transaction shreds ─────

#[tokio::test]
async fn test_shred_indexes_all_transactions_in_batch() {
    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&real_shred_multi_tx()).await.unwrap();

    let stats = db.stats().unwrap();
    assert_eq!(stats.indexed_transactions, 3);
    // receipts come from upstream background task; with fake upstream they stay 0
}

#[tokio::test]
async fn test_shred_each_transaction_individually_retrievable() {
    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&real_shred_multi_tx()).await.unwrap();

    for i in 1u32..=3 {
        let hash = format!("0xaaaa{:0>60x}", i);
        assert!(
            db.get_transaction(&hash).unwrap().is_some(),
            "tx {} should be in DB immediately after shred",
            i
        );
        // receipts arrive later via background upstream fetch — not checked here
    }
}

#[tokio::test]
async fn test_shred_two_sequential_shreds_accumulate() {
    let (indexer, db) = test_indexer();

    indexer.handle_shred_message(&real_shred_one_tx()).await.unwrap();
    indexer.handle_shred_message(&real_shred_multi_tx()).await.unwrap();

    let stats = db.stats().unwrap();
    assert_eq!(stats.indexed_transactions, 4); // 1 + 3
}

// ─── handle_shred_message — edge cases ───────────────────

#[tokio::test]
async fn test_shred_empty_transactions_array_is_no_op() {
    let msg = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {
            "subscription": "0xabc",
            "result": {
                "blockNumber": 99,
                "transactions": []
            }
        }
    })
    .to_string();

    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&msg).await.unwrap();

    let stats = db.stats().unwrap();
    assert_eq!(stats.indexed_transactions, 0, "empty shred should store nothing");
}

#[tokio::test]
async fn test_shred_subscription_confirmation_is_ignored() {
    // The first message on the WebSocket is the subscription ack, not a shred
    let ack = r#"{"jsonrpc":"2.0","id":1,"result":"0x52091aca0e78d509de1976d929f8a5c9"}"#;

    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(ack).await.unwrap(); // must not error

    let stats = db.stats().unwrap();
    assert_eq!(stats.indexed_transactions, 0, "subscription ack should be ignored");
}

#[tokio::test]
async fn test_shred_missing_transactions_field_is_no_op() {
    let msg = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {
            "subscription": "0xabc",
            "result": { "blockNumber": 1 }
            // no "transactions" key
        }
    })
    .to_string();

    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&msg).await.unwrap();
    assert_eq!(db.stats().unwrap().indexed_transactions, 0);
}

#[tokio::test]
async fn test_shred_entry_missing_hash_is_skipped() {
    // A transaction entry with no "hash" field should be silently skipped
    let msg = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {
            "subscription": "0xabc",
            "result": {
                "blockNumber": 1,
                "transactions": [
                    {
                        "transaction": { "nonce": "0x1" }, // no hash field
                        "receipt": { "status": "0x1" }
                    }
                ]
            }
        }
    })
    .to_string();

    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&msg).await.unwrap();
    assert_eq!(db.stats().unwrap().indexed_transactions, 0, "entry without hash should be skipped");
}

#[tokio::test]
async fn test_shred_entry_missing_transaction_wrapper_is_skipped() {
    // Entry that has no "transaction" key at all
    let msg = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {
            "subscription": "0xabc",
            "result": {
                "blockNumber": 1,
                "transactions": [
                    { "receipt": { "status": "0x1" } }  // no "transaction" key
                ]
            }
        }
    })
    .to_string();

    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&msg).await.unwrap();
    assert_eq!(db.stats().unwrap().indexed_transactions, 0);
}

#[tokio::test]
async fn test_shred_null_receipt_stores_tx_but_not_receipt() {
    let msg = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {
            "subscription": "0xabc",
            "result": {
                "blockNumber": 1,
                "transactions": [{
                    "transaction": { "hash": "0xdeadbeef01" },
                    "receipt": null
                }]
            }
        }
    })
    .to_string();

    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&msg).await.unwrap();

    assert!(db.get_transaction("0xdeadbeef01").unwrap().is_some(), "tx should be stored");
    assert!(db.get_receipt("0xdeadbeef01").unwrap().is_none(), "null receipt should not be stored");
}

#[tokio::test]
async fn test_shred_no_receipt_field_stores_tx_only() {
    let msg = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "eth_subscription",
        "params": {
            "subscription": "0xabc",
            "result": {
                "blockNumber": 1,
                "transactions": [{
                    "transaction": { "hash": "0xdeadbeef02" }
                    // no receipt key
                }]
            }
        }
    })
    .to_string();

    let (indexer, db) = test_indexer();
    indexer.handle_shred_message(&msg).await.unwrap();

    assert!(db.get_transaction("0xdeadbeef02").unwrap().is_some());
    assert!(db.get_receipt("0xdeadbeef02").unwrap().is_none());
}

#[tokio::test]
async fn test_shred_invalid_json_returns_error() {
    let (indexer, _db) = test_indexer();
    let result = indexer.handle_shred_message("this is not json").await;
    assert!(result.is_err(), "invalid JSON should return an error");
}

#[tokio::test]
async fn test_shred_duplicate_tx_replaces_not_duplicates() {
    let (indexer, db) = test_indexer();

    // Send the same shred twice
    indexer.handle_shred_message(&real_shred_one_tx()).await.unwrap();
    indexer.handle_shred_message(&real_shred_one_tx()).await.unwrap();

    let stats = db.stats().unwrap();
    assert_eq!(stats.indexed_transactions, 1, "same hash sent twice should count as 1");
}
