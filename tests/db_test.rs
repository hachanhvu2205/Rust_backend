// Integration tests for the Database layer.
//
// These tests use an in-memory SQLite database (":memory:") so they are
// fast, isolated, and leave no files on disk.

use rise_indexer::config::Config;
use rise_indexer::db::Database;
use rise_indexer::types::{IndexedReceipt, IndexedTx};

// ─── Helpers ─────────────────────────────────────────────

/// Build a Config that uses an in-memory SQLite database.
/// pool_size MUST be 1 for ":memory:" — each connection gets its own
/// in-memory DB, so with >1 connection different pool slots would see
/// different (empty) databases.
fn test_config() -> Config {
    Config {
        db_path: ":memory:".to_string(),
        db_pool_size: 1,
        rpc_port: 8545,
        upstream_url: "http://localhost".to_string(),
        upstream_timeout_secs: 15,
        upstream_max_retries: 3,
        backfill_depth: 500,
        backfill_delay_ms: 200,
        backfill_startup_delay_secs: 5,
        log_format: "text".to_string(),
    }
}

/// Open a fresh in-memory database for each test.
fn test_db() -> Database {
    Database::open(&test_config()).expect("failed to open in-memory test database")
}

/// Build a sample transaction.
fn make_tx(hash: &str, block: Option<u64>) -> IndexedTx {
    IndexedTx {
        hash: hash.to_string(),
        block_number: block,
        data: format!(r#"{{"hash":"{}","blockNumber":"0x1"}}"#, hash),
    }
}

/// Build a sample receipt.
fn make_receipt(tx_hash: &str, block: Option<u64>) -> IndexedReceipt {
    IndexedReceipt {
        tx_hash: tx_hash.to_string(),
        block_number: block,
        data: format!(r#"{{"transactionHash":"{}","status":"0x1"}}"#, tx_hash),
    }
}

// ─── Database Open ───────────────────────────────────────

#[test]
fn test_open_creates_tables_and_returns_ok() {
    // If this does not panic, migrations ran successfully and all three
    // tables (transactions, receipts, indexer_state) were created.
    let db = test_db();
    let stats = db.stats().expect("stats() should work on a freshly opened db");
    assert_eq!(stats.indexed_transactions, 0);
    assert_eq!(stats.indexed_receipts, 0);
}

// ─── put_transaction / get_transaction ───────────────────

#[test]
fn test_put_and_get_transaction_roundtrip() {
    let db = test_db();
    let tx = make_tx("0xabc123", Some(42));

    db.put_transaction(&tx).expect("put_transaction should succeed");

    let result = db.get_transaction("0xabc123").expect("get_transaction should not error");
    assert!(result.is_some(), "should find the transaction we just stored");
    assert!(result.unwrap().contains("0xabc123"));
}

#[test]
fn test_get_transaction_returns_none_when_not_found() {
    let db = test_db();
    let result = db.get_transaction("0xdeadbeef").expect("get should not error");
    assert!(result.is_none(), "should return None for unknown hash");
}

#[test]
fn test_put_transaction_stores_hash_as_lowercase() {
    let db = test_db();
    // Store with UPPERCASE hash
    let tx = make_tx("0xABCDEF1234", Some(1));
    db.put_transaction(&tx).expect("put should succeed");

    // Lookup with the exact uppercase form
    let result = db.get_transaction("0xABCDEF1234").expect("get should succeed");
    assert!(result.is_some(), "should find transaction even though it was stored lowercased");
}

#[test]
fn test_get_transaction_lookup_is_case_insensitive() {
    let db = test_db();
    // Store with lowercase
    let tx = make_tx("0xabcdef1234", Some(1));
    db.put_transaction(&tx).expect("put should succeed");

    // Look up with UPPERCASE — both sides are lowercased internally
    let result = db.get_transaction("0xABCDEF1234").expect("get should succeed");
    assert!(result.is_some(), "uppercase lookup should find lowercase-stored hash");
}

#[test]
fn test_put_transaction_replaces_duplicate_hash() {
    let db = test_db();

    let tx_v1 = IndexedTx {
        hash: "0xdup".to_string(),
        block_number: Some(1),
        data: r#"{"version":"first"}"#.to_string(),
    };
    let tx_v2 = IndexedTx {
        hash: "0xdup".to_string(),
        block_number: Some(1),
        data: r#"{"version":"second"}"#.to_string(),
    };

    db.put_transaction(&tx_v1).expect("first put should succeed");
    db.put_transaction(&tx_v2).expect("second put should succeed");

    let result = db.get_transaction("0xdup").unwrap().unwrap();
    assert!(result.contains("second"), "INSERT OR REPLACE should overwrite the first entry");
}

#[test]
fn test_put_transaction_with_no_block_number() {
    // Pending transactions have no block yet — block_number is None
    let db = test_db();
    let tx = make_tx("0xpending", None);

    db.put_transaction(&tx).expect("put should succeed for pending tx");

    let result = db.get_transaction("0xpending").unwrap();
    assert!(result.is_some(), "pending tx (None block) should be stored and retrievable");
}

// ─── put_transactions_batch ──────────────────────────────

#[test]
fn test_put_transactions_batch_empty_slice_is_ok() {
    let db = test_db();
    db.put_transactions_batch(&[]).expect("empty batch should not error");

    let stats = db.stats().unwrap();
    assert_eq!(stats.indexed_transactions, 0);
}

#[test]
fn test_put_transactions_batch_stores_all_items() {
    let db = test_db();
    let txs = vec![
        make_tx("0x001", Some(1)),
        make_tx("0x002", Some(1)),
        make_tx("0x003", Some(2)),
    ];

    db.put_transactions_batch(&txs).expect("batch put should succeed");

    assert!(db.get_transaction("0x001").unwrap().is_some());
    assert!(db.get_transaction("0x002").unwrap().is_some());
    assert!(db.get_transaction("0x003").unwrap().is_some());
}

#[test]
fn test_put_transactions_batch_replaces_existing() {
    let db = test_db();
    // First, store an old version
    db.put_transaction(&make_tx("0xdupe", Some(1))).unwrap();

    // Now batch-insert an updated version
    let updated = IndexedTx {
        hash: "0xdupe".to_string(),
        block_number: Some(1),
        data: r#"{"updated":true}"#.to_string(),
    };
    db.put_transactions_batch(&[updated]).expect("batch replace should succeed");

    let result = db.get_transaction("0xdupe").unwrap().unwrap();
    assert!(result.contains("updated"), "batch insert should overwrite old entry");
}

#[test]
fn test_put_transactions_batch_large() {
    let db = test_db();
    // Simulate a block with many transactions
    let txs: Vec<IndexedTx> = (0u64..100)
        .map(|i| make_tx(&format!("0x{:064x}", i), Some(i / 10)))
        .collect();

    db.put_transactions_batch(&txs).expect("large batch should succeed");

    let stats = db.stats().unwrap();
    assert_eq!(stats.indexed_transactions, 100);
}

// ─── put_receipt / get_receipt ───────────────────────────

#[test]
fn test_put_and_get_receipt_roundtrip() {
    let db = test_db();
    let receipt = make_receipt("0xabc123", Some(10));

    db.put_receipt(&receipt).expect("put_receipt should succeed");

    let result = db.get_receipt("0xabc123").expect("get_receipt should not error");
    assert!(result.is_some(), "should find the receipt we just stored");
    assert!(result.unwrap().contains("0xabc123"));
}

#[test]
fn test_get_receipt_returns_none_when_not_found() {
    let db = test_db();
    let result = db.get_receipt("0xnothere").expect("get should not error");
    assert!(result.is_none());
}

#[test]
fn test_put_receipt_stores_hash_as_lowercase() {
    let db = test_db();
    let receipt = make_receipt("0xABCDEF", Some(5));
    db.put_receipt(&receipt).expect("put should succeed");

    // Lookup with lowercase
    let result = db.get_receipt("0xabcdef").expect("get should succeed");
    assert!(result.is_some());
}

#[test]
fn test_put_receipt_replaces_duplicate() {
    let db = test_db();

    let r1 = IndexedReceipt {
        tx_hash: "0xdup".to_string(),
        block_number: Some(1),
        data: r#"{"status":"0x0"}"#.to_string(),
    };
    let r2 = IndexedReceipt {
        tx_hash: "0xdup".to_string(),
        block_number: Some(1),
        data: r#"{"status":"0x1"}"#.to_string(),
    };

    db.put_receipt(&r1).unwrap();
    db.put_receipt(&r2).unwrap();

    let result = db.get_receipt("0xdup").unwrap().unwrap();
    assert!(result.contains("0x1"), "should have replaced with the newer receipt");
}

// ─── put_receipts_batch ──────────────────────────────────

#[test]
fn test_put_receipts_batch_empty_slice_is_ok() {
    let db = test_db();
    db.put_receipts_batch(&[]).expect("empty batch should not error");
}

#[test]
fn test_put_receipts_batch_stores_all_items() {
    let db = test_db();
    let receipts = vec![
        make_receipt("0xr001", Some(1)),
        make_receipt("0xr002", Some(1)),
        make_receipt("0xr003", Some(2)),
    ];

    db.put_receipts_batch(&receipts).expect("batch put should succeed");

    assert!(db.get_receipt("0xr001").unwrap().is_some());
    assert!(db.get_receipt("0xr002").unwrap().is_some());
    assert!(db.get_receipt("0xr003").unwrap().is_some());
}

#[test]
fn test_put_receipts_batch_large() {
    let db = test_db();
    let receipts: Vec<IndexedReceipt> = (0u64..50)
        .map(|i| make_receipt(&format!("0x{:064x}", i), Some(i)))
        .collect();

    db.put_receipts_batch(&receipts).expect("large batch should succeed");

    let stats = db.stats().unwrap();
    assert_eq!(stats.indexed_receipts, 50);
}

// ─── set_state / get_state ───────────────────────────────

#[test]
fn test_set_and_get_state_roundtrip() {
    let db = test_db();
    db.set_state("last_indexed_block", "12345").expect("set_state should succeed");

    let value = db.get_state("last_indexed_block").expect("get_state should not error");
    assert_eq!(value, Some("12345".to_string()));
}

#[test]
fn test_get_state_returns_none_for_missing_key() {
    let db = test_db();
    let value = db.get_state("nonexistent_key").expect("get should not error");
    assert!(value.is_none(), "unknown key should return None");
}

#[test]
fn test_set_state_overwrites_existing_value() {
    let db = test_db();
    db.set_state("key", "value1").unwrap();
    db.set_state("key", "value2").unwrap();

    let value = db.get_state("key").unwrap();
    assert_eq!(value, Some("value2".to_string()), "second set should overwrite first");
}

#[test]
fn test_set_state_multiple_independent_keys() {
    let db = test_db();
    db.set_state("key_a", "aaa").unwrap();
    db.set_state("key_b", "bbb").unwrap();

    assert_eq!(db.get_state("key_a").unwrap(), Some("aaa".to_string()));
    assert_eq!(db.get_state("key_b").unwrap(), Some("bbb".to_string()));
}

// ─── stats() ─────────────────────────────────────────────

#[test]
fn test_stats_empty_database() {
    let db = test_db();
    let stats = db.stats().expect("stats should succeed on empty db");

    assert_eq!(stats.indexed_transactions, 0);
    assert_eq!(stats.indexed_receipts, 0);
    assert!(stats.latest_indexed_block.is_none(), "no blocks yet");
    assert!(stats.earliest_indexed_block.is_none(), "no blocks yet");
}

#[test]
fn test_stats_counts_transactions_correctly() {
    let db = test_db();
    db.put_transaction(&make_tx("0x001", Some(1))).unwrap();
    db.put_transaction(&make_tx("0x002", Some(2))).unwrap();
    db.put_transaction(&make_tx("0x003", Some(3))).unwrap();

    let stats = db.stats().unwrap();
    assert_eq!(stats.indexed_transactions, 3);
}

#[test]
fn test_stats_counts_receipts_correctly() {
    let db = test_db();
    db.put_receipt(&make_receipt("0xr1", Some(1))).unwrap();
    db.put_receipt(&make_receipt("0xr2", Some(2))).unwrap();

    let stats = db.stats().unwrap();
    assert_eq!(stats.indexed_receipts, 2);
}

#[test]
fn test_stats_latest_and_earliest_block() {
    let db = test_db();
    db.put_transaction(&make_tx("0xa", Some(5))).unwrap();
    db.put_transaction(&make_tx("0xb", Some(10))).unwrap();
    db.put_transaction(&make_tx("0xc", Some(3))).unwrap();

    let stats = db.stats().unwrap();
    assert_eq!(stats.latest_indexed_block, Some(10), "MAX(block_num) should be 10");
    assert_eq!(stats.earliest_indexed_block, Some(3), "MIN(block_num) should be 3");
}

#[test]
fn test_stats_earliest_block_ignores_null_block_numbers() {
    let db = test_db();
    // Pending tx has no block — should not count as "earliest"
    db.put_transaction(&make_tx("0xpending", None)).unwrap();
    db.put_transaction(&make_tx("0xconfirmed", Some(7))).unwrap();

    let stats = db.stats().unwrap();
    assert_eq!(
        stats.earliest_indexed_block,
        Some(7),
        "NULL block_num rows should be excluded from MIN query"
    );
}

#[test]
fn test_stats_deduplicates_on_replace() {
    let db = test_db();
    // Insert same hash twice — should only count once
    db.put_transaction(&make_tx("0xsame", Some(1))).unwrap();
    db.put_transaction(&make_tx("0xsame", Some(1))).unwrap();

    let stats = db.stats().unwrap();
    assert_eq!(stats.indexed_transactions, 1, "duplicate hash should replace, not add");
}
