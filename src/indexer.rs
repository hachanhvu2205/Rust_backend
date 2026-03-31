use crate::config::Config;
use crate::db::Database;
use crate::error::AppError;
use crate::types::{IndexedReceipt, IndexedTx};
use crate::upstream::UpstreamClient;
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio::time::{sleep, Duration};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{error, info, warn};

/// Transaction and receipt indexer for the RISE testnet.
///
/// Operates in two modes:
/// - **Real-time**: subscribes to `eth_subscribe("shreds")` over WebSocket for
///   sub-10ms transaction delivery, reconnecting automatically on disconnect.
/// - **Backfill**: best-effort backward scan from head to fill historical gaps.
pub struct Indexer {
    db: Database,
    upstream: UpstreamClient,
    config: Arc<Config>,
}

impl Indexer {
    pub fn new(db: Database, upstream: UpstreamClient, config: Arc<Config>) -> Self {
        Self { db, upstream, config }
    }

    /// Spawn the shreds real-time indexer and backfiller as background tasks.
    pub fn start(self: Arc<Self>) {
        let rt = self.clone();
        tokio::spawn(async move {
            rt.index_realtime().await;
        });

        let bf = self.clone();
        tokio::spawn(async move {
            if let Err(e) = bf.backfill().await {
                error!(err = %e, "Backfiller crashed");
            }
        });
    }

    // ─── Real-Time Indexer (Shreds) ──────────────────────

    /// Connects to the shreds WebSocket and resubscribes on any disconnect.
    /// Never returns — runs for the lifetime of the process.
    async fn index_realtime(&self) {
        loop {
            info!("Connecting to shreds WebSocket...");
            match self.run_shreds_subscription().await {
                Ok(()) => warn!("Shreds WebSocket closed by server, reconnecting in 2s"),
                Err(e) => warn!(err = %e, "Shreds WebSocket error, reconnecting in 2s"),
            }
            sleep(Duration::from_secs(2)).await;
        }
    }

    /// Opens a WebSocket to the RISE node, sends `eth_subscribe("shreds")`,
    /// and processes every incoming shred notification until the connection drops.
    async fn run_shreds_subscription(&self) -> Result<(), AppError> {
        let url = shreds_ws_url(&self.config.upstream_url);

        let (mut ws, _) = connect_async(&url)
            .await
            .map_err(|e| AppError::Upstream(format!("WebSocket connect failed: {e}")))?;

        // Subscribe to the shreds stream
        let sub_req = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "eth_subscribe",
            "params": ["shreds"],
            "id": 1
        })
        .to_string();

        ws.send(Message::Text(sub_req))
            .await
            .map_err(|e| AppError::Upstream(format!("WebSocket send failed: {e}")))?;

        // First message is the subscription confirmation {"result":"0x..."}
        // Skip it and start processing actual shred notifications.
        let mut confirmed = false;

        while let Some(msg) = ws.next().await {
            match msg {
                Ok(Message::Text(text)) => {
                    if !confirmed {
                        info!(url, "Shreds WebSocket subscribed");
                        confirmed = true;
                        continue; // skip the {"id":1,"result":"0x..."} ack
                    }
                    if let Err(e) = self.handle_shred_message(&text).await {
                        warn!(err = %e, "Failed to process shred message");
                    }
                }
                Ok(Message::Ping(data)) => {
                    // Respond to keep-alive pings from the server
                    let _ = ws.send(Message::Pong(data)).await;
                }
                Ok(Message::Close(_)) => {
                    info!("Shreds WebSocket closed by server");
                    break;
                }
                Ok(_) => {} // binary / pong — ignore
                Err(e) => {
                    return Err(AppError::Upstream(format!("WebSocket read error: {e}")));
                }
            }
        }

        Ok(())
    }

    /// Parse one `eth_subscription` notification and index all transactions in it.
    ///
    /// Actual shred notification shape from the RISE node:
    /// ```json
    /// {
    ///   "jsonrpc": "2.0",
    ///   "method": "eth_subscription",
    ///   "params": {
    ///     "subscription": "0x...",
    ///     "result": {
    ///       "blockNumber": 39862230,        // integer, not hex
    ///       "blockTimestamp": 1774950990,
    ///       "shredIdx": 662,
    ///       "transactions": [
    ///         {
    ///           "transaction": { "hash": "0x...", ... },
    ///           "receipt":     { "status": "0x1", "logs": [...], ... }
    ///         }
    ///       ]
    ///     }
    ///   }
    /// }
    /// ```
    /// Both transaction and receipt are delivered together — no extra fetch needed.
    pub async fn handle_shred_message(&self, text: &str) -> Result<(), AppError> {
        let msg: serde_json::Value =
            serde_json::from_str(text).map_err(AppError::Serialization)?;

        // Only process eth_subscription notifications; ignore anything else
        let shred = match msg.pointer("/params/result") {
            Some(s) => s,
            None => return Ok(()),
        };

        let entries = match shred.get("transactions").and_then(|t| t.as_array()) {
            Some(t) if !t.is_empty() => t,
            _ => return Ok(()), // empty shred
        };

        // blockNumber is a plain integer in shreds (unlike hex in eth_getBlock*)
        let block_number = shred.get("blockNumber").and_then(|b| b.as_u64());

        let mut indexed_txs = Vec::with_capacity(entries.len());
        let mut indexed_receipts = Vec::with_capacity(entries.len());

        for entry in entries {
            // Each entry is { "transaction": {...}, "receipt": {...} }
            let tx = match entry.get("transaction") {
                Some(t) => t,
                None => continue,
            };

            let hash = match tx.get("hash").and_then(|h| h.as_str()) {
                Some(h) => h.to_string(),
                None => continue,
            };

            indexed_txs.push(IndexedTx {
                hash: hash.clone(),
                block_number,
                data: serde_json::to_string(tx).map_err(AppError::Serialization)?,
            });

            // Receipt is already bundled in the shred — no separate RPC call needed
            if let Some(receipt) = entry.get("receipt") {
                if !receipt.is_null() {
                    indexed_receipts.push(IndexedReceipt {
                        tx_hash: hash,
                        block_number,
                        data: serde_json::to_string(receipt)
                            .map_err(AppError::Serialization)?,
                    });
                }
            }
        }

        let tx_count = indexed_txs.len();

        if !indexed_txs.is_empty() {
            self.db.put_transactions_batch(&indexed_txs)?;
        }

        // The receipt bundled inside a shred is a partial object:
        //   { type, status, cumulativeGasUsed, logs }
        // A standard eth_getTransactionReceipt response includes transactionHash,
        // blockHash, blockNumber, from, to, gasUsed, logsBloom, etc.
        // To serve correct receipts we discard the partial shred receipt and fetch
        // the full version from upstream in a background task so we don't stall the
        // WebSocket loop.
        let hashes: Vec<String> = indexed_txs.iter().map(|t| t.hash.clone()).collect();
        let block_numbers: Vec<Option<u64>> = indexed_txs.iter().map(|t| t.block_number).collect();
        let upstream = self.upstream.clone();
        let db = self.db.clone();

        tokio::spawn(async move {
            let mut full_receipts = Vec::with_capacity(hashes.len());
            for (hash, block_number) in hashes.iter().zip(block_numbers.iter()) {
                match upstream.get_transaction_receipt(hash).await {
                    Ok(r) if !r.is_null() => {
                        if let Ok(data) = serde_json::to_string(&r) {
                            full_receipts.push(IndexedReceipt {
                                tx_hash: hash.clone(),
                                block_number: *block_number,
                                data,
                            });
                        }
                    }
                    _ => {}
                }
            }
            if !full_receipts.is_empty() {
                let _ = db.put_receipts_batch(&full_receipts);
            }
        });

        if let Some(bn) = block_number {
            let _ = self.db.set_state("last_indexed_block", &bn.to_string());
            info!(block_number = bn, tx_count, "Indexed shred");
        }

        Ok(())
    }

    // ─── Backfiller ──────────────────────────────────────

    async fn backfill(&self) -> Result<(), AppError> {
        sleep(Duration::from_secs(self.config.backfill_startup_delay_secs)).await;

        let head = match self.upstream.get_block_number().await {
            Ok(n) => n,
            Err(e) => {
                warn!(err = %e, "Backfill: cannot get head block, aborting");
                return Ok(());
            }
        };

        let start = head.saturating_sub(self.config.backfill_depth);
        let backfill_target = self
            .db
            .get_state("backfill_target")?
            .and_then(|s| s.parse().ok())
            .unwrap_or(start);

        info!(from = backfill_target, to = 1, "Backfill starting");

        for block_num in (1..=backfill_target).rev() {
            match self.index_block(block_num).await {
                Ok(_) => {
                    let _ = self.db.set_state("backfill_target", &block_num.to_string());
                }
                Err(e) => {
                    warn!(block_num, err = %e, "Backfill: failed block, skipping");
                }
            }

            sleep(Duration::from_millis(self.config.backfill_delay_ms)).await;
        }

        info!("Backfill completed");
        Ok(())
    }

    // ─── Core Block Indexing (used by backfiller) ────────

    /// Fetch a block by number and batch-index all its transactions + receipts.
    /// Returns the number of transactions indexed.
    async fn index_block(&self, block_num: u64) -> Result<usize, AppError> {
        let block = self.upstream.get_block_by_number(block_num, true).await?;

        let txs = match block
            .as_object()
            .and_then(|b| b.get("transactions"))
            .and_then(|t| t.as_array())
        {
            Some(t) if !t.is_empty() => t,
            _ => return Ok(0), // empty or null block
        };

        let mut indexed_txs = Vec::with_capacity(txs.len());
        let mut indexed_receipts = Vec::with_capacity(txs.len());

        for tx in txs {
            let hash = match tx.get("hash").and_then(|h| h.as_str()) {
                Some(h) => h.to_string(),
                None => continue,
            };

            indexed_txs.push(IndexedTx {
                hash: hash.clone(),
                block_number: Some(block_num),
                data: serde_json::to_string(tx).map_err(AppError::Serialization)?,
            });

            match self.upstream.get_transaction_receipt(&hash).await {
                Ok(receipt) if !receipt.is_null() => {
                    indexed_receipts.push(IndexedReceipt {
                        tx_hash: hash,
                        block_number: Some(block_num),
                        data: serde_json::to_string(&receipt)
                            .map_err(AppError::Serialization)?,
                    });
                }
                Ok(_) => {}
                Err(e) => warn!(hash, err = %e, "Backfill: failed to fetch receipt"),
            }
        }

        let tx_count = indexed_txs.len();

        if !indexed_txs.is_empty() {
            self.db.put_transactions_batch(&indexed_txs)?;
        }
        if !indexed_receipts.is_empty() {
            self.db.put_receipts_batch(&indexed_receipts)?;
        }

        Ok(tx_count)
    }
}

// ─── Helpers ─────────────────────────────────────────────

/// Convert the HTTP upstream URL to the shreds WebSocket URL.
/// e.g. "https://testnet.riselabs.xyz" → "wss://testnet.riselabs.xyz/ws"
pub fn shreds_ws_url(upstream_url: &str) -> String {
    let base = upstream_url
        .trim_end_matches('/')
        .replace("https://", "wss://")
        .replace("http://", "ws://");
    format!("{base}/ws")
}

// ─── On-Demand Fetch & Cache ─────────────────────────────

/// Fetch a transaction from upstream and store it in the local DB.
/// Used by the RPC server on cache misses.
pub async fn fetch_and_cache_tx(
    upstream: &UpstreamClient,
    db: &Database,
    hash: &str,
) -> Result<Option<serde_json::Value>, AppError> {
    let result = upstream.get_transaction_by_hash(hash).await?;

    if result.is_null() {
        return Ok(None);
    }

    let block_number = result
        .get("blockNumber")
        .and_then(|b| b.as_str())
        .and_then(|h| u64::from_str_radix(h.trim_start_matches("0x"), 16).ok());

    db.put_transaction(&IndexedTx {
        hash: hash.to_lowercase(),
        block_number,
        data: serde_json::to_string(&result)?,
    })?;

    Ok(Some(result))
}

/// Fetch a receipt from upstream and store it in the local DB.
pub async fn fetch_and_cache_receipt(
    upstream: &UpstreamClient,
    db: &Database,
    hash: &str,
) -> Result<Option<serde_json::Value>, AppError> {
    let result = upstream.get_transaction_receipt(hash).await?;

    if result.is_null() {
        return Ok(None);
    }

    let block_number = result
        .get("blockNumber")
        .and_then(|b| b.as_str())
        .and_then(|h| u64::from_str_radix(h.trim_start_matches("0x"), 16).ok());

    db.put_receipt(&IndexedReceipt {
        tx_hash: hash.to_lowercase(),
        block_number,
        data: serde_json::to_string(&result)?,
    })?;

    Ok(Some(result))
}
