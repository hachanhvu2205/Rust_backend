use crate::config::Config;
use crate::error::{AppError, Result};
use crate::types::{IndexedReceipt, IndexedTx, IndexerStats};
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use rusqlite::params;
use tracing::info;

/// Database handle backed by a connection pool over SQLite.
#[derive(Clone)]
pub struct Database {
    pool: Pool<SqliteConnectionManager>,
    path: String,
}

impl Database {
    /// Open (or create) the database, apply migrations, and return a pooled handle.
    pub fn open(config: &Config) -> Result<Self> {
        let manager = SqliteConnectionManager::file(&config.db_path);
        let pool = Pool::builder()
            .max_size(config.db_pool_size)
            .build(manager)
            .map_err(|e| AppError::Internal(format!("DB pool error: {e}")))?;

        // Run migrations on one connection
        {
            let conn = pool.get()?;
            conn.execute_batch(
                "PRAGMA journal_mode = WAL;
                 PRAGMA synchronous  = NORMAL;
                 PRAGMA cache_size   = -64000;
                 PRAGMA busy_timeout = 5000;
                 PRAGMA temp_store   = MEMORY;",
            )
            .map_err(AppError::Database)?;

            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS transactions (
                    hash       TEXT PRIMARY KEY,
                    block_num  INTEGER,
                    data       TEXT NOT NULL,
                    indexed_at INTEGER NOT NULL DEFAULT (strftime('%s','now'))
                );
                CREATE TABLE IF NOT EXISTS receipts (
                    tx_hash    TEXT PRIMARY KEY,
                    block_num  INTEGER,
                    data       TEXT NOT NULL,
                    indexed_at INTEGER NOT NULL DEFAULT (strftime('%s','now'))
                );
                CREATE TABLE IF NOT EXISTS indexer_state (
                    key   TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_tx_block ON transactions(block_num);
                CREATE INDEX IF NOT EXISTS idx_rx_block ON receipts(block_num);",
            )
            .map_err(AppError::Database)?;
        }

        info!(path = config.db_path, pool_size = config.db_pool_size, "Database initialized");

        Ok(Self { pool, path: config.db_path.clone() })
    }

    // ─── Transaction Storage ─────────────────────────────

    pub fn put_transaction(&self, tx: &IndexedTx) -> Result<()> {
        let conn = self.pool.get()?;
        conn.execute(
            "INSERT OR REPLACE INTO transactions (hash, block_num, data) VALUES (?1, ?2, ?3)",
            params![tx.hash.to_lowercase(), tx.block_number.map(|n| n as i64), tx.data],
        )
        .map_err(AppError::Database)?;
        Ok(())
    }

    /// Batch insert transactions within a single SQLite transaction.
    pub fn put_transactions_batch(&self, txs: &[IndexedTx]) -> Result<()> {
        let mut conn = self.pool.get()?;
        let tx = conn.transaction().map_err(AppError::Database)?;
        {
            let mut stmt = tx
                .prepare_cached(
                    "INSERT OR REPLACE INTO transactions (hash, block_num, data) VALUES (?1, ?2, ?3)",
                )
                .map_err(AppError::Database)?;
            for t in txs {
                stmt.execute(params![t.hash.to_lowercase(), t.block_number.map(|n| n as i64), t.data])
                    .map_err(AppError::Database)?;
            }
        }
        tx.commit().map_err(AppError::Database)?;
        Ok(())
    }

    pub fn get_transaction(&self, hash: &str) -> Result<Option<String>> {
        let conn = self.pool.get()?;
        let mut stmt = conn
            .prepare_cached("SELECT data FROM transactions WHERE hash = ?1")
            .map_err(AppError::Database)?;
        Ok(stmt
            .query_row(params![hash.to_lowercase()], |row| row.get::<_, String>(0))
            .ok())
    }

    // ─── Receipt Storage ─────────────────────────────────

    pub fn put_receipt(&self, receipt: &IndexedReceipt) -> Result<()> {
        let conn = self.pool.get()?;
        conn.execute(
            "INSERT OR REPLACE INTO receipts (tx_hash, block_num, data) VALUES (?1, ?2, ?3)",
            params![receipt.tx_hash.to_lowercase(), receipt.block_number.map(|n| n as i64), receipt.data],
        )
        .map_err(AppError::Database)?;
        Ok(())
    }

    pub fn put_receipts_batch(&self, receipts: &[IndexedReceipt]) -> Result<()> {
        let mut conn = self.pool.get()?;
        let tx = conn.transaction().map_err(AppError::Database)?;
        {
            let mut stmt = tx
                .prepare_cached(
                    "INSERT OR REPLACE INTO receipts (tx_hash, block_num, data) VALUES (?1, ?2, ?3)",
                )
                .map_err(AppError::Database)?;
            for r in receipts {
                stmt.execute(params![r.tx_hash.to_lowercase(), r.block_number.map(|n| n as i64), r.data])
                    .map_err(AppError::Database)?;
            }
        }
        tx.commit().map_err(AppError::Database)?;
        Ok(())
    }

    pub fn get_receipt(&self, tx_hash: &str) -> Result<Option<String>> {
        let conn = self.pool.get()?;
        let mut stmt = conn
            .prepare_cached("SELECT data FROM receipts WHERE tx_hash = ?1")
            .map_err(AppError::Database)?;
        Ok(stmt
            .query_row(params![tx_hash.to_lowercase()], |row| row.get::<_, String>(0))
            .ok())
    }

    // ─── Indexer State ───────────────────────────────────

    pub fn get_state(&self, key: &str) -> Result<Option<String>> {
        let conn = self.pool.get()?;
        let mut stmt = conn
            .prepare_cached("SELECT value FROM indexer_state WHERE key = ?1")
            .map_err(AppError::Database)?;
        Ok(stmt.query_row(params![key], |row| row.get::<_, String>(0)).ok())
    }

    pub fn set_state(&self, key: &str, value: &str) -> Result<()> {
        let conn = self.pool.get()?;
        conn.execute(
            "INSERT OR REPLACE INTO indexer_state (key, value) VALUES (?1, ?2)",
            params![key, value],
        )
        .map_err(AppError::Database)?;
        Ok(())
    }

    // ─── Stats ───────────────────────────────────────────

    pub fn stats(&self) -> Result<IndexerStats> {
        let conn = self.pool.get()?;

        let tx_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM transactions", [], |r| r.get(0))
            .map_err(AppError::Database)?;
        let rx_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM receipts", [], |r| r.get(0))
            .map_err(AppError::Database)?;
        let latest: Option<i64> = conn
            .query_row("SELECT MAX(block_num) FROM transactions", [], |r| r.get(0))
            .ok();
        let earliest: Option<i64> = conn
            .query_row("SELECT MIN(block_num) FROM transactions WHERE block_num IS NOT NULL", [], |r| r.get(0))
            .ok();

        let db_size = std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);

        Ok(IndexerStats {
            indexed_transactions: tx_count as u64,
            indexed_receipts: rx_count as u64,
            latest_indexed_block: latest.map(|n| n as u64),
            earliest_indexed_block: earliest.map(|n| n as u64),
            db_size_bytes: db_size,
        })
    }
}
