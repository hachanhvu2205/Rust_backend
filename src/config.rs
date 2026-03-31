use clap::Parser;

/// RISE Testnet Indexer & JSON-RPC Proxy configuration.
///
/// All options can be set via CLI flags or environment variables.
#[derive(Parser, Debug, Clone)]
#[command(name = "rise-indexer", about = "RISE Testnet indexer and JSON-RPC caching proxy")]
pub struct Config {
    /// HTTP server listen port
    #[arg(long, env = "RPC_PORT", default_value = "8545")]
    pub rpc_port: u16,

    /// SQLite database file path
    #[arg(long, env = "DB_PATH", default_value = "rise_index.db")]
    pub db_path: String,

    /// Upstream RISE Testnet RPC URL
    #[arg(long, env = "UPSTREAM_RPC_URL", default_value = "https://testnet.riselabs.xyz")]
    pub upstream_url: String,

    /// Upstream HTTP request timeout in seconds
    #[arg(long, env = "UPSTREAM_TIMEOUT_SECS", default_value = "15")]
    pub upstream_timeout_secs: u64,

    /// Maximum upstream retry attempts for transient failures
    #[arg(long, env = "UPSTREAM_MAX_RETRIES", default_value = "3")]
    pub upstream_max_retries: usize,

    /// Backfill depth: number of historical blocks to backfill from head
    #[arg(long, env = "BACKFILL_DEPTH", default_value = "500")]
    pub backfill_depth: u64,

    /// Backfill delay between blocks in milliseconds (rate limiting)
    #[arg(long, env = "BACKFILL_DELAY_MS", default_value = "200")]
    pub backfill_delay_ms: u64,

    /// Backfill startup delay in seconds
    #[arg(long, env = "BACKFILL_STARTUP_DELAY_SECS", default_value = "5")]
    pub backfill_startup_delay_secs: u64,

    /// SQLite connection pool size
    #[arg(long, env = "DB_POOL_SIZE", default_value = "8")]
    pub db_pool_size: u32,

    /// Log format: "text" or "json"
    #[arg(long, env = "LOG_FORMAT", default_value = "text")]
    pub log_format: String,
}
