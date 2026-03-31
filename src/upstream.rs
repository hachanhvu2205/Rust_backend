use crate::config::Config;
use crate::error::AppError;
use tokio::time::Duration;
use tokio_retry::strategy::ExponentialBackoff;
use tokio_retry::Retry;
use tracing::warn;

/// Upstream RISE Testnet RPC client with retry and timeout.
#[derive(Clone)]
pub struct UpstreamClient {
    client: reqwest::Client,
    url: String,
    max_retries: usize,
}

impl UpstreamClient {
    pub fn new(config: &Config) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.upstream_timeout_secs))
            .gzip(true)
            .pool_max_idle_per_host(20)
            .build()
            .expect("Failed to build HTTP client");

        Self {
            client,
            url: config.upstream_url.clone(),
            max_retries: config.upstream_max_retries,
        }
    }

    /// Execute a JSON-RPC call to the upstream node with retry.
    pub async fn call(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, AppError> {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
            "id": 1,
        });

        let strategy = ExponentialBackoff::from_millis(100)
            .factor(2)
            .take(self.max_retries);

        let client = self.client.clone();
        let url = self.url.clone();
        let method_owned = method.to_string();

        let resp = Retry::spawn(strategy, move || {
            let client = client.clone();
            let url = url.clone();
            let body = body.clone();
            let method = method_owned.clone();
            async move {
                match client.post(&url).json(&body).send().await {
                    Ok(resp) if resp.status().is_success() => Ok(resp),
                    Ok(resp) => {
                        let status = resp.status();
                        warn!(method, %status, "Upstream non-2xx response");
                        Err(AppError::Upstream(format!("HTTP {status}")))
                    }
                    Err(e) => {
                        warn!(method, err = %e, "Upstream request failed");
                        Err(AppError::Http(e))
                    }
                }
            }
        })
        .await?;

        let json: serde_json::Value = resp.json().await?;

        if let Some(err) = json.get("error") {
            return Err(AppError::Upstream(format!("RPC error: {err}")));
        }

        Ok(json.get("result").cloned().unwrap_or(serde_json::Value::Null))
    }

    /// Convenience: get current block number.
    pub async fn get_block_number(&self) -> Result<u64, AppError> {
        let result = self.call("eth_blockNumber", serde_json::json!([])).await?;
        let hex = result.as_str().unwrap_or("0x0");
        u64::from_str_radix(hex.trim_start_matches("0x"), 16)
            .map_err(|e| AppError::Internal(format!("Invalid block number: {e}")))
    }

    /// Convenience: get full block with transactions.
    pub async fn get_block_by_number(
        &self,
        block_num: u64,
        full_txs: bool,
    ) -> Result<serde_json::Value, AppError> {
        let hex = format!("0x{block_num:x}");
        self.call("eth_getBlockByNumber", serde_json::json!([hex, full_txs])).await
    }

    /// Convenience: get transaction by hash.
    pub async fn get_transaction_by_hash(
        &self,
        hash: &str,
    ) -> Result<serde_json::Value, AppError> {
        self.call("eth_getTransactionByHash", serde_json::json!([hash])).await
    }

    /// Convenience: get transaction receipt.
    pub async fn get_transaction_receipt(
        &self,
        hash: &str,
    ) -> Result<serde_json::Value, AppError> {
        self.call("eth_getTransactionReceipt", serde_json::json!([hash])).await
    }

    /// Proxy: forward an arbitrary JSON-RPC request as-is.
    pub async fn proxy_request(
        &self,
        method: &str,
        params: &serde_json::Value,
    ) -> Result<serde_json::Value, AppError> {
        self.call(method, params.clone()).await
    }
}
