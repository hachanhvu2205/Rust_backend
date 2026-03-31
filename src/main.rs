use rise_indexer::config::Config;
use rise_indexer::db::Database;
use rise_indexer::indexer::Indexer;
use rise_indexer::rpc::AppState;
use rise_indexer::upstream::UpstreamClient;
use clap::Parser;
use std::sync::Arc;
use tracing::info;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Arc::new(Config::parse());

    // ─── Logging ─────────────────────────────────────────
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "rise_indexer=info,tower_http=info".into());

    if config.log_format == "json" {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .json()
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .init();
    }

    info!(
        rpc_port = config.rpc_port,
        db_path = config.db_path,
        upstream = config.upstream_url,
        "Starting RISE Indexer"
    );

    // ─── Database ────────────────────────────────────────
    let db = Database::open(&config)?;

    // ─── Upstream Client ─────────────────────────────────
    let upstream = UpstreamClient::new(&config);

    // ─── Indexer (background tasks) ──────────────────────
    let indexer = Arc::new(Indexer::new(db.clone(), upstream.clone(), config.clone()));
    indexer.start();
    info!("Indexer started (real-time poller + backfiller)");

    // ─── RPC Server ──────────────────────────────────────
    let state = AppState { db, upstream };
    let app = rise_indexer::rpc::router(state);

    let addr = format!("0.0.0.0:{}", config.rpc_port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    info!(addr, "RPC server listening");

    // Serve with graceful shutdown
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    info!("Server shut down gracefully");
    Ok(())
}

/// Wait for SIGINT or SIGTERM for graceful shutdown.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c().await.expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("Failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => info!("Received SIGINT"),
        _ = terminate => info!("Received SIGTERM"),
    }
}
