//! `stratad` — the Strata key-value server daemon.
//!
//! ```sh
//! stratad --data-dir ./data --listen 127.0.0.1:7878
//! ```
//!
//! Logging is controlled with `RUST_LOG` (default `info`).

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, ValueEnum};
use strata_engine::{Engine, EngineConfig, SyncPolicy};
use strata_server::{Server, ServerConfig};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum SyncMode {
    /// fdatasync before acknowledging every group commit.
    Always,
    /// Acknowledge immediately; fdatasync every --sync-interval-ms.
    Interval,
    /// Only sync on checkpoint, explicit SYNC, and shutdown.
    Never,
}

/// Strata: a crash-safe key-value server built on a write-ahead log.
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    /// Directory holding the WAL and snapshots.
    #[arg(long, default_value = "./strata-data", env = "STRATA_DATA_DIR")]
    data_dir: PathBuf,

    /// Address to listen on.
    #[arg(long, default_value = "127.0.0.1:7878", env = "STRATA_LISTEN")]
    listen: SocketAddr,

    /// Durability policy.
    #[arg(long, value_enum, default_value_t = SyncMode::Always)]
    sync: SyncMode,

    /// Sync period for `--sync interval`, in milliseconds.
    #[arg(long, default_value_t = 5)]
    sync_interval_ms: u64,

    /// Take a checkpoint after this many records (0 disables).
    #[arg(long, default_value_t = 1_000_000)]
    checkpoint_every: u64,

    /// WAL segment size in MiB.
    #[arg(long, default_value_t = 64)]
    segment_mib: u64,

    /// Maximum concurrent client connections.
    #[arg(long, default_value_t = 1024)]
    max_connections: usize,

    /// Close connections idle for this many seconds (0 disables).
    #[arg(long, default_value_t = 300)]
    idle_timeout_secs: u64,
}

impl Args {
    fn engine_config(&self) -> EngineConfig {
        let sync = match self.sync {
            SyncMode::Always => SyncPolicy::Always,
            SyncMode::Interval => {
                SyncPolicy::Interval(Duration::from_millis(self.sync_interval_ms.max(1)))
            }
            SyncMode::Never => SyncPolicy::Never,
        };
        EngineConfig::new(&self.data_dir)
            .with_sync_policy(sync)
            .with_segment_bytes(self.segment_mib.max(1) * 1024 * 1024)
            .with_checkpoint_every((self.checkpoint_every > 0).then_some(self.checkpoint_every))
    }

    fn server_config(&self) -> ServerConfig {
        ServerConfig::default()
            .with_max_connections(self.max_connections)
            .with_idle_timeout(
                (self.idle_timeout_secs > 0).then(|| Duration::from_secs(self.idle_timeout_secs)),
            )
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let engine = Engine::open(args.engine_config())
        .await
        .with_context(|| format!("opening data directory {}", args.data_dir.display()))?;

    let server = Server::bind(args.listen, engine.clone(), args.server_config()).await?;
    server.run(shutdown_signal()).await?;

    engine.close().await.context("closing engine")?;
    Ok(())
}

/// Resolves on Ctrl-C, or on SIGTERM where available.
async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %e, "failed to listen for Ctrl-C");
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(e) => {
                tracing::error!(error = %e, "failed to listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
    tracing::info!("shutdown signal received");
}
