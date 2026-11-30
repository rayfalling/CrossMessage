use std::path::PathBuf;

use anyhow::Context;
use clap::Parser;
use crossmessage_hub::Hub;
use crossmessage_hub::config::{Config, Overrides};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "cm-hub", about = "CrossMessage hub", version)]
struct Cli {
    /// Path to a TOML configuration file.
    #[arg(long, value_name = "FILE")]
    config: Option<PathBuf>,
    /// Override the listen address (e.g. 0.0.0.0:8787).
    #[arg(long, value_name = "ADDR")]
    bind: Option<String>,
    /// Override the data directory.
    #[arg(long, value_name = "DIR")]
    data_dir: Option<PathBuf>,
    /// Override the hub token (prefer CM_HUB_TOKEN in production).
    #[arg(long, value_name = "TOKEN")]
    token: Option<String>,
    /// Maximum WebSocket frame payload in bytes.
    #[arg(long, value_name = "BYTES")]
    max_message_bytes: Option<usize>,
    /// Maximum uploaded file size in bytes.
    #[arg(long, value_name = "BYTES")]
    max_file_bytes: Option<u64>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("crossmessage_hub=info,info")),
        )
        .init();

    let cli = Cli::parse();
    let overrides = Overrides {
        bind: cli.bind,
        data_dir: cli.data_dir,
        token: cli.token,
        max_message_bytes: cli.max_message_bytes,
        max_file_bytes: cli.max_file_bytes,
    };
    let cfg = Config::load(cli.config.as_deref(), overrides)?;

    if cfg.is_placeholder_token() {
        tracing::warn!(
            "the configured token looks like the example placeholder; replace it before exposing the hub"
        );
    }

    let listener = TcpListener::bind(cfg.bind)
        .await
        .with_context(|| format!("binding {}", cfg.bind))?;
    let addr = listener.local_addr()?;
    tracing::info!(
        %addr,
        data_dir = %cfg.data_dir.display(),
        "crossmessage hub listening"
    );

    let hub = Hub::open(cfg).await?;
    axum::serve(
        listener,
        hub.app()
            .into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await
    .context("serving hub")?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!(%err, "failed to install Ctrl+C handler");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                tracing::error!(%err, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => tracing::info!("shutting down"),
        _ = terminate => tracing::info!("shutting down"),
    }
}
