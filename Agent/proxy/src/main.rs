//! `cm-proxy` — the CrossMessage machine-level proxy.
//!
//! One daemon per machine. It connects to the Hub's `/ws/proxy` channel,
//! advertises the operator-configured harness registry, and starts, wakes, or
//! stops child agent sessions on Hub command. It holds no member/leader token
//! and never appears as an agent.

mod config;
mod frames;
mod harness;
mod launcher;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use crate::config::ProxyFile;
use crate::frames::{IncomingFrame, ProxyHello};
use crate::harness::proxy_websocket_url;
use crate::launcher::Runtime;

#[derive(Debug, Parser)]
#[command(name = "cm-proxy", about = "CrossMessage machine-level proxy", version)]
struct Cli {
    #[arg(long, value_name = "FILE", default_value = "cm-proxy.toml")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    let cli = Cli::parse();
    crossmessage_secure_fs::secure_file(&cli.config)
        .with_context(|| format!("securing {}", cli.config.display()))?;
    check_config_permissions(&cli.config)?;
    let file = ProxyFile::load(&cli.config)?;
    let harnesses = file.harness_map();
    let proxy = file.proxy;
    let requested = proxy.resolved_state_dir();
    let state_dir = match std::fs::create_dir_all(&requested) {
        Ok(()) => requested,
        Err(err) => {
            let fallback = crate::config::platform_state_dir();
            tracing::warn!(
                %err,
                requested = %requested.display(),
                fallback = %fallback.display(),
                "state directory is not writable; using the platform state directory"
            );
            std::fs::create_dir_all(&fallback)?;
            fallback
        }
    };
    tracing::info!(
        machine = %proxy.machine,
        name = %proxy.name,
        harnesses = harnesses.len(),
        state_dir = %state_dir.display(),
        "starting cm-proxy"
    );
    let runtime = Arc::new(Runtime::open(proxy, harnesses, state_dir).map_err(anyhow::Error::msg)?);
    reconnect_loop(runtime).await
}

struct ConnectionEnd {
    welcomed: bool,
    terminal: Option<String>,
}

/// The proxy config holds the raw `cmp_` token; on Unix it must not be
/// group/other readable.
fn check_config_permissions(path: &std::path::Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(path)
            .with_context(|| format!("reading {}", path.display()))?
            .permissions()
            .mode()
            & 0o777;
        if mode & 0o077 != 0 {
            anyhow::bail!(
                "{} has mode {:o}; the proxy config holds a token and must be 0600",
                path.display(),
                mode
            );
        }
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// Connect, serve until the channel closes, and back off exponentially between
/// attempts. Registration rejections that cannot be fixed by retrying stop the
/// daemon instead of looping.
async fn reconnect_loop(runtime: Arc<Runtime>) -> Result<()> {
    let config = runtime.config();
    let mut backoff = config.reconnect_min_ms;
    loop {
        let began = Instant::now();
        let outcome = run_connection(Arc::clone(&runtime)).await;
        match outcome {
            Ok(end) if end.terminal.is_some() => {
                anyhow::bail!(
                    "proxy registration rejected ({}); not reconnecting",
                    end.terminal.unwrap_or_default()
                );
            }
            Ok(end) => {
                if end.welcomed && began.elapsed() >= Duration::from_secs(10) {
                    backoff = config.reconnect_min_ms;
                }
                tracing::warn!(delay_ms = backoff, "proxy channel closed; reconnecting");
            }
            Err(err) => {
                tracing::warn!(%err, delay_ms = backoff, "proxy connection failed; reconnecting");
            }
        }
        tokio::time::sleep(Duration::from_millis(backoff)).await;
        backoff = backoff
            .saturating_mul(2)
            .min(config.reconnect_max_ms)
            .max(config.reconnect_min_ms);
    }
}

async fn run_connection(runtime: Arc<Runtime>) -> Result<ConnectionEnd> {
    let config = runtime.config();
    let url = proxy_websocket_url(&config.hub);
    let (ws, _) = tokio_tungstenite::connect_async(&url)
        .await
        .with_context(|| format!("connecting to {url}"))?;
    let (mut sink, mut stream) = ws.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    runtime.set_outbound(Some(tx.clone()));
    let writer = tokio::spawn(async move {
        while let Some(text) = rx.recv().await {
            if sink.send(Message::Text(text.into())).await.is_err() {
                break;
            }
        }
    });

    runtime.send(&ProxyHello::new(
        config.machine.clone(),
        config.name.clone(),
        config.machine_code.clone(),
        config.token.clone(),
        runtime.announcements(),
    ));

    let mut welcomed = false;
    let mut terminal = None;
    while let Some(message) = stream.next().await {
        let message = match message {
            Ok(message) => message,
            Err(err) => {
                tracing::warn!(%err, "proxy websocket read error");
                break;
            }
        };
        let text = match message {
            Message::Text(text) => text,
            Message::Close(frame) => {
                if let Some(frame) = frame {
                    tracing::info!(code = u16::from(frame.code), "proxy channel closed");
                }
                break;
            }
            Message::Binary(_) => {
                tracing::warn!("ignoring binary frame on the JSON-only proxy channel");
                continue;
            }
            Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => continue,
        };
        let frame: IncomingFrame = match serde_json::from_str(text.as_str()) {
            Ok(frame) => frame,
            Err(err) => {
                tracing::warn!(%err, "malformed Hub frame on proxy channel");
                continue;
            }
        };
        match frame {
            IncomingFrame::ProxyWelcome { proxy_id, features } => {
                welcomed = true;
                tracing::info!(%proxy_id, features = ?features, "registered with hub");
                for event in runtime.startup_events() {
                    runtime.send(&event);
                }
            }
            IncomingFrame::ProxyCmd(command) => {
                let runtime = Arc::clone(&runtime);
                tokio::spawn(async move {
                    runtime.handle_command(*command).await;
                });
            }
            IncomingFrame::LogQuery { request_id, launch_id, after, limit } => {
                let runtime = Arc::clone(&runtime);
                let tx = tx.clone();
                tokio::spawn(async move {
                    let result = handle_log_query(&runtime, &launch_id, after, limit).await;
                    let frame = crate::frames::LogResult {
                        t: "log_result",
                        request_id,
                        launch_id,
                        events: result.0,
                        total: result.1,
                        error: result.2,
                    };
                    if let Ok(json) = serde_json::to_string(&frame) {
                        let _ = tx.send(json);
                    }
                });
            }
            IncomingFrame::Error { code, message } => {
                tracing::warn!(%code, %message, "hub error on proxy channel");
                if is_terminal_error(&code) {
                    terminal = Some(code);
                    break;
                }
            }
            IncomingFrame::Other => {}
        }
    }

    writer.abort();
    runtime.set_outbound(None);
    Ok(ConnectionEnd { welcomed, terminal })
}

/// Errors where reconnecting with the same configuration cannot succeed.
fn is_terminal_error(code: &str) -> bool {
    matches!(
        code,
        "kicked"
            | "token_revoked"
            | "unauthorized"
            | "proxy_machine_mismatch"
            | "protocol_mismatch"
    )
}

/// Read structured events from `<launch_id>.events.jsonl`, returning
/// (events, total, error).
async fn handle_log_query(
    runtime: &Runtime,
    launch_id: &str,
    after: Option<u64>,
    limit: Option<usize>,
) -> (Vec<serde_json::Value>, usize, Option<String>) {
    let Some(path) = runtime.events_jsonl_path(launch_id) else {
        return (vec![], 0, Some("log_dir not configured".to_string()));
    };
    let content = match tokio::fs::read_to_string(&path).await {
        Ok(c) => c,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return (vec![], 0, None);
        }
        Err(err) => {
            return (vec![], 0, Some(format!("read error: {err}")));
        }
    };
    let after_seq = after.unwrap_or(0);
    let max = limit.unwrap_or(2000);
    let mut events = Vec::new();
    let mut total = 0usize;
    for line in content.lines() {
        let line = line.trim();
        if line.is_empty() { continue; }
        let Ok(val) = serde_json::from_str::<serde_json::Value>(line) else { continue };
        total += 1;
        let seq = val.get("seq").and_then(|v| v.as_u64()).unwrap_or(total as u64);
        if seq <= after_seq { continue; }
        if events.len() < max {
            events.push(val);
        }
    }
    (events, total, None)
}
