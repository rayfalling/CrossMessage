//! CrossMessage hub library.
//!
//! The hub is a single-process axum server that exposes a WebSocket control
//! plane plus a small HTTP file-transfer API. See `protocol/v1.md` at the
//! repository root for the wire protocol.

pub mod auth;
pub mod config;
pub mod error;
pub mod events;
pub mod files;
pub mod http;
pub mod net;
pub mod protocol;
pub mod proxy;
pub mod registry;
pub mod rooms;
pub mod router;
pub mod store;
pub mod util;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use anyhow::Context;
use axum::Router;
use dashmap::DashMap;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::auth::AuthState;
use crate::config::Config;
use crate::proxy::ProxyRegistry;
use crate::registry::Registry;
use crate::rooms::Rooms;
use crate::store::{AgentRecord, Store};

pub struct AppState {
    pub cfg: Config,
    pub store: Arc<Store>,
    pub registry: Arc<Registry>,
    pub rooms: Arc<Rooms>,
    /// Canonical address (`machine/harness/name`) -> stable agent id.
    pub identities: DashMap<String, Uuid>,
    /// Serializes identity assignment/takeover and agent-state cleanup so a new
    /// connection cannot interleave with an old connection's teardown.
    pub identity_gate: tokio::sync::Mutex<()>,
    /// Global cap on concurrent WebSocket connections.
    pub connections: Arc<tokio::sync::Semaphore>,
    /// Live authentication state; swapped by the loopback reload endpoint.
    pub auth: Arc<std::sync::RwLock<AuthState>>,
    /// Machine proxies and per-launch records (v2 revision).
    pub proxies: Arc<ProxyRegistry>,
    /// Operator kick blocks, keyed by address and by agent id string.
    pub kicks: DashMap<String, ()>,
    /// Last automatic create time per caller token identity.
    pub create_limits: DashMap<String, i64>,
    /// Connection -> (agent id, authenticating token id) for revoke sweeps.
    pub auth_conns: DashMap<Uuid, (Uuid, Option<Uuid>)>,
    /// Loopback operator secret used by `cmctl`.
    pub admin_secret: String,
    pub shutdown: CancellationToken,
    pub started_at: Instant,
    /// In-memory agent event ring buffers with SSE broadcast.
    pub events: Arc<crate::events::EventStore>,
}

pub struct Hub {
    state: Arc<AppState>,
}

impl Hub {
    /// Open the data directory, restore identity + sequence state, and start
    /// the liveness and retention tasks.
    pub async fn open(cfg: Config) -> anyhow::Result<Self> {
        cfg.validate().context("invalid hub configuration")?;

        let store = Arc::new(
            Store::open(cfg.data_dir.clone())
                .await
                .with_context(|| format!("opening data dir {}", cfg.data_dir.display()))?,
        );

        // Role tokens and proxy tokens live in the configuration file; the CLI
        // is their only issuer. Nothing is seeded into the database.

        let mut by_address: HashMap<String, Vec<AgentRecord>> = HashMap::new();
        for record in store.all_agent_records().await? {
            by_address
                .entry(record.address.clone())
                .or_default()
                .push(record);
        }

        // Collect known agent ids for EventStore warmup before by_address is consumed.
        let known_agent_ids: Vec<uuid::Uuid> = by_address
            .values()
            .flat_map(|records| records.iter().filter(|r| !r.released).map(|r| r.id))
            .collect();

        let identities = DashMap::new();
        for (address, group) in by_address {
            // Prefer a canonical record with the newest activity. If only
            // non-canonical records exist (legacy data), promote the newest
            // one and persist the promotion.
            let chosen = group
                .iter()
                .filter(|record| !record.released && record.canonical)
                .max_by_key(|record| record.last_seen)
                .or_else(|| {
                    group
                        .iter()
                        .filter(|record| !record.released)
                        .max_by_key(|record| record.last_seen)
                });
            let Some(chosen) = chosen else {
                continue;
            };
            if !chosen.canonical {
                let mut promoted = chosen.clone();
                promoted.canonical = true;
                if let Err(err) = store.remember_agent(promoted).await {
                    tracing::warn!(%err, %address, "failed to persist promoted agent record");
                }
            }
            identities.insert(address, chosen.id);
        }

        let started_at = Instant::now();
        let max_connections = cfg.max_connections;
        let admin_secret = load_or_create_admin_secret(&cfg.state_dir)?;
        let kicks = load_kicks(&cfg.data_dir)?;
        let proxies = ProxyRegistry::open(cfg.state_dir.clone())?;
        let auth = Arc::new(std::sync::RwLock::new(AuthState::from_parts(
            cfg.trust,
            cfg.token.clone(),
            cfg.pepper.clone(),
            cfg.tokens.clone(),
            cfg.proxies.clone(),
        )));

        let events = crate::events::EventStore::with_store_and_warmup(
            Arc::clone(&store),
            &known_agent_ids,
        )
        .await;

        let state = Arc::new(AppState {
            cfg,
            store: Arc::clone(&store),
            registry: Arc::new(Registry::new()),
            rooms: Arc::new(Rooms::new()),
            identities,
            identity_gate: tokio::sync::Mutex::new(()),
            connections: Arc::new(tokio::sync::Semaphore::new(max_connections)),
            auth,
            proxies: Arc::new(proxies),
            kicks,
            create_limits: DashMap::new(),
            auth_conns: DashMap::new(),
            admin_secret,
            shutdown: CancellationToken::new(),
            started_at,
            events,
        });

        tokio::spawn(net::heartbeat::run(state.clone()));
        tokio::spawn(net::retention::run(state.clone()));
        Ok(Self { state })
    }

    pub fn app(&self) -> Router {
        http::router(self.state.clone())
    }

    pub fn state(&self) -> &Arc<AppState> {
        &self.state
    }

    /// Stop background tasks. The HTTP server is stopped separately.
    pub fn shutdown(&self) {
        self.state.shutdown.cancel();
    }
}

impl Drop for Hub {
    fn drop(&mut self) {
        self.state.shutdown.cancel();
    }
}

/// Load the persistent kick block list. The file is written atomically by the
/// loopback admin endpoints.
fn load_kicks(data_dir: &std::path::Path) -> anyhow::Result<DashMap<String, ()>> {
    let kicks = DashMap::new();
    let path = data_dir.join("kicks.json");
    if let Ok(text) = std::fs::read_to_string(&path)
        && let Ok(keys) = serde_json::from_str::<Vec<String>>(&text)
    {
        for key in keys {
            kicks.insert(key, ());
        }
    }
    Ok(kicks)
}

/// Load `<data_dir>/admin.secret`, generating it on first start. The file is
/// the local operator credential used by `cmctl`; it never leaves the host.
fn load_or_create_admin_secret(data_dir: &std::path::Path) -> anyhow::Result<String> {
    use std::io::Write as _;

    let path = data_dir.join("admin.secret");
    if let Ok(text) = std::fs::read_to_string(&path) {
        let secret = text.trim();
        if !secret.is_empty() {
            return Ok(secret.to_string());
        }
    }
    std::fs::create_dir_all(data_dir)
        .with_context(|| format!("creating data dir {}", data_dir.display()))?;
    let secret = crate::auth::new_token("adm_");
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    let mut file = options
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))?;
    file.write_all(secret.as_bytes())?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    drop(file);
    crossmessage_secure_fs::secure_file(&path)
        .with_context(|| format!("securing {}", path.display()))?;
    Ok(secret)
}
