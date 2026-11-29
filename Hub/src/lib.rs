//! CrossMessage hub library.
//!
//! The hub is a single-process axum server that exposes a WebSocket control
//! plane plus a small HTTP file-transfer API. See `protocol/v1.md` at the
//! repository root for the wire protocol.

pub mod auth;
pub mod config;
pub mod error;
pub mod files;
pub mod host;
pub mod http;
pub mod net;
pub mod protocol;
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

use crate::auth::CredentialRecord;
use crate::config::Config;
use crate::host::{HostConnection, LaunchRecord};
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
    /// Online remote-host daemons and their launch templates.
    pub hosts: DashMap<Uuid, HostConnection>,
    /// Launch records, keyed by launch id.
    pub launches: DashMap<Uuid, LaunchRecord>,
    pub shutdown: CancellationToken,
    pub started_at: Instant,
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

        // Seed statically configured credentials. Existing verifiers keep their
        // bound agent id/address (rename is metadata); only role/expiry are
        // refreshed from the file.
        for declared in &cfg.static_credentials {
            let existing = store
                .credential_by_hash(&declared.hmac_sha256)
                .await
                .with_context(|| "loading static credential")?;
            let record = match existing {
                Some(mut record) => {
                    record.role = declared.role;
                    record.expires_at = declared.expires_at;
                    record
                }
                None => CredentialRecord {
                    hash: declared.hmac_sha256.clone(),
                    agent_id: None,
                    address: Some(declared.address.clone()),
                    role: declared.role,
                    created_at: crate::util::now_ms(),
                    expires_at: declared.expires_at,
                    revoked: false,
                },
            };
            if let Err(err) = store.upsert_credential(record).await {
                tracing::warn!(%err, address = %declared.address, "failed to seed static credential");
            }
        }

        let mut by_address: HashMap<String, Vec<AgentRecord>> = HashMap::new();
        for record in store.all_agent_records().await? {
            by_address
                .entry(record.address.clone())
                .or_default()
                .push(record);
        }

        let identities = DashMap::new();
        for (address, group) in by_address {
            // Prefer a canonical record with the newest activity. If only
            // non-canonical records exist (legacy data), promote the newest
            // one and persist the promotion.
            let chosen = group
                .iter()
                .filter(|record| record.canonical)
                .max_by_key(|record| record.last_seen)
                .or_else(|| group.iter().max_by_key(|record| record.last_seen));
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
        let state = Arc::new(AppState {
            cfg,
            store,
            registry: Arc::new(Registry::new()),
            rooms: Arc::new(Rooms::new()),
            identities,
            identity_gate: tokio::sync::Mutex::new(()),
            connections: Arc::new(tokio::sync::Semaphore::new(max_connections)),
            hosts: DashMap::new(),
            launches: DashMap::new(),
            shutdown: CancellationToken::new(),
            started_at,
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
