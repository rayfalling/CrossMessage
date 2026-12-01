//! Machine proxies (`cm-proxy`) and per-launch records for the v2 revision.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Mutex as StdMutex;

use axum::extract::ws::Message;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Control-plane capabilities advertised by a proxy.
pub const PROXY_FEATURES: &[&str] = &["create", "wake", "stop", "mcp_config"];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HarnessInfo {
    pub name: String,
    #[serde(default)]
    pub headless: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyResultStatus {
    Accepted,
    Rejected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Lifecycle {
    Accepted,
    Starting,
    Running,
    Exited,
    Failed,
    Stopped,
    Unreachable,
}

impl Lifecycle {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Lifecycle::Exited | Lifecycle::Failed | Lifecycle::Stopped | Lifecycle::Unreachable
        )
    }
}

/// Frames sent by `cm-proxy` on `/ws/proxy`.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ProxyClientFrame {
    ProxyHello {
        protocol: u8,
        machine: String,
        name: String,
        machine_code: String,
        #[serde(default)]
        token: String,
        #[serde(default)]
        harnesses: Vec<HarnessInfo>,
    },
    ProxyResult {
        request_id: Uuid,
        status: ProxyResultStatus,
        #[serde(default)]
        launch_id: Option<Uuid>,
        #[serde(default)]
        code: Option<String>,
        #[serde(default)]
        message: Option<String>,
    },
    ProxyEvent {
        launch_id: Uuid,
        state: Lifecycle,
        #[serde(default)]
        pid: Option<u32>,
        #[serde(default)]
        exit_code: Option<i32>,
        #[serde(default)]
        message: Option<String>,
        #[serde(default)]
        started_at: Option<i64>,
    },
}

/// Frames sent by the Hub on `/ws/proxy`.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum HubProxyFrame {
    ProxyWelcome {
        proxy_id: Uuid,
        features: Vec<String>,
    },
    ProxyCmd {
        request_id: Uuid,
        command: String,
        launch_id: Uuid,
        #[serde(skip_serializing_if = "Option::is_none")]
        harness: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        template: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        prompt: Option<String>,
        #[serde(default)]
        params: HashMap<String, String>,
        #[serde(default)]
        rooms: Vec<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        room: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        token: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        session_secret: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        session: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        agent: Option<serde_json::Value>,
        #[serde(skip_serializing_if = "Option::is_none")]
        text: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub struct ProxyConnection {
    pub conn_id: Uuid,
    pub proxy_id: Uuid,
    pub machine: String,
    pub name: String,
    pub machine_code: String,
    pub harnesses: Vec<String>,
    pub tx: mpsc::Sender<Message>,
    pub cancel: CancellationToken,
}

impl ProxyConnection {
    pub fn supports(&self, harness: &str) -> bool {
        self.harnesses.iter().any(|name| name == harness)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LaunchRecord {
    pub launch_id: Uuid,
    pub proxy_id: Uuid,
    pub agent_id: Option<Uuid>,
    pub machine: String,
    pub harness: String,
    pub name: String,
    pub cwd: String,
    pub room: Option<String>,
    pub rooms: Vec<String>,
    /// HMAC of the Hub-issued child token; the raw value only ever reaches the
    /// proxy and the child's generated configuration.
    pub token_hash: String,
    pub session_secret: String,
    pub session: Option<String>,
    pub created_at: i64,
    pub state: Lifecycle,
}

impl LaunchRecord {
    /// A launch record for the CLI: never expose the session secret.
    pub fn public_json(&self) -> serde_json::Value {
        let mut value = serde_json::to_value(self).unwrap_or(serde_json::Value::Null);
        if let Some(object) = value.as_object_mut() {
            object.remove("session_secret");
        }
        value
    }
}

pub struct ProxyRegistry {
    connections: DashMap<Uuid, ProxyConnection>,
    launches: DashMap<Uuid, LaunchRecord>,
    /// Persistent launch file (`<state_dir>/launches.json`), when enabled.
    state_path: Option<PathBuf>,
    persist_lock: StdMutex<()>,
}

/// Terminal launches older than this are dropped on load/save.
const TERMINAL_LAUNCH_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// `(wakeable, host address)` for lookup. A launch is wakeable while it has a
/// recorded session and its proxy is online.
pub fn wake_metadata(registry: &ProxyRegistry, agent_id: Uuid) -> (bool, Option<String>) {
    let Some(launch) = registry.launch_for_agent(agent_id) else {
        return (false, None);
    };
    if launch.session.is_none() {
        return (false, None);
    }
    match registry.get_proxy(launch.proxy_id) {
        Some(proxy) => (
            true,
            Some(format!("{}/proxy/{}", proxy.machine, proxy.name)),
        ),
        None => (false, None),
    }
}

impl Default for ProxyRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ProxyRegistry {
    pub fn new() -> Self {
        Self {
            connections: DashMap::new(),
            launches: DashMap::new(),
            state_path: None,
            persist_lock: StdMutex::new(()),
        }
    }

    /// Open the registry and restore persisted launches from
    /// `<state_dir>/launches.json`.
    pub fn open(state_dir: PathBuf) -> anyhow::Result<Self> {
        std::fs::create_dir_all(&state_dir)
            .map_err(|err| anyhow::anyhow!("creating state dir {}: {err}", state_dir.display()))?;
        let state_path = state_dir.join("launches.json");
        let registry = Self {
            connections: DashMap::new(),
            launches: DashMap::new(),
            state_path: Some(state_path.clone()),
            persist_lock: StdMutex::new(()),
        };
        if let Ok(bytes) = std::fs::read(&state_path) {
            match serde_json::from_slice::<Vec<LaunchRecord>>(&bytes) {
                Ok(records) => {
                    let now = crate::util::now_ms();
                    for record in records {
                        if !record.state.is_terminal()
                            || now - record.created_at < TERMINAL_LAUNCH_TTL_MS
                        {
                            registry.launches.insert(record.launch_id, record);
                        }
                    }
                }
                Err(err) => {
                    tracing::error!(
                        %err,
                        path = %state_path.display(),
                        "failed to parse persisted launches; starting empty"
                    );
                }
            }
        }
        Ok(registry)
    }

    fn persist(&self) {
        let Some(path) = &self.state_path else {
            return;
        };
        let Ok(_guard) = self.persist_lock.lock() else {
            return;
        };
        let launches: Vec<LaunchRecord> = self.launches.iter().map(|entry| entry.clone()).collect();
        let Ok(bytes) = serde_json::to_vec_pretty(&launches) else {
            return;
        };
        let tmp = path.with_extension("json.tmp");
        let result = (|| -> std::io::Result<()> {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(&tmp, &bytes)?;
            crossmessage_secure_fs::secure_file(&tmp)?;
            std::fs::rename(&tmp, path)?;
            Ok(())
        })();
        if let Err(err) = result {
            tracing::warn!(%err, path = %path.display(), "failed to persist launches");
        }
    }

    pub fn insert_proxy(&self, connection: ProxyConnection) {
        // A machine has one logical proxy. A reconnect (or a shared-mode
        // registration, which gets a fresh proxy id) takes over the previous
        // connection and keeps existing launches routable.
        let machine = connection.machine.clone();
        let previous: Vec<Uuid> = self
            .connections
            .iter()
            .filter(|entry| entry.machine == machine)
            .map(|entry| entry.proxy_id)
            .collect();
        for proxy_id in previous {
            if let Some((_, old)) = self.connections.remove(&proxy_id) {
                old.cancel.cancel();
            }
        }
        for mut launch in self.launches.iter_mut() {
            if launch.machine == machine {
                launch.proxy_id = connection.proxy_id;
            }
        }
        self.connections.insert(connection.proxy_id, connection);
        self.persist();
    }

    /// Remove a proxy only if the disconnecting connection still owns the
    /// registry entry. Its launches become unreachable.
    pub fn remove_proxy(&self, proxy_id: Uuid, conn_id: Uuid) -> bool {
        let removed = self
            .connections
            .remove_if(&proxy_id, |_, connection| connection.conn_id == conn_id)
            .is_some();
        if removed {
            for mut launch in self.launches.iter_mut() {
                if launch.proxy_id == proxy_id
                    && matches!(
                        launch.state,
                        Lifecycle::Accepted | Lifecycle::Starting | Lifecycle::Running
                    )
                {
                    launch.state = Lifecycle::Unreachable;
                }
            }
        }
        if removed {
            self.persist();
        }
        removed
    }

    pub fn get_proxy(&self, proxy_id: Uuid) -> Option<ProxyConnection> {
        self.connections.get(&proxy_id).map(|entry| entry.clone())
    }

    pub fn find_by_machine(&self, machine: &str) -> Option<ProxyConnection> {
        self.connections
            .iter()
            .find(|entry| entry.machine == machine)
            .map(|entry| entry.value().clone())
    }

    pub fn send(&self, proxy_id: Uuid, frame: &HubProxyFrame) -> bool {
        let Some(connection) = self.get_proxy(proxy_id) else {
            return false;
        };
        let Ok(text) = serde_json::to_string(frame) else {
            return false;
        };
        connection.tx.try_send(Message::Text(text.into())).is_ok()
    }

    pub fn insert_launch(&self, launch: LaunchRecord) {
        self.launches.insert(launch.launch_id, launch);
        self.persist();
    }

    pub fn get_launch(&self, launch_id: Uuid) -> Option<LaunchRecord> {
        self.launches.get(&launch_id).map(|entry| entry.clone())
    }

    pub fn remove_launch(&self, launch_id: Uuid) -> Option<LaunchRecord> {
        let removed = self.launches.remove(&launch_id).map(|(_, launch)| launch);
        if removed.is_some() {
            self.persist();
        }
        removed
    }

    /// Drop every launch owned by an agent (used by release).
    pub fn remove_launches_for_agent(&self, agent_id: Uuid) {
        let ids: Vec<Uuid> = self
            .launches
            .iter()
            .filter(|entry| entry.agent_id == Some(agent_id))
            .map(|entry| entry.launch_id)
            .collect();
        for id in ids {
            self.launches.remove(&id);
        }
        self.persist();
    }

    pub fn update_launch_state(&self, launch_id: Uuid, state: Lifecycle) {
        if let Some(mut launch) = self.launches.get_mut(&launch_id) {
            launch.state = state;
            drop(launch);
            self.persist();
        }
    }

    /// Keep the launch metadata aligned with a rename/move of its agent.
    pub fn update_launch_identity(&self, agent_id: Uuid, machine: &str, harness: &str, name: &str) {
        for mut launch in self.launches.iter_mut() {
            if launch.agent_id == Some(agent_id) {
                launch.machine = machine.to_string();
                launch.harness = harness.to_string();
                launch.name = name.to_string();
            }
        }
        self.persist();
    }

    pub fn update_launch_token(&self, launch_id: Uuid, token_hash: String) -> bool {
        if let Some(mut launch) = self.launches.get_mut(&launch_id) {
            launch.token_hash = token_hash;
            drop(launch);
            self.persist();
            true
        } else {
            false
        }
    }

    pub fn launch_for_agent(&self, agent_id: Uuid) -> Option<LaunchRecord> {
        self.launches
            .iter()
            .filter(|entry| entry.agent_id == Some(agent_id))
            .max_by_key(|entry| entry.created_at)
            .map(|entry| entry.value().clone())
    }

    /// Link a child hello to its launch by token verifier. Returns true when a
    /// pending launch was claimed. The child's session reference is recorded so
    /// a later wake can resume it.
    pub fn link_token(&self, token_hash: &str, agent_id: Uuid, session: Option<&str>) -> bool {
        let mut claimed = false;
        for mut launch in self.launches.iter_mut() {
            if launch.agent_id.is_none() && launch.token_hash == token_hash {
                launch.agent_id = Some(agent_id);
                if launch.session.is_none() {
                    launch.session = session.map(str::to_string);
                }
                claimed = true;
                break;
            }
        }
        if claimed {
            self.persist();
        }
        claimed
    }

    /// Rebind an existing launch record from a superseded agent id to a newly
    /// registered agent id (e.g. after `/clear` session rotation).
    pub fn relink_token(
        &self,
        token_hash: &str,
        old_agent_id: Uuid,
        new_agent_id: Uuid,
        session: Option<&str>,
    ) -> bool {
        let mut updated = false;
        for mut launch in self.launches.iter_mut() {
            if launch.token_hash == token_hash && launch.agent_id == Some(old_agent_id) {
                launch.agent_id = Some(new_agent_id);
                if let Some(sess) = session {
                    launch.session = Some(sess.to_string());
                }
                updated = true;
                break;
            }
        }
        if updated {
            self.persist();
        }
        updated
    }

    pub fn launch_for_token_hash(&self, token_hash: &str) -> Option<LaunchRecord> {
        self.launches
            .iter()
            .find(|entry| entry.token_hash == token_hash)
            .map(|entry| entry.value().clone())
    }

    pub fn launches(&self) -> Vec<LaunchRecord> {
        self.launches.iter().map(|entry| entry.clone()).collect()
    }

    pub fn connections(&self) -> Vec<ProxyConnection> {
        self.connections
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn launch(id: Uuid) -> LaunchRecord {
        LaunchRecord {
            launch_id: id,
            proxy_id: Uuid::now_v7(),
            agent_id: Some(Uuid::now_v7()),
            machine: "m1".to_string(),
            harness: "claude-code".to_string(),
            name: "job".to_string(),
            cwd: "/tmp/job".to_string(),
            room: None,
            rooms: Vec::new(),
            token_hash: "a".repeat(64),
            session_secret: "secret".to_string(),
            session: Some("session-1".to_string()),
            created_at: crate::util::now_ms(),
            state: Lifecycle::Stopped,
        }
    }

    #[test]
    fn launches_survive_a_registry_reopen() {
        let dir = tempfile::tempdir().expect("temp dir");
        let id = Uuid::now_v7();
        {
            let registry = ProxyRegistry::open(dir.path().to_path_buf()).expect("open");
            registry.insert_launch(launch(id));
        }
        let registry = ProxyRegistry::open(dir.path().to_path_buf()).expect("reopen");
        let restored = registry.get_launch(id).expect("restored launch");
        assert_eq!(restored.session.as_deref(), Some("session-1"));
        let public = restored.public_json();
        assert!(public.get("session_secret").is_none());
    }
}
