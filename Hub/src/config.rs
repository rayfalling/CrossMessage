//! Hub configuration: TOML file + CLI overrides + `CM_HUB_TOKEN` environment override.
//!
//! Precedence (highest wins): CLI flags > `CM_HUB_TOKEN` / env > TOML file > defaults.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, bail};
use serde::Deserialize;

use crate::auth::{AuthMode, Role};

/// Static credential declared in the TOML file. The raw credential never
/// appears here; only its HMAC-SHA-256 verifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaticCredential {
    pub address: String,
    pub role: Role,
    pub hmac_sha256: String,
    pub expires_at: Option<i64>,
}

/// Upper bounds keep `mpsc::channel`, `Semaphore::new`, and ms→i64 casts in a
/// safe range.
const MAX_BYTES: usize = 1024 * 1024 * 1024;
const MAX_COUNT: usize = 1_000_000;
const MAX_TIMEOUT_MS: u128 = 86_400_000;
const MAX_RETENTION_MS: u128 = 31_536_000_000;
const BUDGET_HEADROOM: usize = 65_536;

#[derive(Debug, Clone)]
pub struct Config {
    pub bind: SocketAddr,
    pub data_dir: PathBuf,
    pub token: String,
    pub auth_mode: AuthMode,
    pub pepper: String,
    pub enrollment: bool,
    pub static_credentials: Vec<StaticCredential>,
    pub max_message_bytes: usize,
    pub max_file_bytes: u64,
    pub hello_timeout: Duration,
    pub outbound_queue: usize,
    pub outbound_queue_bytes: usize,
    pub max_connections: usize,
    pub heartbeat_interval: Duration,
    pub heartbeat_timeout: Duration,
    pub inbox_ttl: Duration,
    pub max_inbox_per_agent: usize,
    pub room_history_max: usize,
    pub file_ttl: Duration,
    /// How long a cached `(agent_id, request_id)` send result is reusable.
    pub send_result_ttl: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:8787".parse().expect("static address is valid"),
            data_dir: PathBuf::from("Hub/data"),
            token: String::new(),
            auth_mode: AuthMode::Shared,
            pepper: String::new(),
            enrollment: false,
            static_credentials: Vec::new(),
            max_message_bytes: 1024 * 1024,
            max_file_bytes: 512 * 1024 * 1024,
            hello_timeout: Duration::from_secs(10),
            outbound_queue: 256,
            outbound_queue_bytes: 8 * 1024 * 1024,
            max_connections: 1024,
            heartbeat_interval: Duration::from_secs(15),
            heartbeat_timeout: Duration::from_secs(45),
            inbox_ttl: Duration::from_millis(604_800_000),
            max_inbox_per_agent: 10_000,
            room_history_max: 10_000,
            file_ttl: Duration::from_millis(2_592_000_000),
            send_result_ttl: Duration::from_millis(600_000),
        }
    }
}

/// CLI-level overrides. Every field is optional so that TOML/env values survive.
#[derive(Debug, Default, Clone)]
pub struct Overrides {
    pub bind: Option<String>,
    pub data_dir: Option<PathBuf>,
    pub token: Option<String>,
    pub max_message_bytes: Option<usize>,
    pub max_file_bytes: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    #[serde(default)]
    server: ServerSection,
    #[serde(default)]
    auth: AuthSection,
    #[serde(default)]
    limits: LimitsSection,
    #[serde(default)]
    heartbeat: HeartbeatSection,
    #[serde(default)]
    retention: RetentionSection,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ServerSection {
    bind: Option<String>,
    data_dir: Option<PathBuf>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthSection {
    token: Option<String>,
    mode: Option<AuthMode>,
    pepper: Option<String>,
    enrollment: Option<bool>,
    #[serde(default)]
    credentials: Vec<StaticCredentialFile>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StaticCredentialFile {
    address: String,
    role: Role,
    hmac_sha256: String,
    #[serde(default)]
    expires_at: Option<i64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct LimitsSection {
    max_message_bytes: Option<usize>,
    max_file_bytes: Option<u64>,
    hello_timeout_ms: Option<u64>,
    outbound_queue: Option<usize>,
    outbound_queue_bytes: Option<usize>,
    max_connections: Option<usize>,
    send_result_ttl_ms: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeartbeatSection {
    interval_ms: Option<u64>,
    timeout_ms: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetentionSection {
    inbox_ttl_ms: Option<u64>,
    max_inbox_per_agent: Option<usize>,
    room_history_max: Option<usize>,
    file_ttl_ms: Option<u64>,
}

impl Config {
    /// Build the effective configuration.
    pub fn load(config_path: Option<&Path>, overrides: Overrides) -> anyhow::Result<Self> {
        let mut cfg = Config::default();

        if let Some(path) = config_path {
            let text = std::fs::read_to_string(path)
                .with_context(|| format!("reading config file {}", path.display()))?;
            let file: FileConfig = toml::from_str(&text)
                .with_context(|| format!("parsing config file {}", path.display()))?;
            cfg.apply_file(file)?;
        }

        if let Ok(token) = std::env::var("CM_HUB_TOKEN")
            && !token.is_empty()
        {
            cfg.token = token;
        }

        cfg.apply_overrides(overrides)?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn apply_file(&mut self, file: FileConfig) -> anyhow::Result<()> {
        if let Some(bind) = file.server.bind {
            self.bind = bind
                .parse()
                .with_context(|| format!("invalid [server].bind {:?}", bind))?;
        }
        if let Some(dir) = file.server.data_dir {
            self.data_dir = dir;
        }
        if let Some(token) = file.auth.token {
            self.token = token;
        }
        if let Some(mode) = file.auth.mode {
            self.auth_mode = mode;
        }
        if let Some(pepper) = file.auth.pepper {
            self.pepper = pepper;
        }
        if let Some(enrollment) = file.auth.enrollment {
            self.enrollment = enrollment;
        }
        for credential in file.auth.credentials {
            self.static_credentials.push(StaticCredential {
                address: credential.address,
                role: credential.role,
                hmac_sha256: credential.hmac_sha256,
                expires_at: credential.expires_at,
            });
        }
        if let Some(v) = file.limits.max_message_bytes {
            self.max_message_bytes = v;
        }
        if let Some(v) = file.limits.max_file_bytes {
            self.max_file_bytes = v;
        }
        if let Some(v) = file.limits.hello_timeout_ms {
            self.hello_timeout = Duration::from_millis(v);
        }
        if let Some(v) = file.limits.outbound_queue {
            self.outbound_queue = v;
        }
        if let Some(v) = file.limits.outbound_queue_bytes {
            self.outbound_queue_bytes = v;
        }
        if let Some(v) = file.limits.max_connections {
            self.max_connections = v;
        }
        if let Some(v) = file.limits.send_result_ttl_ms {
            self.send_result_ttl = Duration::from_millis(v);
        }
        if let Some(v) = file.heartbeat.interval_ms {
            self.heartbeat_interval = Duration::from_millis(v);
        }
        if let Some(v) = file.heartbeat.timeout_ms {
            self.heartbeat_timeout = Duration::from_millis(v);
        }
        if let Some(v) = file.retention.inbox_ttl_ms {
            self.inbox_ttl = Duration::from_millis(v);
        }
        if let Some(v) = file.retention.max_inbox_per_agent {
            self.max_inbox_per_agent = v;
        }
        if let Some(v) = file.retention.room_history_max {
            self.room_history_max = v;
        }
        if let Some(v) = file.retention.file_ttl_ms {
            self.file_ttl = Duration::from_millis(v);
        }
        Ok(())
    }

    fn apply_overrides(&mut self, o: Overrides) -> anyhow::Result<()> {
        if let Some(bind) = o.bind {
            self.bind = bind
                .parse()
                .with_context(|| format!("invalid --bind {:?}", bind))?;
        }
        if let Some(dir) = o.data_dir {
            self.data_dir = dir;
        }
        if let Some(token) = o.token
            && !token.is_empty()
        {
            self.token = token;
        }
        if let Some(v) = o.max_message_bytes {
            self.max_message_bytes = v;
        }
        if let Some(v) = o.max_file_bytes {
            self.max_file_bytes = v;
        }
        Ok(())
    }

    /// Validate the effective configuration. Called by [`Config::load`] and by
    /// `Hub::open` so embedded callers cannot bypass it.
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.auth_mode != AuthMode::PerAgent {
            if self.token.is_empty() {
                bail!(
                    "no hub token configured (set [auth].token in the TOML file, CM_HUB_TOKEN, or --token)"
                );
            }
            if self.token.len() < 8 {
                bail!("hub token is too short; use at least 8 characters");
            }
        }
        if self.auth_mode != AuthMode::Shared && self.pepper.chars().count() < 16 {
            bail!("auth.pepper must be at least 16 characters when auth.mode is dual or per-agent");
        }
        let mut seen_addresses = std::collections::HashSet::new();
        for credential in &self.static_credentials {
            crate::protocol::validate_address(&credential.address).map_err(|message| {
                anyhow::anyhow!("invalid auth.credentials address: {message}")
            })?;
            if !seen_addresses.insert(credential.address.clone()) {
                bail!("duplicate auth.credentials address: {}", credential.address);
            }
            if !crate::auth::is_hash_hex(&credential.hmac_sha256) {
                bail!(
                    "auth.credentials hmac_sha256 for {} must be 64 lowercase hex characters",
                    credential.address
                );
            }
        }
        if self.max_message_bytes == 0 {
            bail!("max_message_bytes must be greater than zero");
        }
        if self.max_message_bytes > MAX_BYTES - BUDGET_HEADROOM {
            bail!(
                "max_message_bytes must be at most {} bytes (1 GiB minus budget headroom)",
                MAX_BYTES - BUDGET_HEADROOM
            );
        }
        if self.max_file_bytes == 0 {
            bail!("max_file_bytes must be greater than zero");
        }
        if self.max_file_bytes > MAX_BYTES as u64 {
            bail!("max_file_bytes must be at most {} bytes", MAX_BYTES);
        }
        if self.hello_timeout.is_zero() {
            bail!("limits.hello_timeout_ms must be greater than zero");
        }
        if self.hello_timeout.as_millis() > MAX_TIMEOUT_MS {
            bail!("limits.hello_timeout_ms must be at most 1 day");
        }
        if self.outbound_queue == 0 {
            bail!("outbound_queue must be greater than zero");
        }
        if self.outbound_queue > MAX_COUNT {
            bail!("outbound_queue must be at most {MAX_COUNT}");
        }
        if self.outbound_queue_bytes == 0 {
            bail!("outbound_queue_bytes must be greater than zero");
        }
        if self.outbound_queue_bytes > MAX_BYTES {
            bail!("outbound_queue_bytes must be at most {MAX_BYTES} bytes");
        }
        if self.outbound_queue_bytes < self.max_message_bytes.saturating_add(BUDGET_HEADROOM) {
            bail!(
                "outbound_queue_bytes must be at least max_message_bytes + {BUDGET_HEADROOM} (server envelope headroom)"
            );
        }
        if self.max_connections == 0 {
            bail!("max_connections must be greater than zero");
        }
        if self.max_connections > MAX_COUNT {
            bail!("max_connections must be at most {MAX_COUNT}");
        }
        if self.heartbeat_interval.is_zero() {
            bail!("heartbeat.interval_ms must be greater than zero");
        }
        if self.heartbeat_interval < Duration::from_millis(1) {
            bail!("heartbeat.interval_ms must be at least 1 ms");
        }
        if self.heartbeat_interval.as_millis() > MAX_TIMEOUT_MS {
            bail!("heartbeat.interval_ms must be at most 1 day");
        }
        if self.heartbeat_timeout <= self.heartbeat_interval {
            bail!("heartbeat.timeout_ms must be greater than heartbeat.interval_ms");
        }
        if self.heartbeat_timeout < Duration::from_millis(1) {
            bail!("heartbeat.timeout_ms must be at least 1 ms");
        }
        if self.heartbeat_timeout.as_millis() > MAX_TIMEOUT_MS {
            bail!("heartbeat.timeout_ms must be at most 1 day");
        }
        if self.inbox_ttl.is_zero() {
            bail!("retention.inbox_ttl_ms must be greater than zero");
        }
        if self.inbox_ttl.as_millis() > MAX_RETENTION_MS {
            bail!("retention.inbox_ttl_ms must be at most 365 days");
        }
        if self.max_inbox_per_agent == 0 {
            bail!("retention.max_inbox_per_agent must be greater than zero");
        }
        if self.max_inbox_per_agent > MAX_COUNT {
            bail!("retention.max_inbox_per_agent must be at most {MAX_COUNT}");
        }
        if self.room_history_max == 0 {
            bail!("retention.room_history_max must be greater than zero");
        }
        if self.room_history_max > MAX_COUNT {
            bail!("retention.room_history_max must be at most {MAX_COUNT}");
        }
        if self.file_ttl.is_zero() {
            bail!("retention.file_ttl_ms must be greater than zero");
        }
        if self.file_ttl.as_millis() > MAX_RETENTION_MS {
            bail!("retention.file_ttl_ms must be at most 365 days");
        }
        if self.send_result_ttl.is_zero() {
            bail!("limits.send_result_ttl_ms must be greater than zero");
        }
        if self.send_result_ttl.as_millis() > MAX_RETENTION_MS {
            bail!("limits.send_result_ttl_ms must be at most 365 days");
        }
        Ok(())
    }

    /// Convenience constructor used by integration tests and embedding.
    pub fn for_embedding(data_dir: PathBuf, token: impl Into<String>) -> Self {
        Self {
            data_dir,
            token: token.into(),
            ..Default::default()
        }
    }

    pub fn is_placeholder_token(&self) -> bool {
        self.token.contains("REPLACE_ME") || self.token.contains("PLACEHOLDER")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid() -> Config {
        Config {
            token: "0123456789abcdef".to_string(),
            ..Config::default()
        }
    }

    #[test]
    fn rejects_empty_token() {
        let mut cfg = valid();
        cfg.token.clear();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn rejects_zero_hello_timeout() {
        let mut cfg = valid();
        cfg.hello_timeout = Duration::ZERO;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn rejects_byte_budget_smaller_than_a_frame() {
        let mut cfg = valid();
        cfg.outbound_queue_bytes = cfg.max_message_bytes - 1;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn requires_server_envelope_headroom() {
        let mut cfg = valid();
        cfg.outbound_queue_bytes = cfg.max_message_bytes + BUDGET_HEADROOM - 1;
        assert!(cfg.validate().is_err());

        let mut cfg = valid();
        cfg.outbound_queue_bytes = cfg.max_message_bytes + BUDGET_HEADROOM;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn rejects_extreme_values() {
        let mut cfg = valid();
        cfg.max_message_bytes = MAX_BYTES;
        assert!(cfg.validate().is_err());

        let mut cfg = valid();
        cfg.outbound_queue = MAX_COUNT + 1;
        assert!(cfg.validate().is_err());

        let mut cfg = valid();
        cfg.max_connections = MAX_COUNT + 1;
        assert!(cfg.validate().is_err());

        let mut cfg = valid();
        cfg.inbox_ttl = Duration::from_millis(MAX_RETENTION_MS as u64 + 1);
        assert!(cfg.validate().is_err());

        let mut cfg = valid();
        cfg.max_file_bytes = MAX_BYTES as u64 + 1;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn accepts_defaults_with_a_token() {
        assert!(valid().validate().is_ok());
    }
}
