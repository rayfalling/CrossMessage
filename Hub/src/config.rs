//! Hub configuration: TOML file + CLI overrides + `CM_HUB_TOKEN` environment override.
//!
//! Precedence (highest wins): CLI flags > `CM_HUB_TOKEN` / env > TOML file > defaults.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, bail};
use serde::Deserialize;

use crate::auth::{ProxyRecord, TokenRecord, Trust};

/// Upper bounds keep `mpsc::channel`, `Semaphore::new`, and ms→i64 casts in a
/// safe range.
const MAX_BYTES: usize = 1024 * 1024 * 1024;
const MAX_COUNT: usize = 1_000_000;
const MAX_TIMEOUT_MS: u128 = 86_400_000;
const MAX_RETENTION_MS: u128 = 31_536_000_000;
const BUDGET_HEADROOM: usize = 65_536;

/// Persistent operator state lives next to the executable by default, in a
/// `config` subdirectory.
pub fn default_state_dir() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join("config")))
        .unwrap_or_else(|| PathBuf::from("config"))
}

#[derive(Debug, Clone)]
pub struct Config {
    pub bind: SocketAddr,
    pub data_dir: PathBuf,
    /// Directory for persistent operator state (launch records, admin secret).
    pub state_dir: PathBuf,
    /// Source configuration file, used by the loopback reload endpoint.
    pub config_path: Option<PathBuf>,
    /// Trust policy: `shared` or `credential`.
    pub trust: Trust,
    /// The global token in `shared` mode.
    pub token: String,
    /// Server-side pepper for token and session verifiers.
    pub pepper: String,
    /// Role tokens in `credential` mode.
    pub tokens: Vec<TokenRecord>,
    /// Proxy tokens in `credential` mode.
    pub proxies: Vec<ProxyRecord>,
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
    /// Minimum interval between automatic creates from one token identity.
    pub create_rate_limit: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:8787".parse().expect("static address is valid"),
            data_dir: PathBuf::from("Hub/data"),
            state_dir: default_state_dir(),
            config_path: None,
            trust: Trust::Shared,
            token: String::new(),
            pepper: String::new(),
            tokens: Vec::new(),
            proxies: Vec::new(),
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
            create_rate_limit: Duration::from_millis(300_000),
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
    state_dir: Option<PathBuf>,
}

/// Accepts the current `trust` key and the legacy `mode` key so an old config
/// does not fail to parse during migration. `credentials`/`enrollment` from the
/// 2026-11-29 draft are ignored; use `cmctl token issue` instead.
#[derive(Debug, Default, Deserialize)]
struct AuthSection {
    trust: Option<Trust>,
    mode: Option<String>,
    token: Option<String>,
    pepper: Option<String>,
    #[serde(default)]
    tokens: Vec<TokenRecord>,
    #[serde(default)]
    proxies: Vec<ProxyRecord>,
    #[serde(default)]
    enrollment: Option<bool>,
    #[serde(default)]
    credentials: Vec<serde_json::Value>,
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
    create_rate_limit_ms: Option<u64>,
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
            cfg.config_path = Some(path.to_path_buf());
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
        if let Some(dir) = file.server.state_dir {
            self.state_dir = dir;
        }
        if let Some(trust) = file.auth.trust {
            self.trust = trust;
        } else if let Some(mode) = file.auth.mode {
            self.trust = match mode.as_str() {
                "shared" => Trust::Shared,
                "dual" | "per-agent" => Trust::Credential,
                other => bail!(
                    "unknown legacy [auth].mode {other:?}; use trust = \"shared\" or \"credential\""
                ),
            };
        }
        if let Some(token) = file.auth.token {
            self.token = token;
        }
        if let Some(pepper) = file.auth.pepper {
            self.pepper = pepper;
        }
        self.tokens.extend(file.auth.tokens);
        self.proxies.extend(file.auth.proxies);
        if file.auth.enrollment == Some(true) || !file.auth.credentials.is_empty() {
            tracing::warn!(
                "ignoring [auth].enrollment/credentials from the 2026-11-29 draft; use cmctl token issue"
            );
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
        if let Some(v) = file.limits.create_rate_limit_ms {
            self.create_rate_limit = Duration::from_millis(v);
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
        match self.trust {
            Trust::Shared => {
                if self.token.is_empty() {
                    bail!(
                        "no hub token configured (set [auth].token in the TOML file, CM_HUB_TOKEN, or --token)"
                    );
                }
                if self.token.len() < 8 {
                    bail!("hub token is too short; use at least 8 characters");
                }
            }
            Trust::Credential => {
                if self.pepper.chars().count() < 16 {
                    bail!("auth.pepper must be at least 16 characters when trust = \"credential\"");
                }
            }
        }
        let mut seen_tokens = std::collections::HashSet::new();
        for token in &self.tokens {
            if !seen_tokens.insert(token.id) {
                bail!("duplicate auth.tokens id: {}", token.id);
            }
            if !crate::auth::is_hash_hex(&token.hmac_sha256) {
                bail!(
                    "auth.tokens hmac_sha256 for {} must be 64 lowercase hex characters",
                    token.id
                );
            }
        }
        let mut seen_proxies = std::collections::HashSet::new();
        for proxy in &self.proxies {
            if !seen_proxies.insert(proxy.id) {
                bail!("duplicate auth.proxies id: {}", proxy.id);
            }
            if proxy.machine.trim().is_empty() || proxy.machine_code.trim().is_empty() {
                bail!("auth.proxies {} needs machine and machine_code", proxy.id);
            }
            if !crate::auth::is_hash_hex(&proxy.hmac_sha256) {
                bail!(
                    "auth.proxies hmac_sha256 for {} must be 64 lowercase hex characters",
                    proxy.id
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
        let state_dir = data_dir.join("config");
        Self {
            data_dir,
            state_dir,
            token: token.into(),
            ..Default::default()
        }
    }

    /// Convenience constructor for credential-mode tests.
    pub fn for_credential_embedding(
        data_dir: PathBuf,
        pepper: impl Into<String>,
        tokens: Vec<TokenRecord>,
    ) -> Self {
        let state_dir = data_dir.join("config");
        Self {
            data_dir,
            state_dir,
            trust: Trust::Credential,
            pepper: pepper.into(),
            tokens,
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
    fn credential_mode_requires_a_pepper() {
        let cfg = Config {
            trust: Trust::Credential,
            token: String::new(),
            ..Config::default()
        };
        assert!(cfg.validate().is_err());
        let cfg = Config {
            pepper: "0123456789abcdef".to_string(),
            ..cfg
        };
        assert!(cfg.validate().is_ok());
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
