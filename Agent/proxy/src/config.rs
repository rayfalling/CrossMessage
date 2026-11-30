//! Configuration for `cm-proxy`: the `[proxy]` section and the harness
//! registry.
//!
//! The parser is deliberately strict (`deny_unknown_fields`) and validates
//! everything the launcher relies on at startup, so a bad harness entry is a
//! startup error rather than a rejected command at runtime.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use regex::Regex;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::harness::validate_placeholders;

/// Regex matching one `{name}` placeholder in a configured argv element.
pub const PLACEHOLDER_PATTERN: &str = r"\{([A-Za-z0-9_]+)\}";

/// The parsed `cm-proxy.toml`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProxyFile {
    pub proxy: ProxySection,
    #[serde(default)]
    pub harness: Vec<HarnessConfig>,
}

impl ProxyFile {
    /// Read, parse, validate, and fill in a derived machine code.
    pub fn load(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let mut file: ProxyFile =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        file.validate()
            .with_context(|| format!("validating {}", path.display()))?;
        if file.proxy.machine_code.trim().is_empty() {
            file.proxy.machine_code = derive_machine_code();
            tracing::info!(machine_code = %file.proxy.machine_code, "derived machine code");
        }
        Ok(file)
    }

    /// Validate the whole file. Split out from [`ProxyFile::load`] so tests can
    /// exercise `toml::from_str` plus validation directly.
    pub fn validate(&self) -> Result<()> {
        self.proxy.validate()?;
        ensure!(
            !self.harness.is_empty(),
            "at least one [[harness]] entry is required"
        );
        let mut names = HashSet::new();
        for harness in &self.harness {
            harness
                .validate()
                .with_context(|| format!("harness {:?}", harness.name))?;
            ensure!(
                names.insert(harness.name.as_str()),
                "duplicate harness name {:?}",
                harness.name
            );
        }
        Ok(())
    }

    /// Harness registry keyed by name, for runtime lookup.
    pub fn harness_map(&self) -> HashMap<String, HarnessConfig> {
        self.harness
            .iter()
            .map(|harness| (harness.name.clone(), harness.clone()))
            .collect()
    }
}

/// The `[proxy]` section.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProxySection {
    /// Hub base URL, for example `ws://127.0.0.1:8787`.
    pub hub: String,
    /// Proxy token (`cmp_...`). Empty is accepted in `shared`.
    #[serde(default)]
    pub token: String,
    /// Machine component advertised in `proxy_hello`.
    pub machine: String,
    /// Human-readable proxy name.
    pub name: String,
    /// Machine code bound to the proxy token. Empty derives a fingerprint.
    #[serde(default)]
    pub machine_code: String,
    /// Maximum concurrently running launches across all harnesses.
    #[serde(default = "default_max_launches")]
    pub max_launches: usize,
    /// Maximum remembered launch records (running or resumable).
    #[serde(default = "default_max_launch_records")]
    pub max_launch_records: usize,
    #[serde(default = "default_reconnect_min_ms")]
    pub reconnect_min_ms: u64,
    #[serde(default = "default_reconnect_max_ms")]
    pub reconnect_max_ms: u64,
    /// Grace period between a stop request and the forced kill.
    #[serde(default = "default_stop_grace_ms")]
    pub stop_grace_ms: u64,
    /// Directory for bounded child stdout/stderr logs. Disabled when absent.
    #[serde(default)]
    pub log_dir: Option<PathBuf>,
    /// Directory for persisted launch records. Derived from the executable
    /// location (or a platform state directory) when absent.
    #[serde(default)]
    pub state_dir: Option<PathBuf>,
    /// Upper bound on the bytes written to one launch's log file.
    #[serde(default = "default_max_log_bytes")]
    pub max_log_bytes: u64,
}

impl ProxySection {
    pub fn resolved_state_dir(&self) -> PathBuf {
        self.state_dir.clone().unwrap_or_else(default_state_dir)
    }

    fn validate(&self) -> Result<()> {
        ensure!(!self.hub.trim().is_empty(), "proxy.hub must not be empty");
        let hub = self.hub.trim().to_ascii_lowercase();
        ensure!(
            !hub.starts_with("https://") && !hub.starts_with("wss://"),
            "proxy.hub TLS is not supported by this build; terminate TLS in front of the Hub and use ws:// or http://"
        );
        validate_component("proxy.machine", &self.machine)?;
        validate_component("proxy.name", &self.name)?;
        if !self.token.is_empty() {
            ensure!(
                self.token.starts_with("cmp_"),
                "proxy.token must be a proxy token (prefix \"cmp_\") or empty in shared"
            );
            ensure!(
                !self
                    .token
                    .chars()
                    .any(|c| c.is_whitespace() || c.is_control()),
                "proxy.token must not contain whitespace or control characters"
            );
        }
        if !self.machine_code.is_empty() {
            ensure!(
                self.machine_code.chars().count() <= 128,
                "proxy.machine_code is longer than 128 characters"
            );
            ensure!(
                !self
                    .machine_code
                    .chars()
                    .any(|c| c.is_whitespace() || c.is_control() || is_format_char(c)),
                "proxy.machine_code must not contain whitespace, control, or format characters"
            );
        }
        ensure!(
            self.max_launches > 0,
            "proxy.max_launches must be greater than zero"
        );
        ensure!(
            self.max_launch_records >= self.max_launches,
            "proxy.max_launch_records must be at least proxy.max_launches"
        );
        ensure!(
            self.reconnect_min_ms > 0,
            "proxy.reconnect_min_ms must be greater than zero"
        );
        ensure!(
            self.reconnect_max_ms >= self.reconnect_min_ms,
            "proxy.reconnect_max_ms must be at least proxy.reconnect_min_ms"
        );
        ensure!(
            self.max_log_bytes > 0,
            "proxy.max_log_bytes must be greater than zero"
        );
        Ok(())
    }
}

impl fmt::Debug for ProxySection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxySection")
            .field("hub", &self.hub)
            .field("machine", &self.machine)
            .field("name", &self.name)
            .field("machine_code", &self.machine_code)
            .field(
                "token",
                &if self.token.is_empty() {
                    ""
                } else {
                    "<redacted>"
                },
            )
            .field("max_launches", &self.max_launches)
            .field("max_launch_records", &self.max_launch_records)
            .field("reconnect_min_ms", &self.reconnect_min_ms)
            .field("reconnect_max_ms", &self.reconnect_max_ms)
            .field("stop_grace_ms", &self.stop_grace_ms)
            .field("log_dir", &self.log_dir)
            .field("max_log_bytes", &self.max_log_bytes)
            .finish()
    }
}

/// How a child receives its CrossMessage configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ConfigMode {
    /// Write a per-launch `mcp.json` and pass `--mcp-config`/`--strict-mcp-config`.
    ClaudeMcpConfig,
    /// Inject the `CM_*` environment only.
    DshEnv,
}

/// One `[[harness]]` entry.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessConfig {
    pub name: String,
    /// Executed directly, never through a shell.
    pub program: String,
    #[serde(default)]
    pub argv: Vec<String>,
    /// Wake command. `{session}` substitutes into one argv element.
    #[serde(default)]
    pub resume_argv: Vec<String>,
    pub config_mode: ConfigMode,
    #[serde(default)]
    pub default_cwd: Option<PathBuf>,
    #[serde(default = "default_env_allow")]
    pub env_allow: Vec<String>,
    #[serde(default)]
    pub max_runtime_ms: Option<u64>,
    #[serde(default = "default_harness_launches")]
    pub max_launches: usize,
    /// Spawn with a PTY so Hub operator input can be injected into stdin.
    #[serde(default)]
    pub pty: bool,
    #[serde(default)]
    pub params: HashMap<String, ParamSpec>,
    /// MCP server executable written into the per-launch config
    /// (`claude-mcp-config` mode only).
    #[serde(default)]
    pub mcp_command: Option<String>,
    #[serde(default)]
    pub mcp_args: Vec<String>,
    #[serde(default = "default_mcp_server_name")]
    pub mcp_server_name: String,
}

impl HarnessConfig {
    fn validate(&self) -> Result<()> {
        validate_component("harness.name", &self.name)?;
        ensure!(
            !self.program.is_empty(),
            "harness.program must not be empty"
        );
        ensure!(
            !has_control(&self.program),
            "harness.program must not contain NUL or newline characters"
        );
        for (index, arg) in self.argv.iter().enumerate() {
            ensure!(
                !has_control(arg),
                "harness.argv[{index}] must not contain NUL or newline characters"
            );
        }
        for (index, arg) in self.resume_argv.iter().enumerate() {
            ensure!(
                !has_control(arg),
                "harness.resume_argv[{index}] must not contain NUL or newline characters"
            );
        }
        ensure!(
            self.max_launches > 0,
            "harness.max_launches must be greater than zero"
        );
        if let Some(limit) = self.max_runtime_ms {
            ensure!(
                limit > 0,
                "harness.max_runtime_ms must be greater than zero"
            );
        }
        if let Some(cwd) = &self.default_cwd {
            ensure!(
                !cwd.as_os_str().is_empty(),
                "harness.default_cwd must not be empty"
            );
        }
        let mut seen = HashSet::new();
        for key in &self.env_allow {
            ensure!(
                is_env_name(key),
                "harness.env_allow entry {key:?} is not a valid environment variable name"
            );
            ensure!(
                !key.starts_with("CM_"),
                "harness.env_allow must not list {key:?}; CM_* values are injected"
            );
            ensure!(
                seen.insert(key.as_str()),
                "duplicate env_allow entry {key:?}"
            );
        }
        for (name, spec) in &self.params {
            ensure!(
                is_placeholder_name(name),
                "harness parameter name {name:?} must match [A-Za-z0-9_]+"
            );
            ensure!(
                name != "session",
                "harness parameter name \"session\" is reserved for --resume"
            );
            if let Some(max) = spec.max_len {
                ensure!(
                    max > 0,
                    "harness.params.{name}.max_len must be greater than zero"
                );
            }
            if let Some(pattern) = &spec.pattern {
                Regex::new(pattern).with_context(|| {
                    format!("harness.params.{name}.pattern is not a valid regex")
                })?;
            }
        }
        validate_placeholders(&self.argv, &self.params, false)
            .map_err(anyhow::Error::msg)
            .context("harness.argv")?;
        validate_placeholders(&self.resume_argv, &self.params, true)
            .map_err(anyhow::Error::msg)
            .context("harness.resume_argv")?;
        match self.config_mode {
            ConfigMode::ClaudeMcpConfig => {
                let command = self
                    .mcp_command
                    .as_deref()
                    .filter(|value| !value.trim().is_empty());
                ensure!(
                    command.is_some(),
                    "harness.mcp_command is required for config_mode \"claude-mcp-config\""
                );
                ensure!(
                    !has_control(command.unwrap_or_default()),
                    "harness.mcp_command must not contain NUL or newline characters"
                );
                for (index, arg) in self.mcp_args.iter().enumerate() {
                    ensure!(
                        !has_control(arg),
                        "harness.mcp_args[{index}] must not contain NUL or newline characters"
                    );
                }
                ensure!(
                    !self.mcp_server_name.is_empty()
                        && !self.mcp_server_name.chars().any(|c| c.is_control()),
                    "harness.mcp_server_name must not be empty or contain control characters"
                );
            }
            ConfigMode::DshEnv => {}
        }
        Ok(())
    }
}

/// Parameter validation rule for one harness.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParamSpec {
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub max_len: Option<usize>,
    #[serde(default)]
    pub pattern: Option<String>,
}

fn default_max_launches() -> usize {
    4
}

fn default_max_launch_records() -> usize {
    1024
}

fn default_harness_launches() -> usize {
    4
}

fn default_reconnect_min_ms() -> u64 {
    500
}

fn default_reconnect_max_ms() -> u64 {
    30_000
}

fn default_stop_grace_ms() -> u64 {
    5_000
}

fn default_max_log_bytes() -> u64 {
    65_536
}

/// Default persistent-state directory: `config` next to the executable.
pub fn default_state_dir() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join("config")))
        .unwrap_or_else(|| PathBuf::from("config"))
}

/// Fallback when the executable directory is not writable.
pub fn platform_state_dir() -> PathBuf {
    if cfg!(windows) {
        if let Some(base) = std::env::var_os("LOCALAPPDATA") {
            return PathBuf::from(base).join("CrossMessage").join("proxy");
        }
    } else {
        if let Some(base) = std::env::var_os("XDG_STATE_HOME") {
            return PathBuf::from(base).join("crossmessage").join("proxy");
        }
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home)
                .join(".local")
                .join("state")
                .join("crossmessage")
                .join("proxy");
        }
    }
    PathBuf::from("state")
}

fn default_env_allow() -> Vec<String> {
    [
        "PATH",
        "HOME",
        "LANG",
        "TMPDIR",
        "TEMP",
        "TMP",
        "SYSTEMROOT",
        "USERPROFILE",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

fn default_mcp_server_name() -> String {
    "crossmessage".to_string()
}

/// Reject NUL, CR, and LF in configured values (program, argv elements, and
/// other config strings). Parameter values are checked separately in
/// [`crate::harness::validate_param`], which rejects NUL but allows newlines.
pub fn has_control(value: &str) -> bool {
    value.contains('\0') || value.contains('\n') || value.contains('\r')
}

pub fn is_placeholder_name(value: &str) -> bool {
    !value.is_empty() && value.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn is_env_name(value: &str) -> bool {
    let mut chars = value.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() || first == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Mirrors the Hub's address-component rules so a harness or proxy name that
/// the Hub would reject is caught at startup.
pub fn validate_component(label: &str, value: &str) -> Result<()> {
    ensure!(!value.is_empty(), "{label} must not be empty");
    ensure!(
        value.chars().count() <= 64,
        "{label} is longer than 64 characters"
    );
    ensure!(
        !value.chars().any(|c| c == '/'
            || c == '\\'
            || c.is_whitespace()
            || c.is_control()
            || is_format_char(c)),
        "{label} must not contain '/', '\\', whitespace, control, or format characters"
    );
    Ok(())
}

/// Unicode `Cf` characters (Rust's `char::is_control` only covers `Cc`).
pub fn is_format_char(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{0600}'..='\u{0605}'
            | '\u{061C}'
            | '\u{06DD}'
            | '\u{070F}'
            | '\u{0890}'..='\u{0891}'
            | '\u{08E2}'
            | '\u{180E}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{206F}'
            | '\u{FEFF}'
            | '\u{FFF9}'..='\u{FFFB}'
            | '\u{110BD}'
            | '\u{110CD}'
            | '\u{13430}'..='\u{1343F}'
            | '\u{1BCA0}'..='\u{1BCA3}'
            | '\u{1D173}'..='\u{1D17A}'
            | '\u{E0001}'
            | '\u{E0020}'..='\u{E007F}'
    )
}

/// Derive a stable machine code from the OS and machine identity available to
/// the process. Operators that need a hardware-bound value can set
/// `proxy.machine_code` explicitly.
pub fn derive_machine_code() -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"crossmessage-machine-v1\0");
    for part in [std::env::consts::OS, std::env::consts::ARCH] {
        hasher.update(part.as_bytes());
        hasher.update(b"\0");
    }
    for key in [
        "COMPUTERNAME",
        "HOSTNAME",
        "PROCESSOR_IDENTIFIER",
        "PROCESSOR_ARCHITECTURE",
    ] {
        if let Ok(value) = std::env::var(key) {
            hasher.update(key.as_bytes());
            hasher.update(b"\0");
            hasher.update(value.as_bytes());
            hasher.update(b"\0");
        }
    }
    if cfg!(target_os = "linux") {
        for path in ["/etc/machine-id", "/var/lib/dbus/machine-id"] {
            if let Ok(value) = std::fs::read_to_string(path) {
                hasher.update(value.trim().as_bytes());
                hasher.update(b"\0");
                break;
            }
        }
    }
    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_proxy() -> String {
        r#"
[proxy]
hub = "ws://127.0.0.1:8787"
token = ""
machine = "runner-01"
name = "runner"
"#
        .to_string()
    }

    fn parse(text: &str) -> ProxyFile {
        toml::from_str(text).expect("parse")
    }

    fn harness_block(name: &str, mode: &str) -> String {
        format!(
            r#"
[[harness]]
name = "{name}"
program = "claude"
argv = ["-p", "{{prompt}}"]
resume_argv = ["--resume", "{{session}}"]
config_mode = "{mode}"
default_cwd = "/srv/jobs"
mcp_command = "uv"
mcp_args = ["run", "--directory", "/opt/Agent/claude", "crossmessage-mcp"]

[harness.params.prompt]
required = true
max_len = 8192
"#
        )
    }

    #[test]
    fn parses_and_validates_a_complete_file() {
        let text = format!(
            "{}{}",
            base_proxy(),
            harness_block("claude-code", "claude-mcp-config")
        );
        let file = parse(&text);
        file.validate().expect("valid");
        let harnesses = file.harness_map();
        assert_eq!(harnesses.len(), 1);
        let harness = harnesses.get("claude-code").expect("lookup");
        assert_eq!(harness.config_mode, ConfigMode::ClaudeMcpConfig);
        assert_eq!(harness.max_launches, 4);
        assert!(harness.params.get("prompt").expect("prompt").required);
    }

    #[test]
    fn derives_machine_code_when_empty() {
        let code = derive_machine_code();
        assert_eq!(code.len(), 64);
        assert!(code.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(code, derive_machine_code(), "must be stable within a run");

        let file = parse(&format!(
            "{}{}",
            base_proxy(),
            harness_block("claude-code", "claude-mcp-config")
        ));
        file.validate().expect("valid");
        assert!(file.proxy.machine_code.is_empty());
    }

    #[test]
    fn rejects_bad_proxy_token() {
        let text = format!(
            "{}{}",
            base_proxy().replace("token = \"\"", "token = \"cm2_not-a-proxy-token\""),
            harness_block("claude-code", "claude-mcp-config")
        );
        let file = parse(&text);
        assert!(file.validate().is_err());
    }

    #[test]
    fn rejects_empty_harness_registry_and_duplicates() {
        let file = parse(&base_proxy());
        assert!(file.validate().is_err());

        let text = format!(
            "{}{}{}",
            base_proxy(),
            harness_block("dup", "claude-mcp-config"),
            harness_block("dup", "claude-mcp-config")
        );
        assert!(parse(&text).validate().is_err());
    }

    #[test]
    fn rejects_invalid_parameter_pattern_and_missing_mcp_command() {
        let bad_pattern = format!(
            "{}{}",
            base_proxy(),
            harness_block("claude-code", "claude-mcp-config")
                .replace("max_len = 8192", "max_len = 8192\npattern = \"[\"")
        );
        assert!(parse(&bad_pattern).validate().is_err());

        let no_command = format!(
            "{}{}",
            base_proxy(),
            harness_block("claude-code", "claude-mcp-config").replace("mcp_command = \"uv\"", "")
        );
        assert!(parse(&no_command).validate().is_err());
    }

    #[test]
    fn rejects_undeclared_placeholder() {
        let text = format!(
            "{}{}",
            base_proxy(),
            harness_block("claude-code", "claude-mcp-config").replace(
                "argv = [\"-p\", \"{prompt}\"]",
                "argv = [\"-p\", \"{other}\"]"
            )
        );
        assert!(parse(&text).validate().is_err());
    }

    #[test]
    fn rejects_unknown_fields() {
        let text = format!(
            "{}{}",
            base_proxy().replace("name = \"runner\"", "name = \"runner\"\nunknown = true"),
            harness_block("claude-code", "claude-mcp-config")
        );
        assert!(toml::from_str::<ProxyFile>(&text).is_err());
    }

    #[test]
    fn debug_redacts_the_proxy_token() {
        let text = base_proxy().replace("token = \"\"", "token = \"cmp_secret-value\"");
        let file = parse(&text);
        let debug = format!("{:?}", file.proxy);
        assert!(!debug.contains("cmp_secret-value"));
        assert!(debug.contains("<redacted>"));
    }

    #[test]
    fn example_config_loads_and_validates() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("cm-proxy.example.toml");
        let file = ProxyFile::load(&path).expect("example config");
        assert!(!file.proxy.machine_code.is_empty(), "machine code derived");
        let harnesses = file.harness_map();
        assert_eq!(harnesses.len(), 2);
        assert!(harnesses.contains_key("claude-code"));
        assert!(harnesses.contains_key("dsh"));
    }
}
