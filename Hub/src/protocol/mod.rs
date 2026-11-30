//! Wire protocol types for CrossMessage v1.
//!
//! The HTTP/WebSocket layer lives in [`crate::net`]; this module is purely
//! data types plus validation, so it can be reused by adapters and tests.

pub mod codec;
pub mod envelope;

use std::collections::HashMap;

use serde::{Deserialize, Deserializer, Serialize};
use uuid::Uuid;

use crate::auth::Role;

pub use codec::{Codec, WireFrame};
pub use envelope::{
    AgentInfo, AgentStatus, AgentSummary, Body, Envelope, FileBody, IncomingMessage, MsgKind,
    RoomAck, TextBody, To,
};

/// Protocol version understood by this hub (v1 compatibility).
pub const PROTOCOL_VERSION: u8 = 1;

/// Highest protocol version understood by this hub.
pub const PROTOCOL_VERSION_V2: u8 = 2;

/// Features advertised in a v2 `welcome`.
pub const V2_FEATURES: &[&str] = &[
    "rename",
    "lookup",
    "wake",
    "send_result",
    "msgpack",
    "rooms_autojoin",
    "session_binding",
    "proxy",
];

pub fn v2_features() -> Vec<String> {
    V2_FEATURES
        .iter()
        .map(|feature| feature.to_string())
        .collect()
}

/// First client frame. Always JSON, regardless of the negotiated codec.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    pub protocol: u8,
    /// v1 shared token. Missing, null, or empty is reported as `unauthorized`,
    /// not `invalid_frame`.
    #[serde(default, deserialize_with = "deserialize_token")]
    pub token: String,
    /// v2 per-agent credential (legacy field; ignored by the revision).
    #[serde(default)]
    pub credential: String,
    /// v2 revision: optional requested role. The Hub never upgrades.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_role: Option<Role>,
    #[serde(default)]
    pub codecs: Vec<String>,
    pub agent: AgentInfo,
    /// Present only for a remote-host daemon (v2).
    #[serde(default)]
    pub host: Option<HostRegistration>,
}

/// A launch template advertised by `cm-host`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostTemplate {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub headless: bool,
    #[serde(default)]
    pub rooms: Vec<String>,
    /// Machine/harness used for the child agent identity.
    pub machine: String,
    pub harness: String,
    /// Short-name pattern; `{launch_id}` is replaced. Defaults to
    /// `<template>-<launch_id[..8]>`.
    #[serde(default)]
    pub agent_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostRegistration {
    pub templates: Vec<HostTemplate>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostCommand {
    Launch,
    Stop,
    Wake,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostResultStatus {
    Accepted,
    Rejected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaunchState {
    Accepted,
    Starting,
    Running,
    Exited,
    Failed,
    Stopped,
    Unreachable,
}

fn deserialize_token<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RoomAction {
    Join,
    Leave,
    List,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RoomResponseAction {
    Joined,
    Left,
    List,
}

/// Client -> hub frames.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ClientFrame {
    Hello(Hello),
    Send {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        msg: IncomingMessage,
    },
    Ack {
        #[serde(default)]
        ids: Vec<Uuid>,
        #[serde(default)]
        rooms: Vec<RoomAck>,
    },
    Room {
        action: RoomAction,
        name: String,
    },
    Status {
        status: AgentStatus,
    },
    Ping {
        ts: i64,
    },
    Rename {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        name: String,
    },
    Lookup {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        machine: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        harness: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<i64>,
    },
    HostResult {
        request_id: Uuid,
        status: HostResultStatus,
        #[serde(default)]
        launch_id: Option<Uuid>,
        #[serde(default)]
        code: Option<String>,
        #[serde(default)]
        message: Option<String>,
    },
    HostEvent {
        launch_id: Uuid,
        state: LaunchState,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RenameStatus {
    Renamed,
    Rejected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SendStatus {
    Accepted,
    Rejected,
}

/// One registered agent returned by lookup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LookupMatch {
    pub id: Uuid,
    pub address: String,
    pub machine: String,
    pub harness: String,
    pub name: String,
    /// Effective role (v2 revision).
    #[serde(default)]
    pub role: Role,
    pub online: bool,
    pub wakeable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    pub last_seen: i64,
}

/// Hub -> client frames.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ServerFrame {
    Welcome {
        agent_id: Uuid,
        protocol: u8,
        codec: Codec,
        /// Effective role of this session (v2 revision).
        #[serde(default)]
        role: Role,
        /// Accepted v2 capabilities.
        #[serde(default)]
        features: Vec<String>,
        /// One-time binding secret for a headless session without a session id.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_secret: Option<String>,
        agents: Vec<AgentSummary>,
        pending: u64,
    },
    Msg {
        msg: Envelope,
    },
    Ack {
        ids: Vec<Uuid>,
        rooms: Vec<RoomAck>,
    },
    Presence {
        agents: Vec<AgentSummary>,
    },
    Room {
        action: RoomResponseAction,
        name: String,
        members: Vec<String>,
    },
    Pong {
        ts: i64,
    },
    RenameResult {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        status: RenameStatus,
        changed: bool,
        agent_id: Uuid,
        address: String,
        previous_address: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<crate::error::ErrorCode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    LookupResult {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        truncated: bool,
        matches: Vec<LookupMatch>,
    },
    SendResult {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        status: SendStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        envelope_id: Option<Uuid>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seq: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        to: Option<To>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<crate::error::ErrorCode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    HostCmd {
        request_id: Uuid,
        command: HostCommand,
        launch_id: Uuid,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        template: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        room: Option<String>,
        #[serde(default)]
        params: HashMap<String, String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<AgentInfo>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        credential: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<String>,
    },
    Error {
        code: crate::error::ErrorCode,
        message: String,
    },
}

/// Reject agent addresses that could confuse routing or logs.
pub fn validate_agent_info(info: &AgentInfo) -> Result<(), String> {
    validate_component("agent.machine", &info.machine)?;
    validate_component("agent.harness", &info.harness)?;
    validate_component("agent.name", &info.name)?;
    if info
        .cwd
        .as_deref()
        .is_some_and(|c| c.chars().count() > 1024)
    {
        return Err("agent.cwd is longer than 1024 characters".to_string());
    }
    if info.ip.as_deref().is_some_and(|ip| ip.chars().count() > 64) {
        return Err("agent.ip is longer than 64 characters".to_string());
    }
    Ok(())
}

/// Validate a full routing address `machine/harness/name`. Used for
/// `to.agent.name`; short names are not accepted there.
pub fn validate_address(value: &str) -> Result<(), String> {
    let count = value.chars().count();
    if count == 0 || count > 200 {
        return Err("agent address must be 1..=200 characters".to_string());
    }
    let parts: Vec<&str> = value.split('/').collect();
    if parts.len() != 3 {
        return Err("agent address must be machine/harness/name (3 segments)".to_string());
    }
    validate_component("agent address machine", parts[0])?;
    validate_component("agent address harness", parts[1])?;
    validate_component("agent address name", parts[2])?;
    Ok(())
}

fn validate_component(label: &str, value: &str) -> Result<(), String> {
    if value.is_empty() {
        return Err(format!("{label} must not be empty"));
    }
    if value.chars().count() > 64 {
        return Err(format!("{label} is longer than 64 characters"));
    }
    if value
        .chars()
        .any(|c| c == '/' || c == '\\' || c.is_whitespace() || c.is_control() || is_format_char(c))
    {
        return Err(format!(
            "{label} must not contain '/', '\\', whitespace, control, or format characters"
        ));
    }
    Ok(())
}

/// Unicode `Cf` (format) code points. Rust's `char::is_control` covers `Cc`
/// only; these are rejected explicitly.
fn is_format_char(c: char) -> bool {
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

/// Room names are used in filesystem paths (`logs/rooms/<room>-<hash8>.jsonl`),
/// so the accepted character set is intentionally narrow and Windows-hostile
/// names are rejected.
pub fn validate_room_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("room name must not be empty".to_string());
    }
    if name.chars().count() > 128 {
        return Err("room name is longer than 128 characters".to_string());
    }
    if name.trim() != name {
        return Err("room name must not have leading or trailing whitespace".to_string());
    }
    if name == "." || name == ".." {
        return Err("room name must not be '.' or '..'".to_string());
    }
    if name.ends_with('.') {
        return Err("room name must not end with '.'".to_string());
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err(
            "room name may only contain ASCII letters, digits, '-', '_', and '.'".to_string(),
        );
    }
    let stem = name
        .to_ascii_uppercase()
        .split('.')
        .next()
        .unwrap_or_default()
        .to_string();
    if is_windows_reserved_name(&stem) {
        return Err(format!("room name {name:?} is a reserved device name"));
    }
    Ok(())
}

fn is_windows_reserved_name(stem: &str) -> bool {
    if matches!(stem, "CON" | "PRN" | "AUX" | "NUL") {
        return true;
    }
    let bytes = stem.as_bytes();
    if bytes.len() == 4 && (stem.starts_with("COM") || stem.starts_with("LPT")) {
        return (b'1'..=b'9').contains(&bytes[3]);
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_names_are_restricted() {
        for ok in ["build", "build-77", "a.b_c-d", "A1", ".hidden", "com0"] {
            assert!(validate_room_name(ok).is_ok(), "{ok} should be accepted");
        }
        for bad in [
            "", ".", "..", "build.", " build", "build ", "a:b", "a/b", "a\\b", "a b", "café",
            "CON", "con", "con.txt", "PRN", "AUX", "NUL", "COM1", "com9.txt", "LPT1",
        ] {
            assert!(
                validate_room_name(bad).is_err(),
                "{bad:?} should be rejected"
            );
        }
        let long = "a".repeat(129);
        assert!(validate_room_name(&long).is_err());
    }

    #[test]
    fn addresses_require_three_well_formed_components() {
        assert!(validate_address("m1/cc/bob").is_ok());
        assert!(validate_address("机器/claude-code/builder").is_ok());
        for bad in [
            "",
            "bob",
            "m1/cc",
            "m1/cc/bob/extra",
            "m1//bob",
            "m1/cc/",
            "m1/cc/bo b",
            "m1/cc/bo\u{200B}b",
            "m1/cc/bo\u{00AD}b",
        ] {
            assert!(validate_address(bad).is_err(), "{bad:?} should be rejected");
        }
        let long = format!("m1/cc/{}", "a".repeat(65));
        assert!(validate_address(&long).is_err());
    }

    #[test]
    fn format_characters_are_rejected_in_agent_components() {
        let mut info = AgentInfo {
            machine: "m1".to_string(),
            harness: "cc".to_string(),
            name: "bob".to_string(),
            id: None,
            rooms: Vec::new(),
            session: None,
            session_secret: None,
            cwd: None,
            ip: None,
            port: None,
            caps: Vec::new(),
        };
        assert!(validate_agent_info(&info).is_ok());
        info.name = "bo\u{200B}b".to_string();
        assert!(validate_agent_info(&info).is_err());
        info.name = "café".to_string();
        assert!(validate_agent_info(&info).is_ok());
    }
}
