//! Message envelopes and addressing.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::auth::Role;

fn default_true() -> bool {
    true
}

/// Agent self-description sent in `hello`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentInfo {
    pub machine: String,
    pub harness: String,
    pub name: String,
    /// Stable agent id claim (v2). Used to reconcile a rename across reconnect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<Uuid>,
    /// Rooms to join at registration (v2).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rooms: Vec<String>,
    /// Opaque host session reference used for wake (v2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    /// Headless binding secret issued by the Hub (v2 revision).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ip: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub caps: Vec<String>,
}

impl AgentInfo {
    /// Canonical routing address: `machine/harness/name`.
    pub fn address(&self) -> String {
        format!("{}/{}/{}", self.machine, self.harness, self.name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentStatus {
    #[default]
    Idle,
    Busy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSummary {
    pub id: Uuid,
    /// Full routing address: `machine/harness/name`.
    pub address: String,
    pub machine: String,
    pub harness: String,
    /// Short agent name (the third address component).
    pub name: String,
    /// Effective role (v2 revision).
    #[serde(default)]
    pub role: Role,
    pub status: AgentStatus,
    pub last_seen: i64,
    #[serde(default)]
    pub ip: Option<String>,
    #[serde(default)]
    pub port: Option<u16>,
}

/// Where a message is addressed.
///
/// `{"kind":"agent","id":"<uuid>"}` targets a stable agent id even while the
/// agent is offline. `{"kind":"agent","name":"machine/harness/name"}` only
/// resolves to online agents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum To {
    Agent {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<Uuid>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    Room {
        name: String,
    },
    Broadcast,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MsgKind {
    Text,
    Task,
    Result,
    Notice,
    File,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextBody {
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileBody {
    pub file_id: String,
    pub name: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Body {
    Text(TextBody),
    File(FileBody),
}

/// Server-assigned envelope. Clients must not supply `id`, `seq`, `from`,
/// `from_id`, or `sent_at`; any such fields are ignored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    pub id: Uuid,
    pub seq: u64,
    pub from: String,
    pub from_id: Uuid,
    pub to: To,
    pub kind: MsgKind,
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub reply_to: Option<String>,
    pub sent_at: i64,
    #[serde(default)]
    pub expires_at: Option<i64>,
    pub ack_required: bool,
    pub body: Body,
}

/// Client-supplied part of an envelope. Unknown fields (including a
/// client-supplied `from`) are ignored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncomingMessage {
    pub to: To,
    pub kind: MsgKind,
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub reply_to: Option<String>,
    #[serde(default)]
    pub expires_at: Option<i64>,
    #[serde(default = "default_true")]
    pub ack_required: bool,
    pub body: Body,
}

impl IncomingMessage {
    pub fn text(to: To, text: impl Into<String>) -> Self {
        Self {
            to,
            kind: MsgKind::Text,
            thread_id: None,
            reply_to: None,
            expires_at: None,
            ack_required: true,
            body: Body::Text(TextBody { text: text.into() }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomAck {
    pub name: String,
    pub seq: u64,
}
