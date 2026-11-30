//! JSON frames exchanged on `/ws/proxy`.
//!
//! The proxy channel is JSON-only (protocol v2 §12); unlike agent connections
//! there is no MessagePack negotiation. Incoming frames ignore unknown fields
//! so the Hub can add fields without breaking older proxies.

use std::collections::HashMap;
use std::fmt;

use serde::{Deserialize, Deserializer, Serialize};

/// Wire protocol version sent in `proxy_hello`.
pub const PROTOCOL_VERSION: u8 = 2;

/// First frame sent by the proxy.
#[derive(Serialize)]
pub struct ProxyHello {
    pub t: &'static str,
    pub protocol: u8,
    pub machine: String,
    pub name: String,
    pub machine_code: String,
    /// `cmp_...`, or empty in `shared`.
    pub token: String,
    pub harnesses: Vec<HarnessAnnouncement>,
}

impl ProxyHello {
    pub fn new(
        machine: impl Into<String>,
        name: impl Into<String>,
        machine_code: impl Into<String>,
        token: impl Into<String>,
        harnesses: Vec<HarnessAnnouncement>,
    ) -> Self {
        Self {
            t: "proxy_hello",
            protocol: PROTOCOL_VERSION,
            machine: machine.into(),
            name: name.into(),
            machine_code: machine_code.into(),
            token: token.into(),
            harnesses,
        }
    }
}

impl fmt::Debug for ProxyHello {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyHello")
            .field("t", &self.t)
            .field("protocol", &self.protocol)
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
            .field("harnesses", &self.harnesses)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HarnessAnnouncement {
    pub name: String,
    pub headless: bool,
}

/// Frames the Hub may send on the proxy channel.
#[derive(Debug, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum IncomingFrame {
    ProxyWelcome {
        proxy_id: String,
        #[serde(default)]
        features: Vec<String>,
    },
    ProxyCmd(Box<ProxyCommand>),
    LogQuery {
        request_id: String,
        launch_id: String,
        #[serde(default)]
        after: Option<u64>,
        #[serde(default)]
        limit: Option<usize>,
    },
    Error {
        #[serde(default)]
        code: String,
        #[serde(default)]
        message: String,
    },
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandKind {
    Create,
    Stop,
    Wake,
    /// Write text into the PTY stdin of a running launch.
    Input,
}

/// A `proxy_cmd` frame. Control commands are Hub-generated only; peer message
/// content is never interpreted here.
#[derive(Clone, Deserialize)]
pub struct ProxyCommand {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub request_id: String,
    pub command: CommandKind,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub launch_id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub harness: String,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub prompt: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub params: HashMap<String, String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub rooms: Vec<String>,
    /// Text to write into the PTY stdin; only used with `command: input`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub text: String,
    /// Per-launch child token (`cm2_...`). Omitted on wake, which reuses the
    /// token recorded at create time.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub token: String,
    /// Hub-issued headless session secret.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub session_secret: String,
    /// Session id to resume; wake only.
    #[serde(default)]
    pub session: Option<String>,
    /// Child identity the Hub will bind.
    #[serde(default)]
    pub agent: Option<AgentRef>,
}

impl fmt::Debug for ProxyCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyCommand")
            .field("request_id", &self.request_id)
            .field("command", &self.command)
            .field("launch_id", &self.launch_id)
            .field("harness", &self.harness)
            .field("cwd", &self.cwd)
            .field("prompt_len", &self.prompt.chars().count())
            .field("params", &self.params)
            .field("rooms", &self.rooms)
            .field(
                "token",
                &if self.token.is_empty() {
                    ""
                } else {
                    "<redacted>"
                },
            )
            .field(
                "session_secret",
                &if self.session_secret.is_empty() {
                    ""
                } else {
                    "<redacted>"
                },
            )
            .field("session", &self.session)
            .field("agent", &self.agent)
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentRef {
    #[serde(default)]
    pub machine: String,
    #[serde(default)]
    pub harness: String,
    #[serde(default)]
    pub name: String,
}

/// Launch states surfaced through `proxy_event` (protocol v2 §12.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaunchState {
    Starting,
    Running,
    Exited,
    Failed,
    Stopped,
    /// Hub-side state for a launch whose proxy disappeared; the proxy itself
    /// never emits it.
    #[allow(dead_code)]
    Unreachable,
}

impl LaunchState {
    /// Whether the launch still holds a process slot.
    pub fn is_active(self) -> bool {
        matches!(self, Self::Starting | Self::Running)
    }
}

#[derive(Debug, Serialize)]
pub struct ProxyResult {
    pub t: &'static str,
    pub request_id: String,
    pub launch_id: String,
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl ProxyResult {
    pub fn accepted(request_id: &str, launch_id: &str) -> Self {
        Self {
            t: "proxy_result",
            request_id: request_id.to_string(),
            launch_id: launch_id.to_string(),
            status: "accepted",
            code: None,
            message: None,
        }
    }

    pub fn rejected(
        request_id: &str,
        launch_id: &str,
        code: &str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            t: "proxy_result",
            request_id: request_id.to_string(),
            launch_id: launch_id.to_string(),
            status: "rejected",
            code: Some(code.to_string()),
            message: Some(message.into()),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ProxyEvent {
    pub t: &'static str,
    pub launch_id: String,
    pub state: LaunchState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
}

impl ProxyEvent {
    pub fn new(launch_id: &str, state: LaunchState) -> Self {
        Self {
            t: "proxy_event",
            launch_id: launch_id.to_string(),
            state,
            pid: None,
            exit_code: None,
            message: None,
            started_at: None,
        }
    }
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Hub → proxy: query structured events from a launch's `.events.jsonl`.
#[derive(Debug, Serialize)]
pub struct LogQuery {
    pub t: &'static str,
    pub request_id: String,
    pub launch_id: String,
    /// Return events with seq_in_file > after (0 = all).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after: Option<u64>,
    /// Max events to return.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

impl LogQuery {
    #[allow(dead_code)]
    pub fn new(request_id: &str, launch_id: &str) -> Self {
        Self {
            t: "log_query",
            request_id: request_id.to_string(),
            launch_id: launch_id.to_string(),
            after: None,
            limit: None,
        }
    }
}

/// proxy → Hub: response to a `log_query`.
#[derive(Debug, Serialize)]
pub struct LogResult {
    pub t: &'static str,
    pub request_id: String,
    pub launch_id: String,
    pub events: Vec<serde_json::Value>,
    pub total: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_proxy_welcome() {
        let frame: IncomingFrame = serde_json::from_str(
            r#"{"t":"proxy_welcome","proxy_id":"0192f3a4-7777-7abc-8def-0123456789ab","features":["create","wake","stop","mcp_config"]}"#,
        )
        .expect("parse");
        match frame {
            IncomingFrame::ProxyWelcome { proxy_id, features } => {
                assert_eq!(proxy_id, "0192f3a4-7777-7abc-8def-0123456789ab");
                assert_eq!(features, vec!["create", "wake", "stop", "mcp_config"]);
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }

    #[test]
    fn parses_a_create_command() {
        let frame: IncomingFrame = serde_json::from_str(
            r#"{
                "t":"proxy_cmd","request_id":"h-9","command":"create",
                "launch_id":"0192f3a4-7777-7abc-8def-0123456789ab",
                "harness":"claude-code","cwd":"/srv/jobs/42","prompt":"review the patch",
                "params":{},"rooms":["build"],
                "token":"cm2_child","session_secret":"opaque",
                "agent":{"machine":"linux-01","harness":"claude-code","name":"job-42"}
            }"#,
        )
        .expect("parse");
        let IncomingFrame::ProxyCmd(command) = frame else {
            panic!("expected proxy_cmd");
        };
        assert_eq!(command.command, CommandKind::Create);
        assert_eq!(command.request_id, "h-9");
        assert_eq!(command.harness, "claude-code");
        assert_eq!(command.prompt, "review the patch");
        assert_eq!(command.rooms, vec!["build"]);
        assert_eq!(command.token, "cm2_child");
        let agent = command.agent.as_ref().expect("agent");
        assert_eq!(agent.name, "job-42");
        let debug = format!("{command:?}");
        assert!(!debug.contains("cm2_child"));
        assert!(!debug.contains("opaque"));
    }

    #[test]
    fn parses_minimal_stop_and_wake_commands() {
        let stop: IncomingFrame = serde_json::from_str(
            r#"{"t":"proxy_cmd","request_id":"h-10","command":"stop","launch_id":"abc"}"#,
        )
        .expect("parse stop");
        let IncomingFrame::ProxyCmd(stop) = stop else {
            panic!("expected stop");
        };
        assert_eq!(stop.command, CommandKind::Stop);
        assert!(stop.params.is_empty());
        assert!(stop.agent.is_none());

        let wake: IncomingFrame = serde_json::from_str(
            r#"{"t":"proxy_cmd","command":"wake","launch_id":"abc","harness":"claude-code",
                "cwd":"/srv/jobs","session":"session-1","token":"cm2_child",
                "session_secret":"opaque"}"#,
        )
        .expect("parse wake");
        let IncomingFrame::ProxyCmd(wake) = wake else {
            panic!("expected wake");
        };
        assert_eq!(wake.command, CommandKind::Wake);
        assert_eq!(wake.session.as_deref(), Some("session-1"));
    }

    #[test]
    fn accepts_null_params_and_unknown_frames() {
        let frame: IncomingFrame = serde_json::from_str(
            r#"{"t":"proxy_cmd","command":"create","launch_id":"abc","harness":null,
                "prompt":null,"token":null,"session_secret":null,"params":null,"rooms":null}"#,
        )
        .expect("parse");
        let IncomingFrame::ProxyCmd(command) = frame else {
            panic!("expected proxy_cmd");
        };
        assert!(command.params.is_empty());
        assert!(command.rooms.is_empty());
        assert!(command.harness.is_empty());
        assert!(command.token.is_empty());
        assert!(command.session_secret.is_empty());

        let frame: IncomingFrame = serde_json::from_str(r#"{"t":"pong","ts":1}"#).expect("parse");
        assert!(matches!(frame, IncomingFrame::Other));
    }

    #[test]
    fn parses_error_frames() {
        let frame: IncomingFrame = serde_json::from_str(
            r#"{"t":"error","code":"token_revoked","message":"proxy token revoked"}"#,
        )
        .expect("parse");
        match frame {
            IncomingFrame::Error { code, message } => {
                assert_eq!(code, "token_revoked");
                assert_eq!(message, "proxy token revoked");
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }

    #[test]
    fn serializes_hello_without_exposing_the_token_in_debug() {
        let hello = ProxyHello::new(
            "linux-01",
            "runner-1",
            "abc123",
            "cmp_secret",
            vec![HarnessAnnouncement {
                name: "claude-code".to_string(),
                headless: true,
            }],
        );
        let value: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&hello).expect("encode")).expect("decode");
        assert_eq!(value["t"], "proxy_hello");
        assert_eq!(value["protocol"], 2);
        assert_eq!(value["token"], "cmp_secret");
        assert_eq!(value["harnesses"][0]["name"], "claude-code");
        assert_eq!(value["harnesses"][0]["headless"], true);
        assert!(!format!("{hello:?}").contains("cmp_secret"));
    }

    #[test]
    fn serializes_results_and_events() {
        let accepted = serde_json::to_value(ProxyResult::accepted("h-9", "abc")).expect("encode");
        assert_eq!(accepted["t"], "proxy_result");
        assert_eq!(accepted["status"], "accepted");
        assert!(accepted.get("code").is_none());

        let rejected = serde_json::to_value(ProxyResult::rejected(
            "h-9",
            "abc",
            "harness_unsupported",
            "no",
        ))
        .expect("encode");
        assert_eq!(rejected["status"], "rejected");
        assert_eq!(rejected["code"], "harness_unsupported");

        let mut event = ProxyEvent::new("abc", LaunchState::Exited);
        event.exit_code = Some(0);
        let event = serde_json::to_value(event).expect("encode");
        assert_eq!(event["state"], "exited");
        assert_eq!(event["exit_code"], 0);
        assert!(event.get("pid").is_none());

        let starting =
            serde_json::to_value(ProxyEvent::new("abc", LaunchState::Starting)).expect("encode");
        assert_eq!(starting["state"], "starting");
    }
}
