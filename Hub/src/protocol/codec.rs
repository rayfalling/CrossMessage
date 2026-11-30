//! Codec negotiation and frame encoding.

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::protocol::ServerFrame;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Codec {
    Json,
    MsgPack,
}

impl Codec {
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "json" => Some(Codec::Json),
            "msgpack" => Some(Codec::MsgPack),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Codec::Json => "json",
            Codec::MsgPack => "msgpack",
        }
    }

    /// Pick the first client-advertised codec that the hub supports.
    /// An empty list means JSON (the protocol default).
    pub fn negotiate(client_codecs: &[String]) -> Result<Self, String> {
        if client_codecs.is_empty() {
            return Ok(Codec::Json);
        }
        for name in client_codecs {
            if let Some(codec) = Codec::from_name(name) {
                return Ok(codec);
            }
        }
        Err("no supported codec in the client list".to_string())
    }

    pub fn encode<T: Serialize>(self, value: &T) -> Result<Vec<u8>, String> {
        match self {
            Codec::Json => serde_json::to_vec(value).map_err(|e| e.to_string()),
            Codec::MsgPack => {
                // Structs as maps plus human-readable types keep UUIDs as
                // strings, identical to the JSON representation.
                let mut serializer = rmp_serde::Serializer::new(Vec::new())
                    .with_struct_map()
                    .with_human_readable();
                value
                    .serialize(&mut serializer)
                    .map_err(|e| e.to_string())?;
                Ok(serializer.into_inner())
            }
        }
    }

    pub fn decode<T: DeserializeOwned>(self, bytes: &[u8]) -> Result<T, String> {
        match self {
            Codec::Json => serde_json::from_slice(bytes).map_err(|e| e.to_string()),
            Codec::MsgPack => {
                let mut deserializer = rmp_serde::Deserializer::new(bytes).with_human_readable();
                <T as Deserialize>::deserialize(&mut deserializer).map_err(|e| e.to_string())
            }
        }
    }
}

/// A fully encoded outbound frame. `text` selects a WebSocket text frame
/// (JSON) versus a binary frame (MessagePack).
#[derive(Debug, Clone)]
pub struct WireFrame {
    pub text: bool,
    pub data: Vec<u8>,
}

impl WireFrame {
    pub fn new(codec: Codec, frame: &ServerFrame) -> Result<Self, String> {
        Ok(Self {
            text: codec == Codec::Json,
            data: codec.encode(frame)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{AgentStatus, AgentSummary, Body, Envelope, MsgKind, TextBody, To};
    use uuid::Uuid;

    fn sample_envelope() -> Envelope {
        Envelope {
            id: Uuid::now_v7(),
            seq: 7,
            from: "m1/cc/alice".to_string(),
            from_id: Uuid::now_v7(),
            to: To::Agent {
                id: Some(Uuid::now_v7()),
                name: None,
            },
            kind: MsgKind::Text,
            thread_id: None,
            reply_to: None,
            sent_at: 1_763_912_945_123,
            expires_at: None,
            ack_required: true,
            body: Body::Text(TextBody {
                text: "hello".to_string(),
            }),
        }
    }

    fn sample_summary() -> AgentSummary {
        AgentSummary {
            id: Uuid::now_v7(),
            address: "m1/cc/alice".to_string(),
            machine: "m1".to_string(),
            harness: "cc".to_string(),
            name: "alice".to_string(),
            role: crate::auth::Role::Member,
            status: AgentStatus::Idle,
            last_seen: 1_763_912_945_123,
            ip: Some("10.0.0.1".to_string()),
            port: Some(9000),
        }
    }

    #[test]
    fn msgpack_encodes_uuids_as_strings() {
        let envelope = sample_envelope();
        let expected_id = envelope.id.to_string();
        let expected_from_id = envelope.from_id.to_string();
        let frame = ServerFrame::Msg { msg: envelope };
        let bytes = Codec::MsgPack.encode(&frame).expect("encode");
        let mut deserializer = rmp_serde::Deserializer::new(bytes.as_slice()).with_human_readable();
        let value = serde_json::Value::deserialize(&mut deserializer).expect("decode to value");
        assert!(value["msg"]["id"].is_string(), "id must be a string");
        assert!(
            value["msg"]["from_id"].is_string(),
            "from_id must be a string"
        );
        assert_eq!(value["msg"]["id"], expected_id);
        assert_eq!(value["msg"]["from_id"], expected_from_id);

        let welcome = ServerFrame::Welcome {
            agent_id: Uuid::now_v7(),
            protocol: 1,
            codec: Codec::MsgPack,
            role: crate::auth::Role::Leader,
            features: Vec::new(),
            session_secret: None,
            agents: vec![sample_summary()],
            pending: 0,
        };
        let expected_agent_id = match &welcome {
            ServerFrame::Welcome { agent_id, .. } => agent_id.to_string(),
            _ => unreachable!(),
        };
        let bytes = Codec::MsgPack.encode(&welcome).expect("encode");
        let mut deserializer = rmp_serde::Deserializer::new(bytes.as_slice()).with_human_readable();
        let value = serde_json::Value::deserialize(&mut deserializer).expect("decode to value");
        assert!(value["agent_id"].is_string());
        assert_eq!(value["agent_id"], expected_agent_id);
        assert!(value["agents"][0]["id"].is_string());
        assert_eq!(value["agents"][0]["name"], "alice");
        assert_eq!(value["agents"][0]["address"], "m1/cc/alice");
    }

    #[test]
    fn json_and_msgpack_roundtrip_to_the_same_frame() {
        let frame = ServerFrame::Msg {
            msg: sample_envelope(),
        };
        let from_json: ServerFrame =
            serde_json::from_slice(&Codec::Json.encode(&frame).unwrap()).unwrap();
        let from_msgpack: ServerFrame = Codec::MsgPack
            .decode(&Codec::MsgPack.encode(&frame).unwrap())
            .unwrap();
        assert_eq!(from_json, frame);
        assert_eq!(from_msgpack, frame);
    }
}
