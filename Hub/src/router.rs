//! Routing: direct, room, and broadcast delivery.

use std::sync::Arc;

use uuid::Uuid;

use crate::AppState;
use crate::error::HubError;
use crate::files::sanitize_filename;
use crate::protocol::{
    Body, Envelope, IncomingMessage, MsgKind, ServerFrame, To, validate_address, validate_room_name,
};
use crate::registry::AgentEntry;
use crate::util::now_ms;

enum Target {
    Online(Arc<AgentEntry>),
    Offline(Uuid),
}

/// Result of an accepted send, used to build a positive `send_result`.
pub struct SendOutcome {
    pub envelope_id: Uuid,
    pub seq: u64,
    pub to: To,
}

pub async fn route(
    state: &AppState,
    sender: &AgentEntry,
    incoming: IncomingMessage,
) -> Result<SendOutcome, HubError> {
    validate_incoming(&incoming)?;

    // A file name is presentation metadata, never a path. Sanitize before it
    // is stored or forwarded; receivers must sanitize again before use.
    let body = match incoming.body {
        Body::File(mut file) => {
            file.name = sanitize_filename(&file.name);
            Body::File(file)
        }
        Body::Text(text) => Body::Text(text),
    };

    let envelope = Envelope {
        id: Uuid::now_v7(),
        seq: 0,
        from: sender.address.clone(),
        from_id: sender.id,
        to: incoming.to.clone(),
        kind: incoming.kind,
        thread_id: incoming.thread_id,
        reply_to: incoming.reply_to,
        sent_at: now_ms(),
        expires_at: incoming.expires_at,
        ack_required: incoming.ack_required,
        body,
    };

    match &incoming.to {
        To::Agent { .. } => route_direct(state, sender, envelope).await,
        To::Room { name } => route_room(state, sender, envelope, name).await,
        To::Broadcast => {
            // Broadcasts are best-effort and never acknowledged, regardless of
            // what the sender marked on the message.
            let envelope = Envelope {
                seq: 0,
                ack_required: false,
                ..envelope
            };
            let to = envelope.to.clone();
            let envelope_id = envelope.id;
            let recipients: Vec<Uuid> = state
                .registry
                .summaries()
                .into_iter()
                .map(|a| a.id)
                .filter(|id| *id != sender.id)
                .collect();
            let ev_data = message_event_data(&envelope, "broadcast", None, None, None, false);
            state
                .events
                .push(sender.id, "message.sent", "hub", ev_data.clone());
            for rid in recipients {
                state
                    .events
                    .push(rid, "message.received", "hub", ev_data.clone());
            }
            state
                .registry
                .broadcast_except(&ServerFrame::Msg { msg: envelope }, Some(sender.id));
            state
                .store
                .audit(
                    "broadcast",
                    serde_json::json!({
                        "from": sender.address,
                        "from_id": sender.id,
                        "kind": incoming.kind,
                    }),
                )
                .await;
            Ok(SendOutcome {
                envelope_id,
                seq: 0,
                to,
            })
        }
    }
}

fn validate_incoming(incoming: &IncomingMessage) -> Result<(), HubError> {
    match &incoming.to {
        To::Agent { id, name } => match (id, name) {
            (Some(_), None) | (None, Some(_)) => {}
            (Some(_), Some(_)) => {
                return Err(HubError::InvalidFrame(
                    "to.agent must contain either id or name, not both".to_string(),
                ));
            }
            (None, None) => {
                return Err(HubError::InvalidFrame(
                    "to.agent requires an id or a name".to_string(),
                ));
            }
        },
        To::Room { name } => validate_room_name(name).map_err(HubError::InvalidFrame)?,
        To::Broadcast => {}
    }

    if let To::Agent {
        name: Some(name), ..
    } = &incoming.to
    {
        validate_address(name).map_err(HubError::InvalidFrame)?;
    }

    match (&incoming.kind, &incoming.body) {
        (MsgKind::File, Body::File(_)) => {}
        (MsgKind::File, Body::Text(_)) => {
            return Err(HubError::InvalidFrame(
                "kind 'file' requires a file body".to_string(),
            ));
        }
        (_, Body::File(_)) => {
            return Err(HubError::InvalidFrame(
                "a file body requires kind 'file'".to_string(),
            ));
        }
        (_, Body::Text(_)) => {}
    }

    if let Body::File(file) = &incoming.body {
        if !is_sha256(&file.file_id) {
            return Err(HubError::InvalidFrame(
                "body.file_id must be a 64-character lowercase hex sha256".to_string(),
            ));
        }
        if !is_sha256(&file.sha256) {
            return Err(HubError::InvalidFrame(
                "body.sha256 must be a 64-character lowercase hex digest".to_string(),
            ));
        }
        if file.file_id != file.sha256 {
            return Err(HubError::InvalidFrame(
                "body.file_id and body.sha256 must match".to_string(),
            ));
        }
        if file.name.chars().count() > 200 {
            return Err(HubError::InvalidFrame(
                "body.name is longer than 200 characters".to_string(),
            ));
        }
    }

    Ok(())
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

async fn route_direct(
    state: &AppState,
    sender: &AgentEntry,
    envelope: Envelope,
) -> Result<SendOutcome, HubError> {
    let target = match &envelope.to {
        To::Agent {
            id: Some(id),
            name: None,
        } => {
            if let Some(entry) = state.registry.get(*id) {
                Target::Online(entry)
            } else if state
                .store
                .agent_exists(*id)
                .await
                .map_err(|e| internal("agent lookup", e))?
            {
                Target::Offline(*id)
            } else {
                return Err(HubError::UnknownAgent(id.to_string()));
            }
        }
        To::Agent {
            id: None,
            name: Some(name),
        } => {
            let matches = state.registry.find_by_address(name);
            match matches.len() {
                0 => return Err(HubError::UnknownAgent(name.clone())),
                1 => Target::Online(matches.into_iter().next().expect("length checked")),
                _ => return Err(HubError::AmbiguousAgent(name.clone())),
            }
        }
        _ => {
            return Err(HubError::InvalidFrame(
                "direct routing requires a to.agent target".to_string(),
            ));
        }
    };

    match target {
        Target::Online(recipient) => {
            let stored = state
                .store
                .put_direct(recipient.id, envelope)
                .await
                .map_err(|e| internal("store direct message", e))?;
            let outcome = SendOutcome {
                envelope_id: stored.id,
                seq: stored.seq,
                to: stored.to.clone(),
            };
            let frame = ServerFrame::Msg {
                msg: stored.clone(),
            };
            if stored.ack_required {
                state.registry.push(recipient.id, &frame);
            } else if !state
                .registry
                .push_ephemeral(recipient.id, &frame, stored.id)
            {
                // The recipient went away or is too slow: ephemeral messages
                // must not linger in storage.
                if let Err(err) = state.store.delete_ephemeral(recipient.id, stored.id).await {
                    tracing::warn!(%err, "failed to delete undeliverable ephemeral message");
                }
            }
            let sent_data = message_event_data(
                &stored,
                "direct",
                Some(recipient.address.clone()),
                Some(recipient.id),
                None,
                false,
            );
            let recv_data = message_event_data(
                &stored,
                "direct",
                Some(sender.address.clone()),
                Some(sender.id),
                None,
                false,
            );
            state
                .events
                .push(sender.id, "message.sent", "hub", sent_data);
            state
                .events
                .push(recipient.id, "message.received", "hub", recv_data);
            state
                .store
                .audit(
                    "send_direct",
                    serde_json::json!({
                        "from": sender.address,
                        "from_id": sender.id,
                        "to_id": recipient.id,
                        "msg_id": stored.id,
                        "seq": stored.seq,
                        "ack_required": stored.ack_required,
                    }),
                )
                .await;
            Ok(outcome)
        }
        Target::Offline(id) => {
            if envelope.ack_required {
                let stored = state
                    .store
                    .put_direct(id, envelope)
                    .await
                    .map_err(|e| internal("store direct message", e))?;
                let outcome = SendOutcome {
                    envelope_id: stored.id,
                    seq: stored.seq,
                    to: stored.to.clone(),
                };
                let recipient_addr = state
                    .store
                    .get_agent(id)
                    .await
                    .ok()
                    .flatten()
                    .map(|r| r.address);
                let sent_data = message_event_data(
                    &stored,
                    "direct",
                    recipient_addr,
                    Some(id),
                    None,
                    true,
                );
                let recv_data = message_event_data(
                    &stored,
                    "direct",
                    Some(sender.address.clone()),
                    Some(sender.id),
                    None,
                    true,
                );
                state
                    .events
                    .push(sender.id, "message.sent", "hub", sent_data);
                state
                    .events
                    .push(id, "message.received", "hub", recv_data);
                state
                    .store
                    .audit(
                        "send_direct_offline",
                        serde_json::json!({
                            "from": sender.address,
                            "from_id": sender.id,
                            "to_id": id,
                            "msg_id": stored.id,
                            "seq": stored.seq,
                        }),
                    )
                    .await;
                Ok(outcome)
            } else {
                let outcome = SendOutcome {
                    envelope_id: envelope.id,
                    seq: 0,
                    to: envelope.to.clone(),
                };
                state
                    .store
                    .audit(
                        "drop_direct_offline_ephemeral",
                        serde_json::json!({
                            "from": sender.address,
                            "to_id": id,
                        }),
                    )
                    .await;
                Ok(outcome)
            }
        }
    }
}

async fn route_room(
    state: &AppState,
    sender: &AgentEntry,
    envelope: Envelope,
    room: &str,
) -> Result<SendOutcome, HubError> {
    if !state.rooms.is_member(room, sender.id) {
        return Err(HubError::NotJoined(room.to_string()));
    }

    // Room messages always require cursor-based acknowledgement; the flag is
    // meaningless for rooms and is normalized here.
    let envelope = Envelope {
        ack_required: true,
        ..envelope
    };
    let stored = state
        .store
        .put_room(room, envelope)
        .await
        .map_err(|e| internal("store room message", e))?;

    // Advance the sender's cursor only when its own message is the immediate
    // successor of the cursor. Skipping ahead would drop unacked messages from
    // other agents on the sender's next reconnect. Replay also filters out the
    // agent's own messages, so a gap caused by a concurrent message is safe.
    let _ = state
        .store
        .advance_room_cursor_if_next(room, sender.id, stored.seq)
        .await;

    let frame = ServerFrame::Msg {
        msg: stored.clone(),
    };
    let mut fanout = 0usize;
    let room_members = state.rooms.members(room);
    for member in &room_members {
        if *member == sender.id {
            continue;
        }
        if state.registry.push(*member, &frame) {
            fanout += 1;
        }
    }

    let sent_data = message_event_data(&stored, "room", None, None, Some(room), false);
    state
        .events
        .push(sender.id, "message.sent", "hub", sent_data);
    let recv_data = message_event_data(
        &stored,
        "room",
        Some(sender.address.clone()),
        Some(sender.id),
        Some(room),
        false,
    );
    for member in &room_members {
        if *member != sender.id {
            state
                .events
                .push(*member, "message.received", "hub", recv_data.clone());
        }
    }

    state
        .store
        .audit(
            "send_room",
            serde_json::json!({
                "from": sender.address,
                "from_id": sender.id,
                "room": room,
                "msg_id": stored.id,
                "seq": stored.seq,
                "fanout": fanout,
            }),
        )
        .await;
    Ok(SendOutcome {
        envelope_id: stored.id,
        seq: stored.seq,
        to: stored.to.clone(),
    })
}

const MAX_MSG_EVENT_BYTES: usize = 16 * 1024;

fn message_event_data(
    envelope: &Envelope,
    delivery: &str,
    peer: Option<String>,
    peer_id: Option<Uuid>,
    room: Option<&str>,
    offline: bool,
) -> serde_json::Value {
    let mut obj = serde_json::json!({
        "msg_id": envelope.id,
        "seq": envelope.seq,
        "from": envelope.from,
        "from_id": envelope.from_id,
        "msg_kind": envelope.kind,
        "delivery": delivery,
        "ack_required": envelope.ack_required,
        "thread_id": envelope.thread_id,
        "reply_to": envelope.reply_to,
        "peer": peer,
        "peer_id": peer_id,
        "room": room,
        "offline": offline,
    });
    if let Some(map) = obj.as_object_mut() {
        match &envelope.body {
            Body::Text(tb) => {
                if tb.text.len() > MAX_MSG_EVENT_BYTES {
                    let mut end = MAX_MSG_EVENT_BYTES;
                    while end > 0 && !tb.text.is_char_boundary(end) {
                        end -= 1;
                    }
                    map.insert(
                        "text".to_string(),
                        serde_json::Value::String(tb.text[..end].to_string()),
                    );
                    map.insert("truncated".to_string(), serde_json::Value::Bool(true));
                } else {
                    map.insert(
                        "text".to_string(),
                        serde_json::Value::String(tb.text.clone()),
                    );
                }
            }
            Body::File(fb) => {
                map.insert(
                    "file".to_string(),
                    serde_json::json!({
                        "file_id": fb.file_id,
                        "name": fb.name,
                        "size": fb.size,
                    }),
                );
            }
        }
    }
    obj
}

fn internal(what: &str, err: anyhow::Error) -> HubError {
    tracing::error!(%err, what, "store operation failed");
    HubError::Internal(err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Instant;

    use dashmap::DashMap;
    use tokio::sync::{Semaphore, mpsc};
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    use crate::config::Config;
    use crate::net::ws::Outbound;
    use crate::protocol::{AgentInfo, Codec, PROTOCOL_VERSION, TextBody};
    use crate::registry::{AgentEntry, Registry};
    use crate::rooms::Rooms;
    use crate::store::Store;

    fn info(name: &str) -> AgentInfo {
        AgentInfo {
            machine: "m1".to_string(),
            harness: "cc".to_string(),
            name: name.to_string(),
            id: None,
            rooms: Vec::new(),
            session: None,
            session_secret: None,
            cwd: None,
            ip: None,
            port: None,
            caps: Vec::new(),
        }
    }

    fn entry(info: AgentInfo, budget: usize) -> (Arc<AgentEntry>, mpsc::Receiver<Outbound>) {
        let (tx, rx) = mpsc::channel(8);
        let entry = Arc::new(AgentEntry::new(
            Uuid::now_v7(),
            Uuid::now_v7(),
            info,
            Codec::Json,
            PROTOCOL_VERSION,
            crate::auth::Role::Admin,
            tx,
            CancellationToken::new(),
            budget,
            0,
        ));
        (entry, rx)
    }

    #[tokio::test]
    async fn undeliverable_ephemeral_message_is_deleted() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = Arc::new(Store::open(dir.path().to_path_buf()).await.expect("store"));
        let state = AppState {
            cfg: Config::default(),
            store: Arc::clone(&store),
            registry: Arc::new(Registry::new()),
            rooms: Arc::new(Rooms::new()),
            identities: DashMap::new(),
            identity_gate: tokio::sync::Mutex::new(()),
            connections: Arc::new(Semaphore::new(1)),
            auth: Arc::new(std::sync::RwLock::new(crate::auth::AuthState::from_parts(
                crate::auth::Trust::Shared,
                "",
                "",
                Vec::new(),
                Vec::new(),
            ))),
            proxies: Arc::new(crate::proxy::ProxyRegistry::new()),
            kicks: DashMap::new(),
            create_limits: DashMap::new(),
            auth_conns: DashMap::new(),
            admin_secret: String::new(),
            shutdown: CancellationToken::new(),
            started_at: Instant::now(),
            events: crate::events::EventStore::new(),
        };

        let (sender, _sender_rx) = entry(info("sender"), 4096);
        // A zero byte budget forces `push_ephemeral` to fail.
        let (recipient, _recipient_rx) = entry(info("recipient"), 0);
        let recipient_id = recipient.id;
        state.registry.insert(Arc::clone(&recipient));

        let msg = IncomingMessage {
            to: To::Agent {
                id: Some(recipient_id),
                name: None,
            },
            kind: MsgKind::Text,
            thread_id: None,
            reply_to: None,
            expires_at: None,
            ack_required: false,
            body: Body::Text(TextBody {
                text: "ephemeral".to_string(),
            }),
        };
        route(&state, &sender, msg).await.expect("route");

        assert!(
            !state.registry.contains(recipient_id),
            "slow recipient is evicted"
        );
        assert_eq!(
            store.inbox_len(recipient_id).await.expect("inbox len"),
            0,
            "ephemeral row must be removed when delivery fails"
        );
    }
}
