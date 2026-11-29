//! Per-connection state machine: hello handshake, frame dispatch, cleanup.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use sha2::{Digest, Sha256};

use crate::AppState;
use crate::auth::{AuthKind, AuthMode, CredentialRecord, Role, credential_hash};
use crate::error::{ErrorCode, HubError};
use crate::host::HostConnection;
use crate::net::ws::{Outbound, writer};
use crate::protocol::{
    AgentInfo, ClientFrame, Codec, Envelope, Hello, HostRegistration, HostResultStatus,
    IncomingMessage, LaunchState, LookupMatch, PROTOCOL_VERSION, PROTOCOL_VERSION_V2, RenameStatus,
    RoomAction, RoomResponseAction, SendStatus, ServerFrame, WireFrame, validate_agent_info,
    validate_room_name,
};
use crate::registry::AgentEntry;
use crate::router;
use crate::store::{AgentRecord, SendResultRecord};
use crate::util::{ct_eq_str, now_ms};

pub async fn run(
    socket: WebSocket,
    state: Arc<AppState>,
    _connection_permit: OwnedSemaphorePermit,
) {
    let (mut sink, mut stream) = socket.split();

    let hello = match read_hello(&mut sink, &mut stream, &state).await {
        Ok(hello) => hello,
        Err(()) => return,
    };

    let accepted = match accept_hello(&state, hello).await {
        Ok(accepted) => accepted,
        Err(failure) => {
            failure.send(&mut sink).await;
            return;
        }
    };
    let AcceptedHello {
        codec,
        agent: agent_info,
        protocol,
        auth,
        host,
    } = accepted;

    let (tx, rx) = mpsc::channel(state.cfg.outbound_queue);
    let cancel = CancellationToken::new();
    let conn_id = Uuid::now_v7();
    let (agent_id, entry) = match resolve_and_register(
        &state,
        &agent_info,
        &auth,
        protocol,
        codec,
        conn_id,
        tx.clone(),
        cancel.clone(),
    )
    .await
    {
        Ok(registered) => registered,
        Err(failure) => {
            failure.send(&mut sink).await;
            return;
        }
    };

    let persisted_rooms = match state.store.rooms_for(agent_id).await {
        Ok(rooms) => rooms,
        Err(err) => {
            tracing::warn!(%err, "failed to load persisted room memberships");
            Vec::new()
        }
    };
    for (room, _) in &persisted_rooms {
        state.rooms.add(room, agent_id);
    }
    for room in &agent_info.rooms {
        match state.store.join_room(room, agent_id).await {
            Ok(_) => state.rooms.add(room, agent_id),
            Err(err) => tracing::warn!(%err, room, "failed to auto-join room"),
        }
    }

    if let Some(registration) = host {
        state.hosts.insert(
            agent_id,
            HostConnection {
                conn_id,
                address: agent_info.address(),
                templates: registration.templates,
            },
        );
    }

    let record = AgentRecord::from_info(agent_id, &agent_info);
    if let Err(err) = state.store.remember_agent(record).await {
        tracing::warn!(%err, "failed to persist agent record");
    }

    // Snapshot after registration: anything stored before this point is
    // replayed below, anything after is pushed through the outbound queue.
    // A message racing the snapshot can be delivered twice (at-least-once).
    let (direct, room_messages) = match state
        .store
        .replay_for(agent_id, now_ms(), state.cfg.inbox_ttl.as_millis() as i64)
        .await
    {
        Ok(replay) => replay,
        Err(err) => {
            tracing::error!(%err, "failed to build reconnect replay");
            (Vec::new(), Vec::new())
        }
    };
    let pending = (direct.len() + room_messages.len()) as u64;

    let welcome = ServerFrame::Welcome {
        agent_id,
        protocol,
        codec,
        agents: state.registry.summaries(),
        pending,
    };
    let welcome_json = match serde_json::to_string(&welcome) {
        Ok(json) => json,
        Err(err) => {
            tracing::error!(%err, "failed to encode welcome frame");
            cleanup(&state, &entry).await;
            return;
        }
    };

    let welcome_sent = tokio::time::timeout(
        state.cfg.hello_timeout,
        sink.send(Message::Text(welcome_json.into())),
    )
    .await;
    if !matches!(welcome_sent, Ok(Ok(()))) {
        cleanup(&state, &entry).await;
        return;
    }

    let mut writer_task = tokio::spawn(writer(sink, rx, cancel.clone(), state.store.clone()));

    // Enqueue the replay before broadcasting presence so this connection sees
    // welcome -> replay messages -> presence. Live frames that race the
    // handshake may interleave with the replay; clients must dispatch by `t`.
    let replay_ok = enqueue_replay(&entry, direct, room_messages).await;
    if replay_ok {
        broadcast_presence(&state);
    }
    state
        .store
        .audit(
            "connect",
            serde_json::json!({
                "agent_id": agent_id,
                "address": agent_info.address(),
                "codec": codec.name(),
                "pending": pending,
            }),
        )
        .await;

    if replay_ok {
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                incoming = stream.next() => {
                    match incoming {
                        Some(Ok(message)) => {
                            entry.touch(now_ms());
                            if !handle_message(&state, &entry, message).await {
                                break;
                            }
                        }
                        Some(Err(err)) => {
                            tracing::debug!(agent = %entry.address, %err, "websocket read error");
                            break;
                        }
                        None => break,
                    }
                }
            }
        }
    }

    cleanup(&state, &entry).await;
    cancel.cancel();
    if tokio::time::timeout(Duration::from_secs(2), &mut writer_task)
        .await
        .is_err()
    {
        // The sink is blocked on a slow peer. Abort the writer so the socket
        // is dropped instead of lingering in the background.
        writer_task.abort();
    }
}

async fn enqueue_replay(
    entry: &Arc<AgentEntry>,
    direct: Vec<Envelope>,
    room_messages: Vec<Envelope>,
) -> bool {
    // Keep the connection alive while a large backlog is being queued; the
    // reader loop is not running yet, so heartbeat activity must be simulated.
    const REPLAY_TOUCH_EVERY: usize = 16;
    for (index, envelope) in direct.into_iter().chain(room_messages).enumerate() {
        if index % REPLAY_TOUCH_EVERY == 0 {
            entry.touch(now_ms());
        }
        let frame = ServerFrame::Msg { msg: envelope };
        let wire = match WireFrame::new(entry.codec, &frame) {
            Ok(wire) => wire,
            Err(err) => {
                tracing::error!(%err, "failed to encode replayed frame");
                continue;
            }
        };
        if let Some(outbound) = entry.frame_outbound(wire, None) {
            match tokio::time::timeout(Duration::from_secs(5), entry.tx.send(outbound)).await {
                Ok(Ok(())) => {}
                _ => {
                    entry.cancel.cancel();
                    return false;
                }
            }
        } else {
            tracing::warn!(agent = %entry.address, "replay exhausted the outbound budget");
            entry.cancel.cancel();
            return false;
        }
    }
    entry.touch(now_ms());
    true
}

/// Resolve the stable agent id for an address and register the connection in
/// one step. The identity gate is held across takeover + registration so two
/// simultaneous hellos for the same address cannot both own the canonical id.
///
/// A reconnect takes over the previous live connection: the old socket is
/// cancelled and removed, and the new one reuses the same id and inbox. Name
/// routing therefore never becomes ambiguous because of a reconnect.
fn resolve_address_id(state: &AppState, address: &str) -> Uuid {
    match state.identities.get(address).map(|entry| *entry) {
        Some(id) => id,
        None => {
            let id = Uuid::now_v7();
            state.identities.insert(address.to_string(), id);
            id
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn resolve_and_register(
    state: &AppState,
    info: &AgentInfo,
    auth: &AuthKind,
    protocol: u8,
    codec: Codec,
    conn_id: Uuid,
    tx: mpsc::Sender<Outbound>,
    cancel: CancellationToken,
) -> Result<(Uuid, Arc<AgentEntry>), HelloFailure> {
    let address = info.address();
    let _gate = state.identity_gate.lock().await;

    let credential = match auth {
        AuthKind::Credential(record) => Some(record),
        AuthKind::Shared => None,
    };

    // A bound credential owns the id; the address is mutable metadata. Only an
    // unbound credential (first hello) falls back to the address map.
    let id = match credential.and_then(|record| record.agent_id) {
        Some(bound) => {
            if info.id.is_some_and(|claimed| claimed != bound) {
                return Err(HelloFailure::new(
                    ErrorCode::CredentialMismatch,
                    "agent id does not match the credential binding",
                ));
            }
            if let Some(existing) = state.identities.get(&address).map(|entry| *entry)
                && existing != bound
            {
                return Err(HelloFailure::new(
                    ErrorCode::CredentialMismatch,
                    "address is bound to another agent",
                ));
            }
            bound
        }
        None => resolve_address_id(state, &address),
    };

    if let Some(record) = credential {
        if let Some(bound) = record.agent_id {
            if let Some(bound_address) = record.address.as_deref()
                && bound_address != address
            {
                // The stable-id claim is what makes a rename across reconnect
                // safe. Without it, an address change is rejected.
                if info.id != Some(bound) {
                    return Err(HelloFailure::new(
                        ErrorCode::CredentialMismatch,
                        "address does not match the credential binding",
                    ));
                }
                state.identities.remove(bound_address);
                state.identities.insert(address.clone(), id);
                if let Err(err) = state.store.update_credential_address(id, &address).await {
                    tracing::error!(%err, "failed to update credential address");
                    return Err(HelloFailure::new(
                        ErrorCode::Internal,
                        "failed to update credential address",
                    ));
                }
            }
        } else if let Err(err) = state
            .store
            .bind_credential(&record.hash, id, &address)
            .await
        {
            tracing::error!(%err, "failed to bind credential");
            return Err(HelloFailure::new(
                ErrorCode::Internal,
                "failed to bind credential",
            ));
        }
    }

    if let Some(previous) = state.registry.evict(id) {
        tracing::info!(
            agent = %address,
            old_connection = %previous.conn_id,
            "new connection took over agent id"
        );
    }

    let role = match auth {
        AuthKind::Shared => Role::Admin,
        AuthKind::Credential(record) => record.role,
    };
    let entry = Arc::new(AgentEntry::new(
        conn_id,
        id,
        info.clone(),
        codec,
        protocol,
        role,
        tx,
        cancel,
        state.cfg.outbound_queue_bytes,
        now_ms(),
    ));
    state.registry.insert(entry.clone());
    Ok((id, entry))
}

struct HelloFailure {
    code: ErrorCode,
    message: String,
    silent: bool,
}

impl HelloFailure {
    fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            silent: false,
        }
    }

    fn silent() -> Self {
        Self {
            code: ErrorCode::Internal,
            message: String::new(),
            silent: true,
        }
    }

    async fn send(self, sink: &mut SplitSink<WebSocket, Message>) {
        if self.silent {
            return;
        }
        let frame = ServerFrame::Error {
            code: self.code,
            message: self.message.clone(),
        };
        if let Ok(bytes) = serde_json::to_vec(&frame)
            && let Ok(text) = String::from_utf8(bytes)
        {
            let _ = sink.send(Message::Text(text.into())).await;
        }
        let reason: String = self.message.chars().take(100).collect();
        let _ = sink
            .send(Message::Close(Some(CloseFrame {
                code: 1008,
                reason: reason.into(),
            })))
            .await;
    }
}

async fn read_hello(
    sink: &mut SplitSink<WebSocket, Message>,
    stream: &mut SplitStream<WebSocket>,
    state: &AppState,
) -> Result<Hello, ()> {
    let max_message_bytes = state.cfg.max_message_bytes;
    let outcome = tokio::time::timeout(state.cfg.hello_timeout, async {
        loop {
            match stream.next().await {
                Some(Ok(Message::Text(text))) => {
                    if text.len() > max_message_bytes {
                        return Err(HelloFailure::new(
                            ErrorCode::TooLarge,
                            "hello exceeds max_message_bytes",
                        ));
                    }
                    let frame: ClientFrame = match serde_json::from_str(text.as_str()) {
                        Ok(frame) => frame,
                        Err(err) => {
                            return Err(HelloFailure::new(
                                ErrorCode::InvalidFrame,
                                format!("malformed hello: {err}"),
                            ));
                        }
                    };
                    return match frame {
                        ClientFrame::Hello(hello) => Ok(hello),
                        _ => Err(HelloFailure::new(
                            ErrorCode::InvalidFrame,
                            "the first frame must be a hello frame",
                        )),
                    };
                }
                Some(Ok(Message::Binary(_))) => {
                    return Err(HelloFailure::new(
                        ErrorCode::InvalidFrame,
                        "hello must be a JSON text frame",
                    ));
                }
                Some(Ok(Message::Ping(payload))) => {
                    let _ = sink.send(Message::Pong(payload)).await;
                }
                Some(Ok(Message::Close(_))) | None => return Err(HelloFailure::silent()),
                Some(Ok(Message::Pong(_))) => {}
                Some(Err(_)) => return Err(HelloFailure::silent()),
            }
        }
    })
    .await;

    match outcome {
        Ok(Ok(hello)) => Ok(hello),
        Ok(Err(failure)) => {
            failure.send(sink).await;
            Err(())
        }
        Err(_) => {
            HelloFailure::new(ErrorCode::InvalidFrame, "hello timeout")
                .send(sink)
                .await;
            Err(())
        }
    }
}

struct AcceptedHello {
    codec: Codec,
    agent: AgentInfo,
    protocol: u8,
    auth: AuthKind,
    host: Option<HostRegistration>,
}

async fn accept_hello(state: &AppState, hello: Hello) -> Result<AcceptedHello, HelloFailure> {
    if hello.protocol != PROTOCOL_VERSION && hello.protocol != PROTOCOL_VERSION_V2 {
        return Err(HelloFailure::new(
            ErrorCode::ProtocolMismatch,
            format!(
                "unsupported protocol version {}; this hub speaks versions 1 and {PROTOCOL_VERSION_V2}",
                hello.protocol
            ),
        ));
    }

    let auth = if hello.protocol == PROTOCOL_VERSION {
        if state.cfg.auth_mode == AuthMode::PerAgent {
            return Err(HelloFailure::new(
                ErrorCode::ProtocolMismatch,
                "per-agent mode requires protocol 2",
            ));
        }
        if hello.token.is_empty() || !ct_eq_str(&hello.token, &state.cfg.token) {
            return Err(HelloFailure::new(ErrorCode::Unauthorized, "invalid token"));
        }
        AuthKind::Shared
    } else if state.cfg.auth_mode != AuthMode::Shared && !hello.credential.is_empty() {
        AuthKind::Credential(verify_credential(state, &hello.credential).await?)
    } else if hello.token.is_empty()
        || !ct_eq_str(&hello.token, &state.cfg.token)
        || state.cfg.auth_mode == AuthMode::PerAgent
    {
        return Err(HelloFailure::new(
            ErrorCode::Unauthorized,
            "invalid credential",
        ));
    } else {
        AuthKind::Shared
    };

    if hello.protocol == PROTOCOL_VERSION_V2 && state.cfg.auth_mode == AuthMode::Shared {
        return Err(HelloFailure::new(
            ErrorCode::ProtocolMismatch,
            "protocol 2 requires auth.mode dual or per-agent",
        ));
    }

    let codec = Codec::negotiate(&hello.codecs)
        .map_err(|message| HelloFailure::new(ErrorCode::UnsupportedCodec, message))?;
    validate_agent_info(&hello.agent)
        .map_err(|message| HelloFailure::new(ErrorCode::InvalidFrame, message))?;
    for room in &hello.agent.rooms {
        validate_room_name(room)
            .map_err(|message| HelloFailure::new(ErrorCode::InvalidFrame, message))?;
    }
    if let Some(host) = &hello.host {
        let role = match &auth {
            AuthKind::Shared => Role::Admin,
            AuthKind::Credential(record) => record.role,
        };
        if !matches!(role, Role::Host | Role::Admin) {
            return Err(HelloFailure::new(
                ErrorCode::NotAuthorized,
                "host registration requires a host or admin credential",
            ));
        }
        if hello.protocol < PROTOCOL_VERSION_V2 {
            return Err(HelloFailure::new(
                ErrorCode::ProtocolMismatch,
                "host registration requires protocol 2",
            ));
        }
        for template in &host.templates {
            validate_agent_info(&AgentInfo {
                machine: template.machine.clone(),
                harness: template.harness.clone(),
                name: template.name.clone(),
                id: None,
                rooms: Vec::new(),
                session: None,
                cwd: None,
                ip: None,
                port: None,
                caps: Vec::new(),
            })
            .map_err(|message| HelloFailure::new(ErrorCode::InvalidFrame, message))?;
            for room in &template.rooms {
                validate_room_name(room)
                    .map_err(|message| HelloFailure::new(ErrorCode::InvalidFrame, message))?;
            }
        }
    }
    Ok(AcceptedHello {
        codec,
        agent: hello.agent,
        protocol: hello.protocol,
        auth,
        host: hello.host,
    })
}

async fn verify_credential(
    state: &AppState,
    credential: &str,
) -> Result<CredentialRecord, HelloFailure> {
    let hash = credential_hash(&state.cfg.pepper, credential);
    match state.store.credential_by_hash(&hash).await {
        Ok(Some(record)) if record.revoked => Err(HelloFailure::new(
            ErrorCode::CredentialRevoked,
            "credential revoked",
        )),
        Ok(Some(record)) if record.expires_at.is_some_and(|expires| expires <= now_ms()) => Err(
            HelloFailure::new(ErrorCode::CredentialExpired, "credential expired"),
        ),
        Ok(Some(record)) => Ok(record),
        Ok(None) => Err(HelloFailure::new(
            ErrorCode::Unauthorized,
            "invalid credential",
        )),
        Err(err) => {
            tracing::error!(%err, "failed to look up credential");
            Err(HelloFailure::new(
                ErrorCode::Internal,
                "credential lookup failed",
            ))
        }
    }
}

async fn handle_message(state: &Arc<AppState>, entry: &Arc<AgentEntry>, message: Message) -> bool {
    match message {
        Message::Text(text) => {
            if entry.codec != Codec::Json {
                send_error(
                    entry,
                    HubError::InvalidFrame(
                        "text frame received but the negotiated codec is msgpack".to_string(),
                    ),
                );
                return true;
            }
            if text.len() > state.cfg.max_message_bytes {
                send_closing_error(entry, HubError::TooLarge).await;
                return false;
            }
            match serde_json::from_str::<ClientFrame>(text.as_str()) {
                Ok(frame) => handle_frame(state, entry, frame).await,
                Err(err) => {
                    send_error(
                        entry,
                        HubError::InvalidFrame(format!("malformed frame: {err}")),
                    );
                    true
                }
            }
        }
        Message::Binary(data) => {
            if entry.codec != Codec::MsgPack {
                send_error(
                    entry,
                    HubError::InvalidFrame(
                        "binary frame received but the negotiated codec is json".to_string(),
                    ),
                );
                return true;
            }
            if data.len() > state.cfg.max_message_bytes {
                send_closing_error(entry, HubError::TooLarge).await;
                return false;
            }
            match entry.codec.decode::<ClientFrame>(&data) {
                Ok(frame) => handle_frame(state, entry, frame).await,
                Err(err) => {
                    send_error(
                        entry,
                        HubError::InvalidFrame(format!("malformed frame: {err}")),
                    );
                    true
                }
            }
        }
        Message::Ping(payload) => {
            let _ = entry.tx.try_send(Outbound::Control(Message::Pong(payload)));
            true
        }
        Message::Pong(_) => true,
        Message::Close(_) => false,
    }
}

async fn handle_frame(state: &Arc<AppState>, entry: &Arc<AgentEntry>, frame: ClientFrame) -> bool {
    if entry.cancel.is_cancelled() {
        // A takeover replaced this connection; do not apply another frame.
        return false;
    }
    match frame {
        ClientFrame::Hello(_) => {
            send_error(
                entry,
                HubError::InvalidFrame("duplicate hello frame".to_string()),
            );
            true
        }
        ClientFrame::Ping { ts } => {
            send_frame(entry, &ServerFrame::Pong { ts });
            true
        }
        ClientFrame::Rename { request_id, name } => {
            handle_rename(state, entry, request_id, name).await;
            true
        }
        ClientFrame::Lookup {
            request_id,
            name,
            machine,
            harness,
            limit,
            since,
            until,
        } => {
            handle_lookup(
                state, entry, request_id, name, machine, harness, limit, since, until,
            )
            .await;
            true
        }
        ClientFrame::HostResult {
            request_id,
            status,
            launch_id,
            code,
            message,
        } => {
            handle_host_result(state, entry, request_id, status, launch_id, code, message).await;
            true
        }
        ClientFrame::HostEvent {
            launch_id,
            state: launch_state,
            pid,
            exit_code,
            message,
            started_at,
        } => {
            handle_host_event(
                state,
                entry,
                launch_id,
                launch_state,
                pid,
                exit_code,
                message,
                started_at,
            )
            .await;
            true
        }
        ClientFrame::Status { status } => {
            entry.set_status(status);
            broadcast_presence(state);
            true
        }
        ClientFrame::Send { request_id, msg } => {
            handle_send(state, entry, request_id, msg).await;
            true
        }
        ClientFrame::Ack { ids, rooms } => {
            if let Some(bad) = rooms
                .iter()
                .find(|ack| validate_room_name(&ack.name).is_err())
            {
                send_error(
                    entry,
                    HubError::InvalidFrame(format!("invalid room name in ack: {}", bad.name)),
                );
                return true;
            }
            let acked = match state.store.ack_direct(entry.id, &ids).await {
                Ok(acked) => acked,
                Err(err) => {
                    tracing::error!(%err, "failed to persist direct acks");
                    send_error(entry, HubError::Internal(err.to_string()));
                    return true;
                }
            };
            let effective = match state.store.ack_rooms(entry.id, &rooms).await {
                Ok(effective) => effective,
                Err(err) => {
                    tracing::error!(%err, "failed to persist room acks");
                    send_error(entry, HubError::Internal(err.to_string()));
                    return true;
                }
            };

            // Rooms that were requested but did not yield a cursor are rooms
            // the agent does not belong to.
            for requested in &rooms {
                if !effective.iter().any(|room| room.name == requested.name) {
                    send_error(entry, HubError::NotJoined(requested.name.clone()));
                }
            }

            if !acked.is_empty() {
                state
                    .store
                    .audit(
                        "direct_ack",
                        serde_json::json!({
                            "agent_id": entry.id,
                            "ids": acked,
                            "count": acked.len(),
                        }),
                    )
                    .await;
            }
            if !effective.is_empty() {
                state
                    .store
                    .audit(
                        "room_ack",
                        serde_json::json!({
                            "agent_id": entry.id,
                            "rooms": effective,
                            "count": effective.len(),
                        }),
                    )
                    .await;
            }

            send_frame(
                entry,
                &ServerFrame::Ack {
                    ids: acked,
                    rooms: effective,
                },
            );
            true
        }
        ClientFrame::Room { action, name } => {
            if let Err(message) = validate_room_name(&name) {
                send_error(entry, HubError::InvalidFrame(message));
                return true;
            }
            match action {
                RoomAction::Join => match state.store.join_room(&name, entry.id).await {
                    Ok(cursor) => {
                        state.rooms.add(&name, entry.id);
                        let members = member_names(state, &name);
                        send_frame(
                            entry,
                            &ServerFrame::Room {
                                action: RoomResponseAction::Joined,
                                name: name.clone(),
                                members,
                            },
                        );
                        state
                            .store
                            .audit(
                                "room_join",
                                serde_json::json!({
                                    "agent_id": entry.id,
                                    "room": name,
                                    "cursor": cursor,
                                }),
                            )
                            .await;
                    }
                    Err(err) => {
                        tracing::error!(%err, "failed to persist room join");
                        send_error(entry, HubError::Internal(err.to_string()));
                    }
                },
                RoomAction::Leave => {
                    if let Err(err) = state.store.leave_room(&name, entry.id).await {
                        // Keep the in-memory membership: the persistent cursor
                        // still exists, so the agent is still a member.
                        tracing::error!(%err, "failed to delete room cursor");
                        send_error(entry, HubError::Internal(err.to_string()));
                        return true;
                    }
                    state.rooms.remove(&name, entry.id);
                    let members = member_names(state, &name);
                    send_frame(
                        entry,
                        &ServerFrame::Room {
                            action: RoomResponseAction::Left,
                            name: name.clone(),
                            members,
                        },
                    );
                    state
                        .store
                        .audit(
                            "room_leave",
                            serde_json::json!({"agent_id": entry.id, "room": name}),
                        )
                        .await;
                }
                RoomAction::List => {
                    let members = member_names(state, &name);
                    send_frame(
                        entry,
                        &ServerFrame::Room {
                            action: RoomResponseAction::List,
                            name,
                            members,
                        },
                    );
                }
            }
            true
        }
    }
}

async fn handle_send(
    state: &Arc<AppState>,
    entry: &Arc<AgentEntry>,
    request_id: Option<String>,
    msg: IncomingMessage,
) {
    let Some(request_id) = request_id else {
        if let Err(err) = router::route(state, entry, msg).await {
            if matches!(err, HubError::Internal(_)) {
                tracing::error!(agent = %entry.address, %err, "send failed");
            }
            send_error(entry, err);
        }
        return;
    };

    let length = request_id.chars().count();
    if !(1..=64).contains(&length) || request_id.chars().any(char::is_control) {
        send_error(
            entry,
            HubError::InvalidFrame("request_id must be 1..=64 characters without controls".into()),
        );
        return;
    }

    let payload_hash = match serde_json::to_vec(&msg) {
        Ok(bytes) => {
            let mut hasher = Sha256::new();
            hasher.update(&bytes);
            hex::encode(hasher.finalize())
        }
        Err(err) => {
            tracing::error!(%err, "failed to hash send payload");
            send_error(
                entry,
                HubError::Internal("send payload hashing failed".into()),
            );
            return;
        }
    };
    let now = now_ms();
    let ttl = state.cfg.send_result_ttl.as_millis() as i64;

    match state.store.get_send_result(entry.id, &request_id).await {
        Ok(Some(cached)) if cached.created_at.saturating_add(ttl) > now => {
            if cached.payload_hash != payload_hash {
                send_frame(
                    entry,
                    &ServerFrame::SendResult {
                        request_id: Some(request_id),
                        status: SendStatus::Rejected,
                        envelope_id: None,
                        seq: None,
                        to: Some(msg.to.clone()),
                        code: Some(ErrorCode::RequestIdReused),
                        message: Some("request_id reused with a different payload".into()),
                    },
                );
            } else {
                send_frame(entry, &send_result_frame(&cached));
            }
            return;
        }
        Ok(_) => {}
        Err(err) => {
            tracing::warn!(%err, "failed to read cached send result");
        }
    }

    let to = msg.to.clone();
    match router::route(state, entry, msg).await {
        Ok(outcome) => {
            let record = SendResultRecord {
                agent_id: entry.id,
                request_id,
                payload_hash,
                status: SendStatus::Accepted,
                envelope_id: Some(outcome.envelope_id),
                seq: Some(outcome.seq),
                to: Some(outcome.to),
                code: None,
                message: None,
                created_at: now,
            };
            if let Err(err) = state.store.put_send_result(record.clone()).await {
                tracing::warn!(%err, "failed to cache send result");
            }
            send_frame(entry, &send_result_frame(&record));
        }
        Err(err) => {
            if matches!(err, HubError::Internal(_)) {
                tracing::error!(agent = %entry.address, %err, "send failed");
            }
            let record = SendResultRecord {
                agent_id: entry.id,
                request_id,
                payload_hash,
                status: SendStatus::Rejected,
                envelope_id: None,
                seq: None,
                to: Some(to),
                code: Some(err.code()),
                message: Some(err.public_message()),
                created_at: now,
            };
            if let Err(store_err) = state.store.put_send_result(record.clone()).await {
                tracing::warn!(%store_err, "failed to cache rejected send result");
            }
            send_frame(entry, &send_result_frame(&record));
        }
    }
}

fn send_result_frame(record: &SendResultRecord) -> ServerFrame {
    ServerFrame::SendResult {
        request_id: Some(record.request_id.clone()),
        status: record.status,
        envelope_id: record.envelope_id,
        seq: record.seq,
        to: record.to.clone(),
        code: record.code,
        message: record.message.clone(),
    }
}

async fn handle_rename(
    state: &Arc<AppState>,
    entry: &Arc<AgentEntry>,
    request_id: Option<String>,
    name: String,
) {
    if entry.protocol < PROTOCOL_VERSION_V2 {
        send_error(
            entry,
            HubError::InvalidFrame("rename requires protocol 2".to_string()),
        );
        return;
    }

    let mut info = entry.info.clone();
    if info.name == name {
        send_frame(
            entry,
            &ServerFrame::RenameResult {
                request_id,
                status: RenameStatus::Renamed,
                changed: false,
                agent_id: entry.id,
                address: entry.address.clone(),
                previous_address: entry.address.clone(),
                code: None,
                message: None,
            },
        );
        return;
    }
    info.name = name;
    if let Err(message) = validate_agent_info(&info) {
        send_rename_rejected(entry, request_id, ErrorCode::InvalidFrame, message);
        return;
    }

    let previous_address = entry.address.clone();
    let address = info.address();
    let outcome = {
        let _gate = state.identity_gate.lock().await;
        if let Some(existing) = state.identities.get(&address).map(|entry| *entry)
            && existing != entry.id
        {
            Err(HubError::NameTaken(address.clone()))
        } else {
            state.identities.remove(&previous_address);
            state.identities.insert(address.clone(), entry.id);
            let record = AgentRecord::from_info(entry.id, &info);
            let stored = state
                .store
                .remember_agent(record)
                .await
                .map_err(|err| HubError::Internal(err.to_string()));
            let updated = state
                .store
                .update_credential_address(entry.id, &address)
                .await
                .map_err(|err| HubError::Internal(err.to_string()));
            match (stored, updated) {
                (Ok(()), Ok(())) => Ok(()),
                (Err(err), _) | (_, Err(err)) => Err(err),
            }
        }
    };

    match outcome {
        Ok(()) => {
            state
                .store
                .audit(
                    "agent_rename",
                    serde_json::json!({
                        "agent_id": entry.id,
                        "previous_address": previous_address,
                        "address": address,
                    }),
                )
                .await;
            // The live entry keeps its old cached address; close after the
            // result so the adapter reconnects with the stable id and the new
            // name (or the connection takes over naturally).
            send_frame_closing(
                entry,
                &ServerFrame::RenameResult {
                    request_id,
                    status: RenameStatus::Renamed,
                    changed: true,
                    agent_id: entry.id,
                    address,
                    previous_address,
                    code: None,
                    message: None,
                },
            );
        }
        Err(err) => {
            send_rename_rejected(entry, request_id, err.code(), err.public_message());
        }
    }
}

fn send_rename_rejected(
    entry: &AgentEntry,
    request_id: Option<String>,
    code: ErrorCode,
    message: String,
) {
    send_frame(
        entry,
        &ServerFrame::RenameResult {
            request_id,
            status: RenameStatus::Rejected,
            changed: false,
            agent_id: entry.id,
            address: entry.address.clone(),
            previous_address: entry.address.clone(),
            code: Some(code),
            message: Some(message),
        },
    );
}

#[allow(clippy::too_many_arguments)]
async fn handle_lookup(
    state: &Arc<AppState>,
    entry: &Arc<AgentEntry>,
    request_id: Option<String>,
    name: String,
    machine: Option<String>,
    harness: Option<String>,
    limit: Option<usize>,
    since: Option<i64>,
    until: Option<i64>,
) {
    if entry.protocol < PROTOCOL_VERSION_V2 {
        send_error(
            entry,
            HubError::InvalidFrame("lookup requires protocol 2".to_string()),
        );
        return;
    }
    let authorized = match entry.role {
        Role::Admin | Role::Host => true,
        Role::Agent => match state.store.authorization_for(entry.id).await {
            Ok(Some(record)) => record.is_active(),
            Ok(None) => false,
            Err(err) => {
                tracing::error!(%err, "failed to check authorization");
                false
            }
        },
    };
    if !authorized {
        send_error(entry, HubError::NotAuthorized);
        return;
    }

    let mut probe = entry.info.clone();
    probe.name = name.clone();
    if let Err(message) = validate_agent_info(&probe) {
        send_error(entry, HubError::InvalidFrame(message));
        return;
    }

    let records = match state.store.all_agent_records().await {
        Ok(records) => records,
        Err(err) => {
            tracing::error!(%err, "failed to load agent records for lookup");
            send_error(entry, HubError::Internal(err.to_string()));
            return;
        }
    };
    let limit = limit.unwrap_or(3).clamp(1, 100);
    let mut matches: Vec<LookupMatch> = records
        .into_iter()
        .filter(|record| record.canonical)
        .filter(|record| record.name == name)
        .filter(|record| machine.as_deref().is_none_or(|m| record.machine == m))
        .filter(|record| harness.as_deref().is_none_or(|h| record.harness == h))
        .filter(|record| since.is_none_or(|since| record.last_seen >= since))
        .filter(|record| until.is_none_or(|until| record.last_seen <= until))
        .map(|record| {
            let (wakeable, host) = crate::host::wake_metadata(state, record.id);
            LookupMatch {
                online: state.registry.get(record.id).is_some(),
                id: record.id,
                address: record.address,
                machine: record.machine,
                harness: record.harness,
                name: record.name,
                wakeable,
                host,
                last_seen: record.last_seen,
            }
        })
        .collect();
    matches.sort_by(|a, b| b.last_seen.cmp(&a.last_seen).then_with(|| a.id.cmp(&b.id)));
    let truncated = matches.len() > limit;
    matches.truncate(limit);

    send_frame(
        entry,
        &ServerFrame::LookupResult {
            request_id,
            truncated,
            matches,
        },
    );
}

fn send_frame_closing(entry: &AgentEntry, frame: &ServerFrame) -> bool {
    let Ok(wire) = WireFrame::new(entry.codec, frame) else {
        return false;
    };
    if entry.tx.try_send(Outbound::closing_frame(wire)).is_err() {
        entry.cancel.cancel();
        return false;
    }
    true
}

async fn handle_host_result(
    state: &Arc<AppState>,
    entry: &Arc<AgentEntry>,
    request_id: Uuid,
    status: HostResultStatus,
    launch_id: Option<Uuid>,
    code: Option<String>,
    message: Option<String>,
) {
    if !state.hosts.contains_key(&entry.id) {
        send_error(entry, HubError::NotAuthorized);
        return;
    }
    if let Some(launch_id) = launch_id
        && let Some(mut record) = state.launches.get_mut(&launch_id)
    {
        if record.host_id != entry.id {
            send_error(entry, HubError::NotAuthorized);
            return;
        }
        match status {
            HostResultStatus::Accepted => record.state = LaunchState::Starting,
            HostResultStatus::Rejected => {
                record.state = LaunchState::Failed;
                record.message = Some(
                    message
                        .clone()
                        .or_else(|| code.clone())
                        .unwrap_or_else(|| "host rejected the launch".to_string()),
                );
            }
        }
    }
    state
        .store
        .audit(
            "host_launch_result",
            serde_json::json!({
                "host_id": entry.id,
                "request_id": request_id,
                "status": status,
                "launch_id": launch_id,
                "code": code,
                "message": message,
            }),
        )
        .await;
}

#[allow(clippy::too_many_arguments)]
async fn handle_host_event(
    state: &Arc<AppState>,
    entry: &Arc<AgentEntry>,
    launch_id: Uuid,
    launch_state: LaunchState,
    pid: Option<u32>,
    exit_code: Option<i32>,
    message: Option<String>,
    started_at: Option<i64>,
) {
    if !state.hosts.contains_key(&entry.id) {
        send_error(entry, HubError::NotAuthorized);
        return;
    }
    if let Some(mut record) = state.launches.get_mut(&launch_id) {
        if record.host_id != entry.id {
            send_error(entry, HubError::NotAuthorized);
            return;
        }
        record.state = launch_state;
        if pid.is_some() {
            record.pid = pid;
        }
        if exit_code.is_some() {
            record.exit_code = exit_code;
        }
        if started_at.is_some() {
            record.started_at = started_at;
        }
        if message.is_some() {
            record.message = message.clone();
        }
    }
    state
        .store
        .audit(
            "host_launch_event",
            serde_json::json!({
                "host_id": entry.id,
                "launch_id": launch_id,
                "state": launch_state,
                "pid": pid,
                "exit_code": exit_code,
                "message": message,
            }),
        )
        .await;
}

fn member_names(state: &AppState, room: &str) -> Vec<String> {
    let mut names: Vec<String> = state
        .rooms
        .members(room)
        .into_iter()
        .filter_map(|id| state.registry.get(id).map(|entry| entry.address.clone()))
        .collect();
    names.sort();
    names.dedup();
    names
}

fn send_frame(entry: &AgentEntry, frame: &ServerFrame) {
    match WireFrame::new(entry.codec, frame) {
        Ok(wire) => match entry.frame_outbound(wire, None) {
            Some(outbound) => {
                if entry.tx.try_send(outbound).is_err() {
                    tracing::warn!(agent = %entry.address, "outbound queue full; disconnecting");
                    entry.cancel.cancel();
                }
            }
            None => {
                tracing::warn!(agent = %entry.address, "outbound byte budget exhausted; disconnecting");
                entry.cancel.cancel();
            }
        },
        Err(err) => tracing::error!(%err, "failed to encode frame"),
    }
}

fn send_error(entry: &AgentEntry, err: HubError) {
    let frame = ServerFrame::Error {
        code: err.code(),
        message: err.public_message(),
    };
    match WireFrame::new(entry.codec, &frame) {
        Ok(wire) => match entry.frame_outbound(wire, None) {
            Some(outbound) => {
                if entry.tx.try_send(outbound).is_err() {
                    entry.cancel.cancel();
                }
            }
            None => entry.cancel.cancel(),
        },
        Err(encode_err) => tracing::error!(%encode_err, "failed to encode error frame"),
    }
}

/// Queue a fatal error frame and let the writer close the socket after writing
/// it. A closing frame bypasses the byte budget so it is not dropped.
async fn send_closing_error(entry: &AgentEntry, err: HubError) {
    let frame = ServerFrame::Error {
        code: err.code(),
        message: err.public_message(),
    };
    let Ok(wire) = WireFrame::new(entry.codec, &frame) else {
        return;
    };
    let outbound = Outbound::closing_frame(wire);
    match tokio::time::timeout(Duration::from_millis(500), entry.tx.send(outbound)).await {
        Ok(Ok(())) => {}
        _ => entry.cancel.cancel(),
    }
}

fn broadcast_presence(state: &AppState) {
    let agents = state.registry.summaries();
    state.registry.broadcast(&ServerFrame::Presence { agents });
}

/// Tear down agent-wide state exactly once. A newer connection that took over
/// the id owns rooms/ephemeral state, so a superseded cleanup does nothing.
pub(crate) async fn cleanup(state: &Arc<AppState>, entry: &Arc<AgentEntry>) {
    if entry.cleaned.swap(true, Ordering::SeqCst) {
        return;
    }
    entry.cancel.cancel();
    let _ = state.registry.disconnect(entry.id, entry.conn_id);

    let _gate = state.identity_gate.lock().await;
    if let Some(current) = state.registry.get(entry.id)
        && current.conn_id != entry.conn_id
    {
        return;
    }
    state.rooms.remove_agent(entry.id);
    let removed_host = state
        .hosts
        .remove_if(&entry.id, |_, host| host.conn_id == entry.conn_id)
        .is_some();
    if removed_host {
        for mut launch in state.launches.iter_mut() {
            if launch.host_id == entry.id
                && !matches!(
                    launch.state,
                    LaunchState::Exited
                        | LaunchState::Failed
                        | LaunchState::Stopped
                        | LaunchState::Unreachable
                )
            {
                launch.state = LaunchState::Unreachable;
                launch.message = Some("host disconnected".to_string());
            }
        }
    }
    // Snapshot only, under the gate, so a takeover cannot add ephemeral rows
    // that this cleanup would then delete. The actual delete happens after the
    // gate is released and does not block new hellos.
    let doomed = match state.store.ephemeral_doomed(entry.id).await {
        Ok(doomed) => doomed,
        Err(err) => {
            tracing::warn!(%err, "failed to snapshot ephemeral messages");
            Vec::new()
        }
    };
    drop(_gate);

    if !doomed.is_empty()
        && let Err(err) = state.store.delete_inbox_rows(entry.id, &doomed).await
    {
        tracing::warn!(%err, "failed to purge ephemeral messages");
    }

    broadcast_presence(state);
    state
        .store
        .audit(
            "disconnect",
            serde_json::json!({
                "agent_id": entry.id,
                "address": entry.address,
            }),
        )
        .await;
}
