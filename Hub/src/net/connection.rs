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
use crate::auth::{
    AuthKind, Role, TokenRecord, Trust, credential_hash, ct_eq_hash, secret_hash, session_hash,
};
use crate::error::{ErrorCode, HubError};
use crate::net::ws::{Outbound, writer};
use crate::protocol::{
    AgentInfo, ClientFrame, Codec, Envelope, Hello, IncomingMessage, LookupMatch, PROTOCOL_VERSION,
    PROTOCOL_VERSION_V2, RenameStatus, RoomAction, RoomResponseAction, SendStatus, ServerFrame,
    WireFrame, validate_agent_info, validate_room_name,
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
        requested_role,
        replace_session,
        previous_session,
        previous_session_secret,
    } = accepted;

    let (tx, rx) = mpsc::channel(state.cfg.outbound_queue);
    let cancel = CancellationToken::new();
    let conn_id = Uuid::now_v7();
    let registered = match resolve_and_register(
        &state,
        &agent_info,
        &auth,
        requested_role,
        replace_session,
        previous_session.as_deref(),
        previous_session_secret.as_deref(),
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
    let agent_id = registered.id;
    let entry = registered.entry.clone();
    let token_id = match &auth {
        AuthKind::Token(record) => Some(record.id),
        AuthKind::Shared | AuthKind::Proxy(_) => None,
    };
    state.auth_conns.insert(conn_id, (agent_id, token_id));

    // Emit agent.connected event for the UI timeline.
    state.events.push(
        agent_id,
        "agent.connected",
        "hub",
        serde_json::json!({
            "address": entry.address,
            "role": format!("{:?}", entry.role).to_lowercase(),
            "conn_id": conn_id,
        }),
    );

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

    let record = AgentRecord::from_info(agent_id, &agent_info)
        .with_roles(entry.role, auth.token_role())
        .with_binding(
            registered.session_hash.clone(),
            registered.session_secret_hash.clone(),
        );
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
        role: entry.role.effective(),
        features: crate::protocol::v2_features(),
        session_secret: registered.session_secret.clone(),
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
struct Registered {
    id: Uuid,
    entry: Arc<AgentEntry>,
    session_secret: Option<String>,
    session_hash: Option<String>,
    session_secret_hash: Option<String>,
}

#[allow(clippy::too_many_arguments)]
async fn resolve_and_register(
    state: &AppState,
    info: &AgentInfo,
    auth: &AuthKind,
    requested_role: Option<Role>,
    replace_session: bool,
    previous_session: Option<&str>,
    previous_session_secret: Option<&str>,
    protocol: u8,
    codec: Codec,
    conn_id: Uuid,
    tx: mpsc::Sender<Outbound>,
    cancel: CancellationToken,
) -> Result<Registered, HelloFailure> {
    let address = info.address();
    let _gate = state.identity_gate.lock().await;

    let mut existing_id = state.identities.get(&address).map(|entry| *entry);
    if let (Some(claimed), Some(current)) = (info.id, existing_id)
        && claimed != current
    {
        return Err(HelloFailure::new(
            ErrorCode::AddressInUse,
            "address is bound to another agent",
        ));
    }

    let (trust, pepper) = {
        let auth_guard = state
            .auth
            .read()
            .map_err(|_| HelloFailure::new(ErrorCode::Internal, "auth state poisoned"))?;
        (auth_guard.trust, auth_guard.pepper.clone())
    };

    let mut replaced_old_id: Option<Uuid> = None;
    if replace_session
        && info.id.is_none()
        && let Some(old_id) = existing_id
    {
        let old_record = match state.store.get_agent(old_id).await {
            Ok(record) => record,
            Err(err) => {
                tracing::error!(%err, "failed to load previous agent record for session replacement");
                return Err(HelloFailure::new(
                    ErrorCode::Internal,
                    "failed to load session binding",
                ));
            }
        };
        let same_session = match (trust, old_record.as_ref()) {
            (Trust::Credential, Some(rec)) => {
                let new_hash = info.session.as_deref().map(|s| session_hash(&pepper, s));
                rec.session_hash
                    .as_deref()
                    .zip(new_hash.as_deref())
                    .is_some_and(|(bound, incoming)| ct_eq_hash(incoming, bound))
            }
            (Trust::Shared, Some(rec)) => rec
                .session
                .as_deref()
                .zip(info.session.as_deref())
                .is_some_and(|(old, new)| old == new),
            _ => false,
        };

        if !same_session {
            if trust == Trust::Credential
                && let Some(rec) = old_record.as_ref()
            {
                let prev_session_hash = previous_session.map(|s| session_hash(&pepper, s));
                let prev_secret_hash = previous_session_secret.map(|s| secret_hash(&pepper, s));
                let session_ok = rec.session_hash.as_deref().is_none_or(|bound| {
                    prev_session_hash
                        .as_deref()
                        .is_some_and(|proof| ct_eq_hash(proof, bound))
                });
                let secret_ok = rec.session_secret_hash.as_deref().is_none_or(|bound| {
                    prev_secret_hash
                        .as_deref()
                        .is_some_and(|proof| ct_eq_hash(proof, bound))
                });
                if !(session_ok && secret_ok) {
                    return Err(HelloFailure::new(
                        ErrorCode::AddressInUse,
                        "session replacement requires the previous session proof",
                    ));
                }
            }
            if let Some(mut old_rec) = old_record {
                old_rec.canonical = false;
                if let Err(err) = state.store.remember_agent(old_rec).await {
                    tracing::error!(%err, agent = %old_id, "failed to demote superseded agent");
                    return Err(HelloFailure::new(
                        ErrorCode::Internal,
                        "failed to supersede previous session",
                    ));
                }
            }
            if let Some(previous) = state.registry.evict(old_id) {
                tracing::info!(
                    agent = %address,
                    old_agent = %old_id,
                    old_connection = %previous.conn_id,
                    "superseded live agent connection for new session"
                );
            }
            replaced_old_id = Some(old_id);
            existing_id = None;
        }
    }

    // In shared mode, if the agent reconnects with a new machine name but the
    // same harness/name (and the old identity is offline), migrate the old
    // identity to the new address so the agent keeps its id and inbox instead
    // of appearing as a new stranger.
    let migrated_id = if matches!(auth, AuthKind::Shared)
        && existing_id.is_none()
        && info.id.is_none()
        && replaced_old_id.is_none()
    {
        let suffix = format!("/{}/{}", info.harness, info.name);
        let found = state
            .identities
            .iter()
            .find(|entry| {
                let k = entry.key();
                k.ends_with(&suffix) && *k != address && !state.registry.contains(*entry.value())
            })
            .map(|entry| (entry.key().clone(), *entry.value()));
        if let Some((old_addr, old_id)) = found {
            state.identities.remove(&old_addr);
            tracing::info!(
                old_address = %old_addr,
                new_address = %address,
                agent = %old_id,
                "migrating offline agent identity to new machine name"
            );
            Some(old_id)
        } else {
            None
        }
    } else {
        None
    };

    // A claimed id may move an existing binding to a new address (rename
    // across reconnect). The session binding below is what authorizes it.
    let id = match existing_id.or(migrated_id).or(info.id) {
        Some(id) => id,
        None => Uuid::now_v7(),
    };

    let mut session_binding = None;
    let mut secret_binding = None;
    let mut issued_secret = None;

    if trust == Trust::Credential {
        session_binding = info
            .session
            .as_deref()
            .map(|session| session_hash(&pepper, session));
        secret_binding = info
            .session_secret
            .as_deref()
            .map(|secret| secret_hash(&pepper, secret));

        let existing = match state.store.get_agent(id).await {
            Ok(record) => record,
            Err(err) => {
                tracing::error!(%err, "failed to load session binding");
                return Err(HelloFailure::new(
                    ErrorCode::Internal,
                    "failed to load session binding",
                ));
            }
        };
        if let Some(record) = existing {
            let session_ok = record.session_hash.as_deref().is_some_and(|bound| {
                session_binding
                    .as_deref()
                    .is_some_and(|proof| ct_eq_hash(proof, bound))
            });
            let secret_ok = record.session_secret_hash.as_deref().is_some_and(|bound| {
                secret_binding
                    .as_deref()
                    .is_some_and(|proof| ct_eq_hash(proof, bound))
            });
            if record.address != address {
                // A renamed reconnect must prove it belongs to the bound
                // session before the address map moves. A bare public uuid is
                // not proof.
                if !(session_ok || secret_ok) {
                    return Err(HelloFailure::new(
                        ErrorCode::AddressInUse,
                        "address migration requires the bound session proof",
                    ));
                }
            }
            if let Some(bound) = record.session_hash.as_deref() {
                match session_binding.as_deref() {
                    Some(proof) if ct_eq_hash(proof, bound) => {}
                    _ => {
                        return Err(HelloFailure::new(
                            ErrorCode::AddressInUse,
                            "address is bound to another session",
                        ));
                    }
                }
            }
            if let Some(bound) = record.session_secret_hash.as_deref() {
                match secret_binding.as_deref() {
                    Some(proof) if ct_eq_hash(proof, bound) => {}
                    _ => {
                        return Err(HelloFailure::new(
                            ErrorCode::SessionMismatch,
                            "session secret does not match the binding",
                        ));
                    }
                }
            }
            if session_binding.is_none() {
                session_binding = record.session_hash.clone();
            }
            if secret_binding.is_none() {
                secret_binding = record.session_secret_hash.clone();
            }
            // Move the address map if this is a rename-style reconnect, but
            // only when the old address still belongs to this id.
            if record.address != address
                && state.identities.get(&record.address).map(|entry| *entry) == Some(id)
            {
                state.identities.remove(&record.address);
            }
        }
        if session_binding.is_none() && secret_binding.is_none() {
            let secret = crate::auth::new_token("cms_");
            secret_binding = Some(secret_hash(&pepper, &secret));
            issued_secret = Some(secret);
        }
    }

    if state.kicks.contains_key(&address) || state.kicks.contains_key(&id.to_string()) {
        return Err(HelloFailure::new(
            ErrorCode::Kicked,
            "this address was kicked by the operator",
        ));
    }
    state.identities.insert(address.clone(), id);

    if let Some(previous) = state.registry.evict(id) {
        tracing::info!(
            agent = %address,
            old_connection = %previous.conn_id,
            "new connection took over agent id"
        );
    }

    let role = auth.role().ceiling(requested_role);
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
    if let AuthKind::Token(record) = auth {
        if let Some(old_id) = replaced_old_id {
            state.proxies.relink_token(
                &record.hmac_sha256,
                old_id,
                id,
                info.session.as_deref(),
            );
        }
        state
            .proxies
            .link_token(&record.hmac_sha256, id, info.session.as_deref());
    }
    Ok(Registered {
        id,
        entry,
        session_secret: issued_secret,
        session_hash: session_binding,
        session_secret_hash: secret_binding,
    })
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
    requested_role: Option<Role>,
    replace_session: bool,
    previous_session: Option<String>,
    previous_session_secret: Option<String>,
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

    // The revision carries the secret in `token`. The legacy `credential`
    // field is parsed for compatibility but ignored.
    let raw_token = hello.token.as_str();

    let (trust, shared_token) = {
        let auth = state
            .auth
            .read()
            .map_err(|_| HelloFailure::new(ErrorCode::Internal, "auth state poisoned"))?;
        (auth.trust, auth.token.clone())
    };

    let auth = match (hello.protocol, trust) {
        (PROTOCOL_VERSION, Trust::Credential) => {
            return Err(HelloFailure::new(
                ErrorCode::ProtocolMismatch,
                "credential trust requires protocol 2",
            ));
        }
        (PROTOCOL_VERSION, Trust::Shared) | (PROTOCOL_VERSION_V2, Trust::Shared) => {
            if !raw_token.is_empty() && ct_eq_str(raw_token, &shared_token) {
                AuthKind::Shared
            } else if let Some(record) = launch_token(state, raw_token, &hello.agent.address()) {
                // A proxy-issued child token is always a member, even in
                // shared mode. This is what keeps host-launched children from
                // inheriting the leader role.
                AuthKind::Token(record)
            } else {
                return Err(HelloFailure::new(ErrorCode::Unauthorized, "invalid token"));
            }
        }
        (PROTOCOL_VERSION_V2, Trust::Credential) => {
            if raw_token.is_empty() {
                return Err(HelloFailure::new(ErrorCode::Unauthorized, "invalid token"));
            }
            AuthKind::Token(verify_token(state, raw_token, &hello.agent.address())?)
        }
        _ => unreachable!("protocol version already validated"),
    };

    let codec = Codec::negotiate(&hello.codecs)
        .map_err(|message| HelloFailure::new(ErrorCode::UnsupportedCodec, message))?;
    validate_agent_info(&hello.agent)
        .map_err(|message| HelloFailure::new(ErrorCode::InvalidFrame, message))?;
    for room in &hello.agent.rooms {
        validate_room_name(room)
            .map_err(|message| HelloFailure::new(ErrorCode::InvalidFrame, message))?;
    }
    Ok(AcceptedHello {
        codec,
        agent: hello.agent,
        protocol: hello.protocol,
        auth,
        requested_role: hello.requested_role,
        replace_session: hello.replace_session,
        previous_session: hello.previous_session,
        previous_session_secret: hello.previous_session_secret,
    })
}

/// Verify a role token against the configured token records. The raw token is
/// never stored; only its HMAC under the server pepper is compared.
fn launch_token(state: &AppState, raw: &str, address: &str) -> Option<TokenRecord> {
    if raw.is_empty() {
        return None;
    }
    let pepper = state.auth.read().ok()?.pepper.clone();
    let hash = credential_hash(&pepper, raw);
    let launch = state.proxies.launch_for_token_hash(&hash)?;
    if launch.state == crate::proxy::Lifecycle::Failed {
        return None;
    }
    // The child token is scoped to the launch identity; it cannot be used to
    // register an arbitrary address.
    if format!("{}/{}/{}", launch.machine, launch.harness, launch.name) != address {
        return None;
    }
    Some(TokenRecord {
        id: launch.launch_id,
        role: Role::Member,
        hmac_sha256: hash,
        revoked: false,
    })
}

fn verify_token(state: &AppState, raw: &str, address: &str) -> Result<TokenRecord, HelloFailure> {
    let auth_state = state
        .auth
        .read()
        .map_err(|_| HelloFailure::new(ErrorCode::Internal, "auth state poisoned"))?;
    if let Some(record) = auth_state.find_token(raw) {
        if record.revoked {
            return Err(HelloFailure::new(ErrorCode::TokenRevoked, "token revoked"));
        }
        return Ok(record.clone());
    }
    drop(auth_state);
    if let Some(record) = launch_token(state, raw, address) {
        return Ok(record);
    }
    Err(HelloFailure::new(ErrorCode::Unauthorized, "invalid token"))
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
        ClientFrame::Status { status } => {
            entry.set_status(status);
            state.events.push(
                entry.id,
                "agent.status",
                "hub",
                serde_json::json!({
                    "status": status,
                    "address": entry.address,
                }),
            );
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

            if !acked.is_empty() || !effective.is_empty() {
                state.events.push(
                    entry.id,
                    "message.acked",
                    "hub",
                    serde_json::json!({
                        "ids": acked,
                        "rooms": effective,
                    }),
                );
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
            // Allow takeover if the occupant is offline (not in the live registry).
            // This lets a session reconnect to its own address after a disconnect
            // even if the Hub still holds the stale identity entry.
            if state.registry.get(existing).is_some() {
                Err(HubError::NameTaken(address.clone()))
            } else {
                state.identities.insert(address.clone(), entry.id);
                Ok(())
            }
        } else {
            state.identities.remove(&previous_address);
            state.identities.insert(address.clone(), entry.id);
            match state.store.get_agent(entry.id).await {
                Err(err) => Err(HubError::Internal(err.to_string())),
                Ok(existing) => {
                    let mut record = existing.unwrap_or_else(|| {
                        AgentRecord::from_info(entry.id, &info).with_roles(entry.role, Role::Member)
                    });
                    // Rename updates only the address metadata; the session
                    // binding, role, and canonical flag must survive.
                    record.address = address.clone();
                    record.machine = info.machine.clone();
                    record.harness = info.harness.clone();
                    record.name = info.name.clone();
                    record.last_seen = now_ms();
                    let stored = state
                        .store
                        .remember_agent(record)
                        .await
                        .map_err(|err| HubError::Internal(err.to_string()));
                    if stored.is_ok() {
                        state.proxies.update_launch_identity(
                            entry.id,
                            &info.machine,
                            &info.harness,
                            &info.name,
                        );
                    }
                    stored
                }
            }
        }
    };

    match outcome {
        Ok(()) => {
            state.events.push(
                entry.id,
                "agent.renamed",
                "hub",
                serde_json::json!({
                    "previous_address": previous_address,
                    "address": address,
                    "old_name": entry.info.name,
                    "new_name": info.name,
                }),
            );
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
            let (wakeable, host) = crate::proxy::wake_metadata(&state.proxies, record.id);
            LookupMatch {
                online: state.registry.get(record.id).is_some(),
                id: record.id,
                address: record.address,
                machine: record.machine,
                harness: record.harness,
                name: record.name,
                role: record.role.effective(),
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
    state.auth_conns.remove(&entry.conn_id);
    let _ = state.registry.disconnect(entry.id, entry.conn_id);

    // Emit agent.disconnected event for the UI timeline.
    state.events.push(
        entry.id,
        "agent.disconnected",
        "hub",
        serde_json::json!({ "address": entry.address }),
    );

    let _gate = state.identity_gate.lock().await;
    if let Some(current) = state.registry.get(entry.id)
        && current.conn_id != entry.conn_id
    {
        return;
    }
    state.rooms.remove_agent(entry.id);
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
