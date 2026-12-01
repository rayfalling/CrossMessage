//! Leader control plane for `cm-proxy`: create, stop, and wake sessions.

use std::collections::HashMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use uuid::Uuid;

use crate::AppState;
use crate::auth::{Role, credential_hash, new_credential, new_token};
use crate::error::HubError;
use crate::http::{error_response, require_leader};
use crate::proxy::{HubProxyFrame, LaunchRecord, Lifecycle};

#[derive(Debug, Deserialize)]
pub struct CreateRequest {
    pub machine: String,
    pub harness: String,
    pub cwd: String,
    pub prompt: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub params: HashMap<String, String>,
    #[serde(default)]
    pub rooms: Vec<String>,
    #[serde(default)]
    pub room: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
}

pub async fn create(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<CreateRequest>,
) -> Response {
    let identity = match require_leader(&state, &headers).await {
        Ok(identity) => identity,
        Err(err) => return error_response(&err),
    };
    if request.machine.trim().is_empty()
        || request.harness.trim().is_empty()
        || request.cwd.trim().is_empty()
        || request.prompt.trim().is_empty()
    {
        return error_response(&HubError::InvalidFrame(
            "machine, harness, cwd, and prompt are required".to_string(),
        ));
    }
    let Some(proxy) = state.proxies.find_by_machine(&request.machine) else {
        return error_response(&HubError::ProxyOffline);
    };
    if !proxy.supports(&request.harness) {
        return error_response(&HubError::HarnessUnsupported);
    }

    // Automatic create only accepts a workspace whose existing sessions have
    // the same token role (the child token is member). Manual mixed-role
    // sessions are the operator's deliberate choice and are not checked here.
    match state.store.all_agent_records().await {
        Ok(records) => {
            for record in records {
                if !record.released
                    && record.cwd.as_deref() == Some(request.cwd.as_str())
                    && record.token_role.effective() != Role::Member
                {
                    return error_response(&HubError::WorkspaceConflict);
                }
            }
        }
        Err(err) => {
            tracing::error!(%err, "failed to check workspace roles");
            return error_response(&HubError::Internal("workspace check failed".to_string()));
        }
    }

    let rate_key = match identity.token_id {
        Some(id) => format!("token:{id}"),
        None => "shared".to_string(),
    };
    if !state.cfg.create_rate_limit.is_zero() {
        let now = crate::util::now_ms();
        if let Some(previous) = state.create_limits.get(&rate_key).map(|entry| *entry)
            && now - previous < state.cfg.create_rate_limit.as_millis() as i64
        {
            return error_response(&HubError::RateLimited);
        }
        state.create_limits.insert(rate_key, now);
    }

    let pepper = match state.auth.read() {
        Ok(auth) => auth.pepper.clone(),
        Err(_) => {
            return error_response(&HubError::Internal("auth state poisoned".to_string()));
        }
    };
    let launch_id = Uuid::now_v7();
    let child_token = new_credential();
    let token_hash = credential_hash(&pepper, &child_token);
    let session_secret = new_token("cms_");
    let name = request
        .name
        .clone()
        .unwrap_or_else(|| format!("{}-{}", request.harness, &launch_id.to_string()[..8]));
    let rooms = if let Some(room) = request.room.clone() {
        vec![room]
    } else {
        request.rooms.clone()
    };
    let address = format!("{}/{}/{}", request.machine, request.harness, name);
    if let Err(message) = crate::protocol::validate_address(&address) {
        return error_response(&HubError::InvalidFrame(message));
    }
    for room in &rooms {
        if let Err(message) = crate::protocol::validate_room_name(room) {
            return error_response(&HubError::InvalidFrame(message));
        }
    }
    if state.identities.contains_key(&address) {
        return error_response(&HubError::NameTaken(address));
    }
    let request_id = Uuid::now_v7();
    let launch = LaunchRecord {
        launch_id,
        proxy_id: proxy.proxy_id,
        agent_id: None,
        machine: request.machine.clone(),
        harness: request.harness.clone(),
        name: name.clone(),
        cwd: request.cwd.clone(),
        room: rooms.first().cloned(),
        rooms: rooms.clone(),
        token_hash,
        session_secret: session_secret.clone(),
        session: None,
        created_at: crate::util::now_ms(),
        state: Lifecycle::Accepted,
    };
    state.proxies.insert_launch(launch);

    let mut params = request.params.clone();
    if let Some(raw_model) = request.model.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        if raw_model.len() > 128
            || raw_model.starts_with('-')
            || raw_model.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            return error_response(&HubError::InvalidFrame(
                "model must be 1..=128 non-whitespace characters and not start with '-'".to_string(),
            ));
        }
        params
            .entry("model".to_string())
            .or_insert_with(|| raw_model.to_string());
    }

    let frame = HubProxyFrame::ProxyCmd {
        request_id,
        command: "create".to_string(),
        launch_id,
        harness: Some(request.harness.clone()),
        template: None,
        cwd: Some(request.cwd.clone()),
        prompt: Some(request.prompt.clone()),
        params,
        rooms: rooms.clone(),
        room: request.room.clone(),
        token: Some(child_token),
        session_secret: Some(session_secret),
        session: None,
        agent: Some(serde_json::json!({
            "machine": request.machine,
            "harness": request.harness,
            "name": name,
            "rooms": rooms,
        })),
        text: None,
    };
    if !state.proxies.send(proxy.proxy_id, &frame) {
        state.proxies.remove_launch(launch_id);
        return error_response(&HubError::ProxyOffline);
    }

    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "launch_id": launch_id,
            "request_id": request_id,
            "proxy_id": proxy.proxy_id,
            "state": "accepted",
            "server_time": crate::util::now_ms(),
        })),
    )
        .into_response()
}

pub async fn stop(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(launch_id): Path<Uuid>,
) -> Response {
    if let Err(err) = require_leader(&state, &headers).await {
        return error_response(&err);
    }
    let Some(launch) = state.proxies.get_launch(launch_id) else {
        return error_response(&HubError::UnknownAgent(launch_id.to_string()));
    };
    let frame = HubProxyFrame::ProxyCmd {
        request_id: Uuid::now_v7(),
        command: "stop".to_string(),
        launch_id,
        harness: None,
        template: None,
        cwd: None,
        prompt: None,
        params: HashMap::new(),
        rooms: Vec::new(),
        room: None,
        token: None,
        session_secret: None,
        session: None,
        agent: None,
        text: None,
    };
    if !state.proxies.send(launch.proxy_id, &frame) {
        return error_response(&HubError::ProxyOffline);
    }
    Json(serde_json::json!({"stopping": true, "launch_id": launch_id})).into_response()
}

/// Default prompt sent on `wake` when the caller does not provide one.
/// Instructs the resumed agent to check for pending work and wait for user
/// input instead of exiting when previous tasks are already complete.
pub const DEFAULT_WAKE_PROMPT: &str = "You have been woken up. Check your CrossMessage inbox (cm_inbox) and continue any unfinished tasks. If all previous tasks are complete and there are no pending messages, do not exit; report that you are ready and wait for user input or new instructions.";

#[derive(Debug, Default, Deserialize)]
pub struct WakeRequest {
    #[serde(default)]
    pub prompt: Option<String>,
}

pub async fn wake(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(agent_id): Path<Uuid>,
    body: Option<Json<WakeRequest>>,
) -> Response {
    if let Err(err) = require_leader(&state, &headers).await {
        return error_response(&err);
    }
    if state.registry.get(agent_id).is_some() {
        return error_response(&HubError::AlreadyOnline);
    }
    let Some(launch) = state.proxies.launch_for_agent(agent_id) else {
        return error_response(&HubError::NotWakeable);
    };
    let agent = match state.store.get_agent(agent_id).await {
        Ok(Some(record)) => record,
        Ok(None) => return error_response(&HubError::NotWakeable),
        Err(err) => {
            tracing::error!(%err, "failed to load wake target");
            return error_response(&HubError::Internal("wake failed".to_string()));
        }
    };
    let session = launch.session.clone().or(agent.session.clone());
    if session.is_none() {
        return error_response(&HubError::NotWakeable);
    }
    if launch.state == Lifecycle::Failed {
        return error_response(&HubError::NotWakeable);
    }
    if matches!(launch.state, Lifecycle::Starting | Lifecycle::Running) {
        return error_response(&HubError::AlreadyOnline);
    }
    let pepper = match state.auth.read() {
        Ok(auth) => auth.pepper.clone(),
        Err(_) => {
            return error_response(&HubError::Internal("auth state poisoned".to_string()));
        }
    };
    // Reissue the child token on every wake. The proxy overrides CM_TOKEN for
    // the resumed process, so a proxy restart does not need the old raw token.
    let child_token = new_credential();
    let new_hash = credential_hash(&pepper, &child_token);
    let old_hash = launch.token_hash.clone();
    if !state
        .proxies
        .update_launch_token(launch.launch_id, new_hash)
    {
        return error_response(&HubError::NotWakeable);
    }
    let wake_prompt = body
        .and_then(|Json(req)| req.prompt)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_WAKE_PROMPT.to_string());
    let frame = HubProxyFrame::ProxyCmd {
        request_id: Uuid::now_v7(),
        command: "wake".to_string(),
        launch_id: launch.launch_id,
        harness: Some(agent.harness.clone()),
        template: None,
        cwd: Some(launch.cwd.clone()),
        prompt: Some(wake_prompt),
        params: HashMap::new(),
        rooms: launch.rooms.clone(),
        room: launch.room.clone(),
        token: Some(child_token),
        session_secret: Some(launch.session_secret.clone()),
        session,
        agent: Some(serde_json::json!({
            "machine": agent.machine,
            "harness": agent.harness,
            "name": agent.name,
            "id": agent_id,
            "rooms": launch.rooms,
        })),
        text: None,
    };
    if !state.proxies.send(launch.proxy_id, &frame) {
        state
            .proxies
            .update_launch_token(launch.launch_id, old_hash);
        return error_response(&HubError::ProxyOffline);
    }
    Json(serde_json::json!({
        "wake_requested": true,
        "agent_id": agent_id,
        "launch_id": launch.launch_id,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct InputRequest {
    pub text: String,
}

/// `POST /api/launches/:launch_id/input` — inject text into a PTY-backed launch.
/// Requires leader token. The proxy rejects if the harness was not started with `pty = true`.
pub async fn input(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(launch_id): Path<Uuid>,
    Json(request): Json<InputRequest>,
) -> Response {
    if let Err(err) = require_leader(&state, &headers).await {
        return error_response(&err);
    }
    if request.text.is_empty() {
        return error_response(&HubError::InvalidFrame("text must not be empty".to_string()));
    }
    let Some(launch) = state.proxies.get_launch(launch_id) else {
        return error_response(&HubError::UnknownAgent(launch_id.to_string()));
    };
    let input_text = request.text.clone();
    let frame = HubProxyFrame::ProxyCmd {
        request_id: Uuid::now_v7(),
        command: "input".to_string(),
        launch_id,
        harness: None,
        template: None,
        cwd: None,
        prompt: None,
        params: HashMap::new(),
        rooms: Vec::new(),
        room: None,
        token: None,
        session_secret: None,
        session: None,
        agent: None,
        text: Some(request.text),
    };
    if !state.proxies.send(launch.proxy_id, &frame) {
        return error_response(&HubError::ProxyOffline);
    }
    if let Some(agent_id) = launch.agent_id {
        let truncated = input_text.len() > 16384;
        let text = if truncated {
            let mut end = 16384;
            while end > 0 && !input_text.is_char_boundary(end) {
                end -= 1;
            }
            &input_text[..end]
        } else {
            input_text.as_str()
        };
        state.events.push(
            agent_id,
            "operator.input",
            "hub",
            serde_json::json!({
                "launch_id": launch_id,
                "text": text,
                "truncated": truncated,
            }),
        );
    }
    Json(serde_json::json!({"accepted": true, "launch_id": launch_id})).into_response()
}
