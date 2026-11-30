//! Loopback-only operator endpoints used by `cmctl`.
//!
//! Every route requires the local `admin.secret`. The listener is normally
//! bound to loopback; deployments that expose the Hub must also keep these
//! routes unreachable from remote peers.

use std::collections::HashSet;
use std::sync::Arc;

use axum::Json;
use axum::extract::ws::Message;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use uuid::Uuid;

use crate::AppState;
use crate::auth::AuthState;
use crate::config::{Config, Overrides};
use crate::error::{ErrorCode, HubError};
use crate::http::error_response;
use crate::net::ws::Outbound;
use crate::protocol::{ServerFrame, WireFrame};
use crate::util::ct_eq_str;

fn require_admin_secret(state: &AppState, headers: &HeaderMap) -> Result<(), HubError> {
    let Some(value) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    else {
        return Err(HubError::Unauthorized);
    };
    let Some((scheme, token)) = value.split_once(' ') else {
        return Err(HubError::Unauthorized);
    };
    if scheme.eq_ignore_ascii_case("bearer") && ct_eq_str(token, &state.admin_secret) {
        Ok(())
    } else {
        Err(HubError::Unauthorized)
    }
}

fn persist_kicks(state: &AppState) {
    let keys: Vec<String> = state
        .kicks
        .iter()
        .map(|entry| entry.key().clone())
        .collect();
    let path = state.cfg.data_dir.join("kicks.json");
    let tmp = state.cfg.data_dir.join("kicks.json.tmp");
    let result = serde_json::to_vec(&keys)
        .map_err(|err| err.to_string())
        .and_then(|bytes| std::fs::write(&tmp, bytes).map_err(|err| err.to_string()))
        .and_then(|_| std::fs::rename(&tmp, &path).map_err(|err| err.to_string()));
    if let Err(err) = result {
        tracing::warn!(%err, "failed to persist kick blocks");
    }
}

/// `GET /_admin/agents` — agents plus proxy launches for the CLI.
pub async fn agents(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(err) = require_admin_secret(&state, &headers) {
        return error_response(&err);
    }
    let records = match state.store.all_agent_records().await {
        Ok(records) => records,
        Err(err) => {
            tracing::error!(%err, "failed to list agents");
            return error_response(&HubError::Internal("agent list failed".to_string()));
        }
    };
    let agents: Vec<serde_json::Value> = records
        .into_iter()
        .filter(|record| record.canonical && !record.released)
        .map(|record| {
            serde_json::json!({
                "id": record.id,
                "address": record.address,
                "machine": record.machine,
                "harness": record.harness,
                "name": record.name,
                "role": record.role.effective(),
                "token_role": record.token_role.effective(),
                "online": state.registry.get(record.id).is_some(),
                "last_seen": record.last_seen,
            })
        })
        .collect();
    Json(serde_json::json!({
        "agents": agents,
        "launches": state
            .proxies
            .launches()
            .iter()
            .map(crate::proxy::LaunchRecord::public_json)
            .collect::<Vec<_>>(),
        "server_time": crate::util::now_ms(),
    }))
    .into_response()
}

fn disconnect_revoked(state: &AppState) {
    let (active_tokens, active_proxies) = {
        let Ok(auth) = state.auth.read() else {
            return;
        };
        if auth.trust != crate::auth::Trust::Credential {
            return;
        }
        let tokens: HashSet<Uuid> = auth
            .tokens
            .iter()
            .filter(|token| !token.revoked)
            .map(|token| token.id)
            .collect();
        let proxies: HashSet<Uuid> = auth
            .proxies
            .iter()
            .filter(|proxy| !proxy.revoked)
            .map(|proxy| proxy.id)
            .collect();
        (tokens, proxies)
    };

    let connections: Vec<(Uuid, (Uuid, Option<Uuid>))> = state
        .auth_conns
        .iter()
        .map(|entry| (*entry.key(), *entry.value()))
        .collect();
    for (conn_id, (agent_id, token_id)) in connections {
        let Some(token_id) = token_id else {
            // A shared-token leader connection is not valid once the Hub
            // switches to credential trust.
            if let Some(entry) = state.registry.get(agent_id)
                && entry.conn_id == conn_id
            {
                let frame = ServerFrame::Error {
                    code: ErrorCode::TokenRevoked,
                    message: "shared token is no longer accepted".to_string(),
                };
                if let Ok(wire) = WireFrame::new(entry.codec, &frame) {
                    let _ = entry.tx.try_send(Outbound::closing_frame(wire));
                }
                entry.cancel.cancel();
            }
            state.auth_conns.remove(&conn_id);
            continue;
        };
        if active_tokens.contains(&token_id) || state.proxies.get_launch(token_id).is_some() {
            continue;
        }
        if let Some(entry) = state.registry.get(agent_id)
            && entry.conn_id == conn_id
        {
            let frame = ServerFrame::Error {
                code: ErrorCode::TokenRevoked,
                message: "token revoked".to_string(),
            };
            if let Ok(wire) = WireFrame::new(entry.codec, &frame) {
                let _ = entry.tx.try_send(Outbound::closing_frame(wire));
            }
            entry.cancel.cancel();
        }
        state.auth_conns.remove(&conn_id);
    }

    for proxy in state.proxies.connections() {
        if active_proxies.contains(&proxy.proxy_id) {
            continue;
        }
        let frame = serde_json::json!({
            "t": "error",
            "code": "token_revoked",
            "message": "proxy token revoked",
        });
        let _ = proxy.tx.try_send(Message::Text(frame.to_string().into()));
        proxy.cancel.cancel();
    }
}

/// `POST /_admin/reload` — re-read the configuration file and swap the auth
/// state. Limits and the bind address require a restart.
#[derive(Debug, Default, Deserialize)]
pub struct ReloadRequest {
    #[serde(default)]
    pub checksum: Option<String>,
}

pub async fn reload(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Option<Json<ReloadRequest>>,
) -> Response {
    if let Err(err) = require_admin_secret(&state, &headers) {
        return error_response(&err);
    }
    let Some(path) = state.cfg.config_path.clone() else {
        return error_response(&HubError::InvalidFrame(
            "the Hub was started without a config file; reload is unavailable".to_string(),
        ));
    };
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(err) => {
            return error_response(&HubError::InvalidFrame(format!(
                "reload read failed: {err}"
            )));
        }
    };
    if let Some(checksum) = body.as_ref().and_then(|body| body.checksum.as_deref()) {
        use sha2::{Digest, Sha256};
        let actual = hex::encode(Sha256::digest(&bytes));
        if actual != checksum {
            return error_response(&HubError::InvalidFrame(
                "configuration checksum mismatch; another writer changed the file".to_string(),
            ));
        }
    }
    let cfg = match Config::load(Some(path.as_path()), Overrides::default()) {
        Ok(cfg) => cfg,
        Err(err) => {
            return error_response(&HubError::InvalidFrame(format!("reload failed: {err}")));
        }
    };
    let next = AuthState::from_parts(
        cfg.trust,
        cfg.token.clone(),
        cfg.pepper.clone(),
        cfg.tokens.clone(),
        cfg.proxies.clone(),
    );
    match state.auth.write() {
        Ok(mut auth) => *auth = next,
        Err(_) => {
            return error_response(&HubError::Internal("auth state poisoned".to_string()));
        }
    }
    disconnect_revoked(&state);
    Json(serde_json::json!({"reloaded": true, "config": path.display().to_string()}))
        .into_response()
}

#[derive(Debug, Deserialize)]
pub struct TargetRequest {
    pub target: String,
}

async fn resolve_target(state: &AppState, target: &str) -> Option<(Uuid, String)> {
    if let Ok(id) = target.parse::<Uuid>() {
        if let Some(summary) = state
            .registry
            .summaries()
            .into_iter()
            .find(|agent| agent.id == id)
        {
            return Some((id, summary.address));
        }
        if let Ok(Some(record)) = state.store.get_agent(id).await {
            return Some((id, record.address));
        }
    }
    if let Ok(records) = state.store.all_agent_records().await
        && let Some(record) = records
            .into_iter()
            .filter(|record| record.canonical)
            .find(|record| record.address == target)
    {
        return Some((record.id, record.address));
    }
    state
        .registry
        .summaries()
        .into_iter()
        .find(|agent| agent.address == target)
        .map(|agent| (agent.id, agent.address))
}

/// `POST /_admin/kick` — disconnect one address/uuid and block its reconnect.
pub async fn kick(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<TargetRequest>,
) -> Response {
    if let Err(err) = require_admin_secret(&state, &headers) {
        return error_response(&err);
    }
    let (id, address) = match resolve_target(&state, &request.target).await {
        Some(value) => value,
        None => (Uuid::nil(), request.target.clone()),
    };
    state.kicks.insert(address.clone(), ());
    if !id.is_nil() {
        state.kicks.insert(id.to_string(), ());
        if let Some(entry) = state.registry.get(id) {
            let frame = ServerFrame::Error {
                code: ErrorCode::Kicked,
                message: "kicked by the operator".to_string(),
            };
            if let Ok(wire) = WireFrame::new(entry.codec, &frame) {
                let _ = entry.tx.try_send(Outbound::closing_frame(wire));
            }
            entry.cancel.cancel();
        }
    }
    persist_kicks(&state);
    Json(serde_json::json!({"kicked": true, "target": request.target})).into_response()
}

/// `POST /_admin/unkick` — clear a persistent kick block.
pub async fn unkick(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<TargetRequest>,
) -> Response {
    if let Err(err) = require_admin_secret(&state, &headers) {
        return error_response(&err);
    }
    let resolved = resolve_target(&state, &request.target).await;
    state.kicks.remove(&request.target);
    if let Some((id, address)) = resolved {
        state.kicks.remove(&id.to_string());
        state.kicks.remove(&address);
    } else if let Ok(id) = request.target.parse::<Uuid>() {
        state.kicks.remove(&id.to_string());
    }
    persist_kicks(&state);
    Json(serde_json::json!({"unkicked": true, "target": request.target})).into_response()
}

/// `POST /_admin/release` — free an offline address binding.
pub async fn release(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<TargetRequest>,
) -> Response {
    if let Err(err) = require_admin_secret(&state, &headers) {
        return error_response(&err);
    }
    let Some((id, address)) = resolve_target(&state, &request.target).await else {
        return error_response(&HubError::UnknownAgent(request.target.clone()));
    };
    if state.registry.get(id).is_some() {
        return error_response(&HubError::AgentOnline);
    }
    let found = match state.store.get_agent(id).await {
        Ok(Some(mut record)) => {
            record.canonical = false;
            record.released = true;
            record.session_hash = None;
            record.session_secret_hash = None;
            if let Err(err) = state.store.remember_agent(record).await {
                tracing::warn!(%err, "failed to persist released agent");
            }
            true
        }
        Ok(None) => false,
        Err(err) => {
            tracing::error!(%err, "failed to load released agent");
            return error_response(&HubError::Internal("release failed".to_string()));
        }
    };
    state.proxies.remove_launches_for_agent(id);
    state.identities.remove(&address);
    Json(serde_json::json!({"released": true, "agent_id": id, "found": found})).into_response()
}

/// `POST /_admin/reset-session` — clear a session binding, keeping the id.
pub async fn reset_session(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<TargetRequest>,
) -> Response {
    if let Err(err) = require_admin_secret(&state, &headers) {
        return error_response(&err);
    }
    let Some((id, _)) = resolve_target(&state, &request.target).await else {
        return error_response(&HubError::UnknownAgent(request.target.clone()));
    };
    if state.registry.get(id).is_some() {
        return error_response(&HubError::AgentOnline);
    }
    let mut record = match state.store.get_agent(id).await {
        Ok(Some(record)) => record,
        Ok(None) => return error_response(&HubError::UnknownAgent(request.target.clone())),
        Err(err) => {
            tracing::error!(%err, "failed to load session binding");
            return error_response(&HubError::Internal("reset failed".to_string()));
        }
    };
    record.session_hash = None;
    record.session_secret_hash = None;
    if let Err(err) = state.store.remember_agent(record).await {
        tracing::error!(%err, "failed to persist reset session");
        return error_response(&HubError::Internal("reset failed".to_string()));
    }
    Json(serde_json::json!({"reset": true, "agent_id": id})).into_response()
}

/// `POST /_admin/reissue-session` — issue a new headless secret, same id.
pub async fn reissue_session(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<TargetRequest>,
) -> Response {
    if let Err(err) = require_admin_secret(&state, &headers) {
        return error_response(&err);
    }
    let Some((id, _)) = resolve_target(&state, &request.target).await else {
        return error_response(&HubError::UnknownAgent(request.target.clone()));
    };
    let pepper = match state.auth.read() {
        Ok(auth) => auth.pepper.clone(),
        Err(_) => return error_response(&HubError::Internal("auth state poisoned".to_string())),
    };
    let mut record = match state.store.get_agent(id).await {
        Ok(Some(record)) => record,
        Ok(None) => return error_response(&HubError::UnknownAgent(request.target.clone())),
        Err(err) => {
            tracing::error!(%err, "failed to load session binding");
            return error_response(&HubError::Internal("reissue failed".to_string()));
        }
    };
    let secret = crate::auth::new_token("cms_");
    record.session_secret_hash = Some(crate::auth::secret_hash(&pepper, &secret));
    if let Err(err) = state.store.remember_agent(record).await {
        tracing::error!(%err, "failed to persist reissued session");
        return error_response(&HubError::Internal("reissue failed".to_string()));
    }
    Json(serde_json::json!({"agent_id": id, "session_secret": secret})).into_response()
}

#[derive(Debug, Deserialize)]
pub struct MoveRequest {
    pub target: String,
    pub machine: String,
    pub harness: String,
    #[serde(default)]
    pub name: Option<String>,
}

/// `POST /_admin/move` — change machine/harness (and optionally name) for an
/// offline agent while preserving its id.
pub async fn move_agent(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<MoveRequest>,
) -> Response {
    if let Err(err) = require_admin_secret(&state, &headers) {
        return error_response(&err);
    }
    let Some((id, old_address)) = resolve_target(&state, &request.target).await else {
        return error_response(&HubError::UnknownAgent(request.target.clone()));
    };
    if state.registry.get(id).is_some() {
        return error_response(&HubError::AgentOnline);
    }
    let mut record = match state.store.get_agent(id).await {
        Ok(Some(record)) => record,
        Ok(None) => return error_response(&HubError::UnknownAgent(request.target.clone())),
        Err(err) => {
            tracing::error!(%err, "failed to load moved agent");
            return error_response(&HubError::Internal("move failed".to_string()));
        }
    };
    let name = request.name.unwrap_or_else(|| record.name.clone());
    let new_address = format!("{}/{}/{}", request.machine, request.harness, name);
    if let Err(message) = crate::protocol::validate_address(&new_address) {
        return error_response(&HubError::InvalidFrame(message));
    }
    if let Some(existing) = state.identities.get(&new_address).map(|entry| *entry)
        && existing != id
    {
        return error_response(&HubError::NameTaken(new_address));
    }
    state.identities.remove(&old_address);
    state.identities.insert(new_address.clone(), id);
    record.address = new_address.clone();
    record.machine = request.machine;
    record.harness = request.harness;
    record.name = name;
    if let Err(err) = state.store.remember_agent(record).await {
        tracing::error!(%err, "failed to persist moved agent");
        return error_response(&HubError::Internal("move failed".to_string()));
    }
    Json(serde_json::json!({"moved": true, "agent_id": id, "address": new_address})).into_response()
}

/// `GET /_admin/launches/{id}` — one launch record (CLI convenience).
pub async fn launch(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(launch_id): Path<Uuid>,
) -> Response {
    if let Err(err) = require_admin_secret(&state, &headers) {
        return error_response(&err);
    }
    match state.proxies.get_launch(launch_id) {
        Some(launch) => Json(serde_json::json!({"launch": launch.public_json()})).into_response(),
        None => error_response(&HubError::UnknownAgent(launch_id.to_string())),
    }
}
