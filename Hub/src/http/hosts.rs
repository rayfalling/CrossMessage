//! Remote-host control plane: list hosts, launch/stop/wake (protocol v2, G6).

use std::collections::HashMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use uuid::Uuid;

use crate::AppState;
use crate::auth::{
    AuthorizationOrigin, AuthorizationRecord, CredentialRecord, Role, credential_hash,
    new_credential,
};
use crate::error::HubError;
use crate::host::LaunchRecord;
use crate::http::{authenticate, error_response, require_admin};
use crate::protocol::{
    AgentInfo, HostCommand, LaunchState, ServerFrame, validate_agent_info, validate_room_name,
};
use crate::store::AgentRecord;
use crate::util::now_ms;

/// `GET /api/hosts`
pub async fn list_hosts(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(err) = require_admin(&state, &headers).await {
        return error_response(&err);
    }
    let hosts: Vec<serde_json::Value> = state
        .hosts
        .iter()
        .map(|host| {
            serde_json::json!({
                "id": *host.key(),
                "address": host.address,
                "online": true,
                "templates": host.templates,
            })
        })
        .collect();
    Json(serde_json::json!({"hosts": hosts, "server_time": now_ms()})).into_response()
}

#[derive(Debug, Deserialize)]
pub struct LaunchRequest {
    pub template: String,
    #[serde(default)]
    pub room: Option<String>,
    #[serde(default)]
    pub params: HashMap<String, String>,
    #[serde(default)]
    pub label: Option<String>,
}

/// `POST /api/hosts/{host_id}/launches`
pub async fn launch(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(host_id): Path<Uuid>,
    Json(request): Json<LaunchRequest>,
) -> Response {
    let identity = match require_admin(&state, &headers).await {
        Ok(identity) => identity,
        Err(err) => return error_response(&err),
    };
    let Some(host) = state.hosts.get(&host_id).map(|host| host.clone()) else {
        return error_response(&HubError::HostOffline);
    };
    let Some(template) = host
        .templates
        .iter()
        .find(|template| template.name == request.template)
        .cloned()
    else {
        return error_response(&HubError::InvalidFrame(format!(
            "unknown template: {}",
            request.template
        )));
    };
    let room = request
        .room
        .clone()
        .or_else(|| template.rooms.first().cloned());
    if let Some(room) = &room {
        if let Err(message) = validate_room_name(room) {
            return error_response(&HubError::InvalidFrame(message));
        }
        if !template.rooms.iter().any(|allowed| allowed == room) {
            return error_response(&HubError::InvalidFrame(format!(
                "room {room:?} is not listed in template {}",
                template.name
            )));
        }
    }

    let launch_id = Uuid::now_v7();
    let short = &launch_id.to_string()[..8];
    let name = template
        .agent_name
        .as_deref()
        .map(|pattern| pattern.replace("{launch_id}", short))
        .unwrap_or_else(|| format!("{}-{short}", template.name));
    let address = format!("{}/{}/{}", template.machine, template.harness, name);
    let agent_info = AgentInfo {
        machine: template.machine.clone(),
        harness: template.harness.clone(),
        name,
        id: None,
        rooms: room.iter().cloned().collect(),
        session: None,
        cwd: None,
        ip: None,
        port: None,
        caps: vec!["file".to_string()],
    };
    if let Err(message) = validate_agent_info(&agent_info) {
        return error_response(&HubError::InvalidFrame(message));
    }

    let agent_id = {
        let _gate = state.identity_gate.lock().await;
        if let Some(existing) = state.identities.get(&address).map(|entry| *entry) {
            existing
        } else {
            let id = Uuid::now_v7();
            state.identities.insert(address.clone(), id);
            let record = AgentRecord::from_info(id, &agent_info);
            if let Err(err) = state.store.remember_agent(record).await {
                tracing::error!(%err, "failed to persist launch agent record");
                return error_response(&HubError::Internal(
                    "failed to persist launch agent".to_string(),
                ));
            }
            id
        }
    };
    if state.store.agent_exists(agent_id).await.unwrap_or(false) {
        // Reusing an existing address is allowed only if it is still free; the
        // identity map above handles the collision by returning the known id.
        if state.registry.get(agent_id).is_some() {
            return error_response(&HubError::NameTaken(address));
        }
    }

    let credential = new_credential();
    let credential_record = CredentialRecord {
        hash: credential_hash(&state.cfg.pepper, &credential),
        agent_id: Some(agent_id),
        address: Some(address.clone()),
        role: Role::Agent,
        created_at: now_ms(),
        expires_at: None,
        revoked: false,
    };
    if let Err(err) = state.store.upsert_credential(credential_record).await {
        tracing::error!(%err, "failed to issue launch credential");
        return error_response(&HubError::Internal(
            "failed to issue launch credential".to_string(),
        ));
    }
    let authorization = AuthorizationRecord {
        agent_id,
        authorized_at: now_ms(),
        authorized_by: identity
            .agent_id
            .map(|id| id.to_string())
            .unwrap_or_else(|| "shared-admin".to_string()),
        origin: AuthorizationOrigin::HostLaunch,
        revoked_at: None,
    };
    if let Err(err) = state.store.put_authorization(authorization).await {
        tracing::error!(%err, "failed to persist launch authorization");
    }

    let record = LaunchRecord {
        launch_id,
        host_id,
        agent_id,
        template: template.name.clone(),
        room: room.clone(),
        state: LaunchState::Accepted,
        pid: None,
        started_at: None,
        exit_code: None,
        message: request.label.clone(),
        created_at: now_ms(),
    };
    state.launches.insert(launch_id, record);

    let frame = ServerFrame::HostCmd {
        request_id: Uuid::now_v7(),
        command: HostCommand::Launch,
        launch_id,
        template: Some(template.name),
        room,
        params: request.params,
        agent: Some(AgentInfo {
            id: Some(agent_id),
            ..agent_info
        }),
        credential: Some(credential),
        session: None,
    };
    if !state.registry.push(host_id, &frame) {
        if let Some(mut record) = state.launches.get_mut(&launch_id) {
            record.state = LaunchState::Failed;
            record.message = Some("host connection is gone".to_string());
        }
        return error_response(&HubError::HostOffline);
    }

    state
        .store
        .audit(
            "host_launch_request",
            serde_json::json!({
                "host_id": host_id,
                "launch_id": launch_id,
                "agent_id": agent_id,
                "address": address,
                "template": record_template_name(&state, launch_id),
            }),
        )
        .await;

    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "launch_id": launch_id,
            "agent_id": agent_id,
            "state": LaunchState::Accepted,
        })),
    )
        .into_response()
}

fn record_template_name(state: &AppState, launch_id: Uuid) -> Option<String> {
    state
        .launches
        .get(&launch_id)
        .map(|record| record.template.clone())
}

/// `GET /api/hosts/{host_id}/launches`
pub async fn list_launches(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(host_id): Path<Uuid>,
) -> Response {
    if let Err(err) = require_admin(&state, &headers).await {
        return error_response(&err);
    }
    let launches: Vec<LaunchRecord> = state
        .launches
        .iter()
        .filter(|record| record.host_id == host_id)
        .map(|record| record.clone())
        .collect();
    Json(serde_json::json!({"launches": launches, "server_time": now_ms()})).into_response()
}

/// `POST /api/hosts/{host_id}/launches/{launch_id}/stop`
pub async fn stop(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((host_id, launch_id)): Path<(Uuid, Uuid)>,
) -> Response {
    if let Err(err) = require_admin(&state, &headers).await {
        return error_response(&err);
    }
    let Some(record) = state.launches.get(&launch_id).map(|record| record.clone()) else {
        return error_response(&HubError::UnknownAgent(launch_id.to_string()));
    };
    if record.host_id != host_id {
        return error_response(&HubError::UnknownAgent(launch_id.to_string()));
    }
    let frame = ServerFrame::HostCmd {
        request_id: Uuid::now_v7(),
        command: HostCommand::Stop,
        launch_id,
        template: None,
        room: None,
        params: HashMap::new(),
        agent: None,
        credential: None,
        session: None,
    };
    if !state.registry.push(host_id, &frame) {
        return error_response(&HubError::HostOffline);
    }
    if let Some(mut record) = state.launches.get_mut(&launch_id) {
        record.message = Some("stop requested".to_string());
    }
    state
        .store
        .audit(
            "host_stop",
            serde_json::json!({"host_id": host_id, "launch_id": launch_id}),
        )
        .await;
    Json(serde_json::json!({"stopping": true, "launch_id": launch_id})).into_response()
}

/// `POST /api/agents/{agent_id}/wake` — authorized agents or admin.
pub async fn wake(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(agent_id): Path<Uuid>,
) -> Response {
    let identity = match authenticate(&state, &headers).await {
        Ok(identity) => identity,
        Err(err) => return error_response(&err),
    };
    if !identity.shared && !identity.is_admin() {
        let allowed = match state.store.authorization_for(agent_id).await {
            Ok(Some(record)) => record.is_active(),
            _ => false,
        };
        if !allowed {
            return error_response(&HubError::NotAuthorized);
        }
    }
    if state.registry.get(agent_id).is_some() {
        return error_response(&HubError::AlreadyOnline);
    }
    let record = state
        .launches
        .iter()
        .filter(|record| record.agent_id == agent_id)
        .max_by_key(|record| record.created_at)
        .map(|record| record.clone());
    let Some(record) = record else {
        return error_response(&HubError::NotAuthorized);
    };
    let Some(_host) = state.hosts.get(&record.host_id).map(|host| host.clone()) else {
        return error_response(&HubError::HostOffline);
    };
    let agent_record = match state.store.get_agent(agent_id).await {
        Ok(Some(record)) => record,
        Ok(None) => return error_response(&HubError::NotAuthorized),
        Err(err) => {
            tracing::error!(%err, "failed to load wake agent");
            return error_response(&HubError::Internal("wake failed".to_string()));
        }
    };
    let credential = new_credential();
    let new_record = CredentialRecord {
        hash: credential_hash(&state.cfg.pepper, &credential),
        agent_id: Some(agent_id),
        address: Some(agent_record.address.clone()),
        role: Role::Agent,
        created_at: now_ms(),
        expires_at: None,
        revoked: false,
    };
    match state.store.credential_for_agent(agent_id).await {
        Ok(Some(_)) => {
            if let Err(err) = state.store.replace_credential(agent_id, new_record).await {
                tracing::error!(%err, "failed to rotate credential for wake");
                return error_response(&HubError::Internal("wake failed".to_string()));
            }
        }
        Ok(None) => {
            if let Err(err) = state.store.upsert_credential(new_record).await {
                tracing::error!(%err, "failed to issue credential for wake");
                return error_response(&HubError::Internal("wake failed".to_string()));
            }
        }
        Err(err) => {
            tracing::error!(%err, "failed to load credential for wake");
            return error_response(&HubError::Internal("wake failed".to_string()));
        }
    }

    let frame = ServerFrame::HostCmd {
        request_id: Uuid::now_v7(),
        command: HostCommand::Wake,
        launch_id: record.launch_id,
        template: Some(record.template.clone()),
        room: record.room.clone(),
        params: HashMap::new(),
        agent: Some(AgentInfo {
            machine: agent_record.machine,
            harness: agent_record.harness,
            name: agent_record.name,
            id: Some(agent_id),
            rooms: record.room.iter().cloned().collect(),
            session: agent_record.session.clone(),
            cwd: None,
            ip: None,
            port: None,
            caps: vec!["file".to_string()],
        }),
        credential: Some(credential),
        session: agent_record.session,
    };
    if !state.registry.push(record.host_id, &frame) {
        return error_response(&HubError::HostOffline);
    }
    state
        .store
        .audit(
            "agent_wake_request",
            serde_json::json!({
                "agent_id": agent_id,
                "launch_id": record.launch_id,
                "host_id": record.host_id,
            }),
        )
        .await;
    Json(serde_json::json!({
        "wake_requested": true,
        "agent_id": agent_id,
        "launch_id": record.launch_id,
    }))
    .into_response()
}
