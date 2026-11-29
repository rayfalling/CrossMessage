//! Agent lookup, move, and explicit authorization (protocol v2, G1/G2).

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use uuid::Uuid;

use crate::AppState;
use crate::auth::{AuthIdentity, AuthorizationOrigin, AuthorizationRecord, Role};
use crate::error::HubError;
use crate::http::{authenticate, error_response, require_admin};
use crate::protocol::{LookupMatch as WireLookupMatch, validate_address};
use crate::util::now_ms;

#[derive(Debug, Deserialize)]
pub struct LookupQuery {
    pub name: String,
    #[serde(default)]
    pub machine: Option<String>,
    #[serde(default)]
    pub harness: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub since: Option<i64>,
    #[serde(default)]
    pub until: Option<i64>,
}

async fn lookup_allowed(state: &AppState, identity: &AuthIdentity) -> bool {
    if identity.shared || matches!(identity.role, Role::Admin | Role::Host) {
        return true;
    }
    let Some(agent_id) = identity.agent_id else {
        return false;
    };
    match state.store.authorization_for(agent_id).await {
        Ok(Some(record)) => record.is_active(),
        _ => false,
    }
}

/// `GET /api/lookup?name=...` — same result as the WebSocket lookup frame.
pub async fn lookup(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<LookupQuery>,
) -> Response {
    let identity = match authenticate(&state, &headers).await {
        Ok(identity) => identity,
        Err(err) => return error_response(&err),
    };
    if !lookup_allowed(&state, &identity).await {
        return error_response(&HubError::NotAuthorized);
    }
    let records = match state.store.all_agent_records().await {
        Ok(records) => records,
        Err(err) => {
            tracing::error!(%err, "failed to load agent records for lookup");
            return error_response(&HubError::Internal("lookup failed".to_string()));
        }
    };
    let limit = query.limit.unwrap_or(3).clamp(1, 100);
    let mut matches: Vec<WireLookupMatch> = records
        .into_iter()
        .filter(|record| record.canonical)
        .filter(|record| record.name == query.name)
        .filter(|record| query.machine.as_deref().is_none_or(|m| record.machine == m))
        .filter(|record| query.harness.as_deref().is_none_or(|h| record.harness == h))
        .filter(|record| query.since.is_none_or(|since| record.last_seen >= since))
        .filter(|record| query.until.is_none_or(|until| record.last_seen <= until))
        .map(|record| {
            let (wakeable, host) = crate::host::wake_metadata(&state, record.id);
            WireLookupMatch {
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
    Json(serde_json::json!({
        "truncated": truncated,
        "matches": matches,
        "server_time": now_ms(),
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct MoveAddress {
    pub machine: String,
    pub harness: String,
    pub name: String,
}

#[derive(Debug, Deserialize)]
pub struct MoveRequest {
    pub address: MoveAddress,
    #[serde(default)]
    pub session: Option<String>,
}

/// `POST /api/agents/{id}/move` — admin-only machine/harness change. The
/// target must be offline so two machines cannot claim one id.
pub async fn move_agent(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(agent_id): Path<Uuid>,
    Json(request): Json<MoveRequest>,
) -> Response {
    if let Err(err) = require_admin(&state, &headers).await {
        return error_response(&err);
    }
    if state.registry.get(agent_id).is_some() {
        return error_response(&HubError::AgentOnline);
    }
    let new_address = format!(
        "{}/{}/{}",
        request.address.machine, request.address.harness, request.address.name
    );
    if let Err(message) = validate_address(&new_address) {
        return error_response(&HubError::InvalidFrame(message));
    }

    let outcome = {
        let _gate = state.identity_gate.lock().await;
        if let Some(existing) = state.identities.get(&new_address).map(|entry| *entry)
            && existing != agent_id
        {
            Err(HubError::NameTaken(new_address.clone()))
        } else {
            match state.store.get_agent(agent_id).await {
                Ok(Some(mut record)) => {
                    let previous_address = record.address.clone();
                    state.identities.remove(&previous_address);
                    state.identities.insert(new_address.clone(), agent_id);
                    record.address = new_address.clone();
                    record.machine = request.address.machine.clone();
                    record.harness = request.address.harness.clone();
                    record.name = request.address.name.clone();
                    if request.session.is_some() {
                        record.session = request.session.clone();
                    }
                    record.last_seen = now_ms();
                    record.canonical = true;
                    let stored = state
                        .store
                        .remember_agent(record)
                        .await
                        .map_err(|err| HubError::Internal(err.to_string()));
                    let updated = state
                        .store
                        .update_credential_address(agent_id, &new_address)
                        .await
                        .map_err(|err| HubError::Internal(err.to_string()));
                    match (stored, updated) {
                        (Ok(()), Ok(())) => Ok(previous_address),
                        (Err(err), _) | (_, Err(err)) => Err(err),
                    }
                }
                Ok(None) => Err(HubError::UnknownAgent(agent_id.to_string())),
                Err(err) => Err(HubError::Internal(err.to_string())),
            }
        }
    };

    match outcome {
        Ok(previous_address) => {
            state
                .store
                .audit(
                    "agent_move",
                    serde_json::json!({
                        "agent_id": agent_id,
                        "previous_address": previous_address,
                        "address": new_address,
                    }),
                )
                .await;
            Json(serde_json::json!({
                "agent_id": agent_id,
                "address": new_address,
                "previous_address": previous_address,
            }))
            .into_response()
        }
        Err(err) => error_response(&err),
    }
}

/// `POST /api/authorize/{agent_id}` — explicit operator grant.
pub async fn authorize(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(agent_id): Path<Uuid>,
) -> Response {
    let identity = match require_admin(&state, &headers).await {
        Ok(identity) => identity,
        Err(err) => return error_response(&err),
    };
    match state.store.get_agent(agent_id).await {
        Ok(Some(_)) => {}
        Ok(None) => return error_response(&HubError::UnknownAgent(agent_id.to_string())),
        Err(err) => {
            tracing::error!(%err, "failed to load agent before authorization");
            return error_response(&HubError::Internal("authorization failed".to_string()));
        }
    }
    let record = AuthorizationRecord {
        agent_id,
        authorized_at: now_ms(),
        authorized_by: identity
            .agent_id
            .map(|id| id.to_string())
            .unwrap_or_else(|| "shared-admin".to_string()),
        origin: AuthorizationOrigin::UserGrant,
        revoked_at: None,
    };
    if let Err(err) = state.store.put_authorization(record).await {
        tracing::error!(%err, "failed to persist authorization");
        return error_response(&HubError::Internal("authorization failed".to_string()));
    }
    state
        .store
        .audit(
            "agent_authorized",
            serde_json::json!({"agent_id": agent_id}),
        )
        .await;
    Json(serde_json::json!({"authorized": true, "agent_id": agent_id})).into_response()
}

/// `POST /api/authorize/{agent_id}/revoke` — remove lookup/wake/create rights.
pub async fn revoke_authorization(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(agent_id): Path<Uuid>,
) -> Response {
    if let Err(err) = require_admin(&state, &headers).await {
        return error_response(&err);
    }
    match state.store.revoke_authorization(agent_id).await {
        Ok(true) => {
            state
                .store
                .audit(
                    "agent_authorization_revoked",
                    serde_json::json!({"agent_id": agent_id}),
                )
                .await;
            Json(serde_json::json!({"revoked": true, "agent_id": agent_id})).into_response()
        }
        Ok(false) => error_response(&HubError::UnknownAgent(agent_id.to_string())),
        Err(err) => {
            tracing::error!(%err, "failed to revoke authorization");
            error_response(&HubError::Internal("revocation failed".to_string()))
        }
    }
}
