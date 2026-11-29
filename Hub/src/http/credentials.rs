//! Credential enrollment, revocation, and rotation (protocol v2, G4).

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
use crate::http::{error_response, require_admin};
use crate::protocol::{AgentInfo, validate_agent_info};
use crate::store::AgentRecord;
use crate::util::now_ms;

#[derive(Debug, Deserialize)]
pub struct EnrollRequest {
    pub agent: AgentInfo,
    #[serde(default = "default_role")]
    pub role: Role,
    #[serde(default)]
    pub expires_at: Option<i64>,
    #[serde(default)]
    pub origin: Option<AuthorizationOrigin>,
}

fn default_role() -> Role {
    Role::Agent
}

/// `POST /api/enroll` — admin only, and only when `auth.enrollment = true`.
pub async fn enroll(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(request): Json<EnrollRequest>,
) -> Response {
    if !state.cfg.enrollment {
        return error_response(&HubError::NotAuthorized);
    }
    let identity = match require_admin(&state, &headers).await {
        Ok(identity) => identity,
        Err(err) => return error_response(&err),
    };
    if request.role == Role::Admin {
        // Admin credentials are bootstrapped from config/CLI, not enrolled.
        return error_response(&HubError::NotAuthorized);
    }
    if let Err(message) = validate_agent_info(&request.agent) {
        return error_response(&HubError::InvalidFrame(message));
    }
    if request
        .expires_at
        .is_some_and(|expires| expires <= now_ms())
    {
        return error_response(&HubError::InvalidFrame(
            "expires_at must be in the future".to_string(),
        ));
    }

    let address = request.agent.address();
    let id = {
        let _gate = state.identity_gate.lock().await;
        match state.identities.get(&address).map(|entry| *entry) {
            Some(id) => id,
            None => {
                let id = Uuid::now_v7();
                state.identities.insert(address.clone(), id);
                id
            }
        }
    };

    match state.store.credential_for_agent(id).await {
        Ok(Some(_)) => return error_response(&HubError::CredentialExists),
        Ok(None) => {}
        Err(err) => {
            tracing::error!(%err, "failed to check existing credential");
            return error_response(&HubError::Internal("credential lookup failed".to_string()));
        }
    }

    let record = AgentRecord::from_info(id, &request.agent);
    if let Err(err) = state.store.remember_agent(record).await {
        tracing::error!(%err, "failed to persist enrolled agent record");
        return error_response(&HubError::Internal(
            "failed to persist agent record".to_string(),
        ));
    }

    let credential = new_credential();
    let hash = credential_hash(&state.cfg.pepper, &credential);
    let credential_record = CredentialRecord {
        hash,
        agent_id: Some(id),
        address: Some(address.clone()),
        role: request.role,
        created_at: now_ms(),
        expires_at: request.expires_at,
        revoked: false,
    };
    if let Err(err) = state.store.upsert_credential(credential_record).await {
        tracing::error!(%err, "failed to persist enrolled credential");
        return error_response(&HubError::Internal(
            "failed to persist credential".to_string(),
        ));
    }

    let authorization = AuthorizationRecord {
        agent_id: id,
        authorized_at: now_ms(),
        authorized_by: identity
            .agent_id
            .map(|id| id.to_string())
            .unwrap_or_else(|| "shared-admin".to_string()),
        origin: request.origin.unwrap_or(AuthorizationOrigin::UserGrant),
        revoked_at: None,
    };
    if let Err(err) = state.store.put_authorization(authorization).await {
        tracing::error!(%err, "failed to persist authorization");
        return error_response(&HubError::Internal(
            "failed to persist authorization".to_string(),
        ));
    }

    state
        .store
        .audit(
            "credential_enrolled",
            serde_json::json!({
                "agent_id": id,
                "address": address,
                "role": request.role,
                "expires_at": request.expires_at,
            }),
        )
        .await;

    (
        StatusCode::CREATED,
        Json(serde_json::json!({
            "agent_id": id,
            "credential": credential,
            "expires_at": request.expires_at,
        })),
    )
        .into_response()
}

/// `DELETE /api/credentials/{agent_id}` — revoke and disconnect.
pub async fn revoke(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(agent_id): Path<Uuid>,
) -> Response {
    if let Err(err) = require_admin(&state, &headers).await {
        return error_response(&err);
    }
    match state.store.revoke_credential(agent_id).await {
        Ok(Some(id)) => {
            state.registry.evict(id);
            state
                .store
                .audit("credential_revoked", serde_json::json!({"agent_id": id}))
                .await;
            Json(serde_json::json!({"revoked": true, "agent_id": id})).into_response()
        }
        Ok(None) => error_response(&HubError::UnknownAgent(agent_id.to_string())),
        Err(err) => {
            tracing::error!(%err, "failed to revoke credential");
            error_response(&HubError::Internal(
                "failed to revoke credential".to_string(),
            ))
        }
    }
}

/// `POST /api/credentials/{agent_id}/rotate` — issue a new raw credential and
/// disconnect the old connection.
pub async fn rotate(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(agent_id): Path<Uuid>,
) -> Response {
    if let Err(err) = require_admin(&state, &headers).await {
        return error_response(&err);
    }
    let existing = match state.store.credential_for_agent(agent_id).await {
        Ok(Some(record)) => record,
        Ok(None) => {
            return error_response(&HubError::UnknownAgent(agent_id.to_string()));
        }
        Err(err) => {
            tracing::error!(%err, "failed to load credential");
            return error_response(&HubError::Internal("credential lookup failed".to_string()));
        }
    };
    if existing.revoked {
        return error_response(&HubError::CredentialRevoked);
    }

    let credential = new_credential();
    let record = CredentialRecord {
        hash: credential_hash(&state.cfg.pepper, &credential),
        agent_id: Some(agent_id),
        address: existing.address.clone(),
        role: existing.role,
        created_at: now_ms(),
        expires_at: existing.expires_at,
        revoked: false,
    };
    match state.store.replace_credential(agent_id, record).await {
        Ok(_) => {
            state.registry.evict(agent_id);
            state
                .store
                .audit(
                    "credential_rotated",
                    serde_json::json!({"agent_id": agent_id}),
                )
                .await;
            Json(serde_json::json!({
                "agent_id": agent_id,
                "credential": credential,
                "expires_at": existing.expires_at,
            }))
            .into_response()
        }
        Err(err) => {
            tracing::error!(%err, "failed to rotate credential");
            error_response(&HubError::Internal(
                "failed to rotate credential".to_string(),
            ))
        }
    }
}
