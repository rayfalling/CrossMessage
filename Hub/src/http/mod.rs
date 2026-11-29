//! HTTP surface: health, agent listing, WebSocket upgrade, and file transfer.

pub mod agents;
pub mod credentials;
pub mod files;
pub mod hosts;

use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};

use crate::AppState;
use crate::auth::{AuthIdentity, AuthMode, credential_hash};
use crate::error::HubError;
use crate::net::ws::ws_handler;
use crate::util::{ct_eq_str, now_ms};

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/api/agents", get(agents))
        .route("/api/agents/{agent_id}/move", post(agents::move_agent))
        .route("/api/lookup", get(agents::lookup))
        .route("/api/hosts", get(hosts::list_hosts))
        .route("/api/hosts/{host_id}/launches", get(hosts::list_launches))
        .route("/api/hosts/{host_id}/launches", post(hosts::launch))
        .route(
            "/api/hosts/{host_id}/launches/{launch_id}/stop",
            post(hosts::stop),
        )
        .route("/api/agents/{agent_id}/wake", post(hosts::wake))
        .route("/api/authorize/{agent_id}", post(agents::authorize))
        .route(
            "/api/authorize/{agent_id}/revoke",
            post(agents::revoke_authorization),
        )
        .route("/api/enroll", post(credentials::enroll))
        .route("/api/credentials/{agent_id}", delete(credentials::revoke))
        .route(
            "/api/credentials/{agent_id}/rotate",
            post(credentials::rotate),
        )
        .route("/ws", get(ws_handler))
        .route("/files", post(files::upload))
        .route("/files/{file_id}", get(files::download))
        // Uploads stream with their own size cap; do not buffer bodies.
        .layer(DefaultBodyLimit::disable())
        .fallback(fallback)
        .method_not_allowed_fallback(method_not_allowed)
        .with_state(state)
}

async fn fallback() -> Response {
    not_found("route")
}

async fn method_not_allowed() -> Response {
    let body = serde_json::json!({
        "error": { "code": "invalid_frame", "message": "method not allowed" }
    });
    (StatusCode::METHOD_NOT_ALLOWED, Json(body)).into_response()
}

/// Unauthenticated liveness probe.
async fn health(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    Json(serde_json::json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
        "protocol": crate::protocol::PROTOCOL_VERSION,
        "agents": state.registry.unique_address_count(),
        "connections": state.registry.len(),
        "uptime_ms": state.started_at.elapsed().as_millis() as u64,
        "server_time": now_ms(),
    }))
}

async fn agents(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(err) = authenticate(&state, &headers).await {
        return error_response(&err);
    }
    Json(serde_json::json!({
        "agents": state.registry.summaries(),
        "server_time": now_ms(),
    }))
    .into_response()
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let value = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())?;
    let (scheme, credential) = value.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then_some(credential)
}

/// Authenticate an HTTP bearer token. The v1 shared token is accepted only in
/// `shared`/`dual` mode and acts as an admin (legacy full trust). In
/// `per-agent` mode only a per-agent credential is accepted.
pub(crate) async fn authenticate(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<AuthIdentity, HubError> {
    let Some(raw) = bearer_token(headers) else {
        return Err(HubError::Unauthorized);
    };
    if state.cfg.auth_mode != AuthMode::PerAgent && ct_eq_str(raw, &state.cfg.token) {
        return Ok(AuthIdentity::shared_admin());
    }
    if state.cfg.auth_mode == AuthMode::Shared {
        return Err(HubError::Unauthorized);
    }
    let hash = credential_hash(&state.cfg.pepper, raw);
    let record = state
        .store
        .credential_by_hash(&hash)
        .await
        .map_err(|err| {
            tracing::error!(%err, "failed to look up credential");
            HubError::Internal("credential lookup failed".to_string())
        })?
        .ok_or(HubError::Unauthorized)?;
    if record.revoked {
        return Err(HubError::CredentialRevoked);
    }
    if record.expires_at.is_some_and(|expires| expires <= now_ms()) {
        return Err(HubError::CredentialExpired);
    }
    Ok(AuthIdentity::from_credential(&record))
}

pub(crate) async fn require_admin(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<AuthIdentity, HubError> {
    let identity = authenticate(state, headers).await?;
    if identity.is_admin() {
        Ok(identity)
    } else {
        Err(HubError::NotAuthorized)
    }
}

pub(crate) fn error_response(err: &HubError) -> Response {
    let status =
        StatusCode::from_u16(err.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let body = serde_json::json!({
        "error": {
            "code": err.code(),
            "message": err.public_message(),
        }
    });
    let mut response = (status, Json(body)).into_response();
    if matches!(err, HubError::Unauthorized) {
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            axum::http::HeaderValue::from_static("Bearer"),
        );
    }
    response
}

pub(crate) fn not_found(what: &str) -> Response {
    let body = serde_json::json!({
        "error": { "code": "not_found", "message": format!("{what} not found") }
    });
    (StatusCode::NOT_FOUND, Json(body)).into_response()
}

pub(crate) fn service_unavailable(message: &str) -> Response {
    let body = serde_json::json!({
        "error": { "code": "rate_limited", "message": message }
    });
    (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
}
