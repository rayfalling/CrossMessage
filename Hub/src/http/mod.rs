//! HTTP surface: health, agent listing, WebSocket upgrade, and file transfer.

pub mod admin;
pub mod agents;
pub mod files;
pub mod proxy_admin;
pub mod web;

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};

use crate::AppState;
use crate::auth::{AuthIdentity, Role, Trust, credential_hash};
use crate::error::HubError;
use crate::net::ws::ws_handler;
use crate::util::{ct_eq_str, now_ms};

pub fn router(state: Arc<AppState>) -> Router {
    let admin_routes = Router::new()
        .route("/_admin/agents", get(admin::agents))
        .route("/_admin/reload", post(admin::reload))
        .route("/_admin/kick", post(admin::kick))
        .route("/_admin/unkick", post(admin::unkick))
        .route("/_admin/release", post(admin::release))
        .route("/_admin/reset-session", post(admin::reset_session))
        .route("/_admin/reissue-session", post(admin::reissue_session))
        .route("/_admin/move", post(admin::move_agent))
        .route("/_admin/launches/{launch_id}", get(admin::launch))
        .route_layer(middleware::from_fn(admin_loopback));

    Router::new()
        .route("/health", get(health))
        .route("/ui", get(web::ui_console))
        .route("/ui/", get(web::ui_console))
        .route("/ui/{*path}", get(web::ui_asset))
        .route("/api/ui/snapshot", get(web::ui_snapshot))
        .route("/api/agents/{agent_id}", axum::routing::delete(web::delete_agent))
        .route("/api/agents/{agent_id}/events", get(web::agent_events))
        .route("/api/agents/{agent_id}/events", axum::routing::delete(web::clear_agent_events))
        .route("/api/agents/telemetry", post(web::ingest_telemetry))
        .route("/api/ui/audit", get(web::audit_export))
        .route("/api/agents", get(agents))
        .route("/api/lookup", get(agents::lookup))
        .route("/api/create", post(proxy_admin::create))
        .route("/api/launches/{launch_id}", axum::routing::delete(web::delete_launch))
        .route("/api/launches/{launch_id}/stop", post(proxy_admin::stop))
        .route("/api/launches/{launch_id}/input", post(proxy_admin::input))
        .route("/api/agents/{agent_id}/wake", post(proxy_admin::wake))
        .merge(admin_routes)
        .route("/ws", get(ws_handler))
        .route("/ws/proxy", get(crate::net::proxy_ws::proxy_ws_handler))
        .route(
            "/files",
            post(files::upload).layer(DefaultBodyLimit::disable()),
        )
        .route("/files/{file_id}", get(files::download))
        // Uploads stream with their own size cap; do not buffer bodies.
        .fallback(fallback)
        .method_not_allowed_fallback(method_not_allowed)
        .with_state(state)
}

/// Operator endpoints are loopback-only, in addition to the admin secret.
async fn admin_loopback(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    request: Request,
    next: Next,
) -> Response {
    if !peer.ip().is_loopback() {
        return error_response(&HubError::Unauthorized);
    }
    next.run(request).await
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

/// A proxy-issued per-launch child token is a member identity, including on the
/// HTTP file plane.
fn launch_identity(state: &AppState, raw: &str) -> Option<AuthIdentity> {
    let pepper = state.auth.read().ok()?.pepper.clone();
    let hash = credential_hash(&pepper, raw);
    state
        .proxies
        .launch_for_token_hash(&hash)
        .map(|launch| AuthIdentity {
            role: Role::Member,
            agent_id: launch.agent_id,
            token_id: None,
            shared: false,
        })
}

/// Authenticate an HTTP bearer token. In `shared` the global token is the
/// leader credential; in `credential` a role token is looked up in the config.
/// Per-launch child tokens are accepted as members in both trust policies.
pub(crate) async fn authenticate(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<AuthIdentity, HubError> {
    let Some(raw) = bearer_token(headers) else {
        return Err(HubError::Unauthorized);
    };
    let auth = state
        .auth
        .read()
        .map_err(|_| HubError::Internal("auth state poisoned".to_string()))?;
    match auth.trust {
        Trust::Shared => {
            if ct_eq_str(raw, &auth.token) {
                return Ok(AuthIdentity::shared_leader());
            }
            drop(auth);
            launch_identity(state, raw).ok_or(HubError::Unauthorized)
        }
        Trust::Credential => match auth.find_token(raw) {
            Some(record) if record.revoked => Err(HubError::TokenRevoked),
            Some(record) => Ok(AuthIdentity::from_token(record)),
            None => {
                drop(auth);
                launch_identity(state, raw).ok_or(HubError::Unauthorized)
            }
        },
    }
}

pub(crate) async fn require_leader(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<AuthIdentity, HubError> {
    let identity = authenticate(state, headers).await?;
    if identity.is_leader() {
        Ok(identity)
    } else {
        Err(HubError::NotLeader)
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
