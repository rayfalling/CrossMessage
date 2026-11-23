//! HTTP surface: health, agent listing, WebSocket upgrade, and file transfer.

pub mod files;

use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};

use crate::AppState;
use crate::error::HubError;
use crate::net::ws::ws_handler;
use crate::util::{ct_eq_str, now_ms};

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/api/agents", get(agents))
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
    if !authorized(&headers, &state.cfg.token) {
        return error_response(&HubError::Unauthorized);
    }
    Json(serde_json::json!({
        "agents": state.registry.summaries(),
        "server_time": now_ms(),
    }))
    .into_response()
}

pub(crate) fn authorized(headers: &HeaderMap, token: &str) -> bool {
    let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let Some((scheme, credential)) = value.split_once(' ') else {
        return false;
    };
    scheme.eq_ignore_ascii_case("bearer") && ct_eq_str(credential, token)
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
