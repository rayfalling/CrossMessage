//! Web UI: `/ui` console and `/api/ui/snapshot` data endpoint.

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};

use crate::AppState;
use crate::http::{error_response, require_leader};

/// Serve the embedded HTML console at `/ui`.
pub async fn ui_console() -> Response {
    let html = include_str!("../../../docs/prototype/ui-v0.html");
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        html,
    )
        .into_response()
}

/// `GET /api/ui/snapshot` — snapshot of agents, launches, and proxies.
/// Leader-only. Returns grouped data for the UI to render the sidebar and initial state.
pub async fn ui_snapshot(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(err) = require_leader(&state, &headers).await {
        return error_response(&err);
    }

    let agents = state.registry.summaries();
    let launches = state.proxies.launches();
    let proxies = state.proxies.connections();

    Json(serde_json::json!({
        "agents": agents,
        "launches": launches,
        "proxies": proxies.iter().map(|p| serde_json::json!({
            "proxy_id": p.proxy_id,
            "machine": p.machine,
            "name": p.name,
            "harnesses": p.harnesses,
        })).collect::<Vec<_>>(),
        "server_time": crate::util::now_ms(),
    }))
    .into_response()
}
