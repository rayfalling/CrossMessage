//! Web UI: `/ui` console, `/api/ui/snapshot`, and `/api/agents/{id}/events` SSE.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::stream::{self, StreamExt};
use serde::Deserialize;
use tokio_stream::wrappers::BroadcastStream;
use uuid::Uuid;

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
        "total_events": state.events.total(),
    }))
    .into_response()
}

#[derive(Deserialize)]
pub struct EventsQuery {
    #[serde(default)]
    after: u64,
    /// Bearer token passed as query param for SSE (EventSource doesn't support headers).
    #[serde(default)]
    token: Option<String>,
}

pub async fn agent_events(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(agent_id): Path<Uuid>,
    Query(q): Query<EventsQuery>,
) -> Response {
    // Accept token from query param (SSE) or Authorization header.
    let auth_result = if let Some(ref t) = q.token {
        let mut h = HeaderMap::new();
        if let Ok(v) = axum::http::HeaderValue::from_str(&format!("Bearer {t}")) {
            h.insert(axum::http::header::AUTHORIZATION, v);
        }
        require_leader(&state, &h).await
    } else {
        require_leader(&state, &headers).await
    };
    if let Err(err) = auth_result {
        return error_response(&err);
    }

    // Subscribe before reading history to avoid missing events between the two.
    let rx = state.events.subscribe(agent_id);
    let history = state.events.since(agent_id, q.after);

    let history_stream = stream::iter(history).map(|ev| {
        let data = serde_json::to_string(&ev).unwrap_or_default();
        Ok::<Event, Infallible>(Event::default().data(data).id(ev.seq.to_string()))
    });

    let live_stream = BroadcastStream::new(rx)
        .filter_map(|r| async move {
            match r {
                Ok(ev) => {
                    let data = serde_json::to_string(&ev).unwrap_or_default();
                    Some(Ok::<Event, Infallible>(
                        Event::default().data(data).id(ev.seq.to_string()),
                    ))
                }
                Err(_) => None, // lagged — subscriber too slow, skip
            }
        });

    let combined = history_stream.chain(live_stream);

    Sse::new(combined)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

