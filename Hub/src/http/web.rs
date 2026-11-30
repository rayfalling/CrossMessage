//! Web UI: `/ui` console, `/api/ui/snapshot`, `/api/agents/{id}/events` SSE,
//! and `/api/agents/telemetry` ingest.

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
use crate::events::AgentEvent;
use crate::http::{authenticate, error_response, require_leader};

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

#[derive(Deserialize)]
pub struct TelemetryBatch {
    pub events: Vec<TelemetryEvent>,
}

#[derive(Deserialize)]
pub struct TelemetryEvent {
    pub kind: String,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub ts: Option<i64>,
    #[serde(default)]
    pub data: serde_json::Value,
}

/// `POST /api/agents/telemetry` — ingest telemetry events from a Claude adapter.
/// Accepts the agent's child token (member role). Batch max 100 events.
pub async fn ingest_telemetry(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(batch): Json<TelemetryBatch>,
) -> Response {
    let identity = match authenticate(&state, &headers).await {
        Ok(id) => id,
        Err(err) => return error_response(&err),
    };

    // Resolve agent_id: prefer identity.agent_id (child token), else reject.
    let Some(agent_id) = identity.agent_id else {
        return error_response(&crate::error::HubError::InvalidFrame(
            "telemetry requires a per-launch child token".to_string(),
        ));
    };

    let events: Vec<_> = batch.events.into_iter().take(100).collect();
    let now = crate::util::now_ms();

    for ev in events {
        if ev.kind.is_empty() {
            continue;
        }
        let event = AgentEvent {
            event_id: uuid::Uuid::now_v7(),
            seq: 0,
            ts: ev.ts.unwrap_or(now),
            received_at: now,
            agent_id,
            kind: ev.kind,
            source: if ev.source.is_empty() { "claude".to_string() } else { ev.source },
            data: ev.data,
        };
        // seq is assigned by EventStore.push; set to 0 here.
        let pushed = state.events.push(
            agent_id,
            &event.kind,
            &event.source,
            event.data.clone(),
        );
        let _ = pushed; // seq assigned internally
    }

    (StatusCode::OK, Json(serde_json::json!({"accepted": true}))).into_response()
}

#[derive(Deserialize)]
pub struct AuditQuery {
    #[serde(default)]
    date: Option<String>,
    /// Bearer token passed as query param for browser download.
    #[serde(default)]
    token: Option<String>,
}

pub async fn audit_export(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<AuditQuery>,
) -> Response {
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
    let date = q.date.unwrap_or_else(|| {
        chrono::Utc::now().format("%Y%m%d").to_string()
    });
    // Validate date format to prevent path traversal.
    if date.len() != 8 || !date.chars().all(|c| c.is_ascii_digit()) {
        return error_response(&crate::error::HubError::InvalidFrame(
            "date must be YYYYMMDD".to_string(),
        ));
    }
    let path = crate::store::jsonl::audit_log_path(state.store.data_root(), &date);
    match tokio::fs::read_to_string(&path).await {
        Ok(content) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
                (
                    header::CONTENT_DISPOSITION,
                    Box::leak(
                        format!("attachment; filename=\"audit-{date}.jsonl\"")
                            .into_boxed_str(),
                    ),
                ),
            ],
            content,
        )
            .into_response(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            error_response(&crate::error::HubError::UnknownAgent("audit log not found".to_string()))
        }
        Err(err) => error_response(&crate::error::HubError::Internal(err.to_string())),
    }
}

/// `DELETE /api/agents/:agent_id/events` — purge all persisted events for an agent.
/// Leader-only. Also clears the in-memory ring buffer.
pub async fn clear_agent_events(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(agent_id): Path<Uuid>,
) -> Response {
    if let Err(err) = require_leader(&state, &headers).await {
        return error_response(&err);
    }
    // Prune all (cutoff = far future).
    match state.store.prune_events(agent_id, i64::MAX).await {
        Ok(removed) => {
            Json(serde_json::json!({
                "agent_id": agent_id,
                "removed": removed,
            }))
            .into_response()
        }
        Err(err) => error_response(&crate::error::HubError::Internal(err.to_string())),
    }
}
