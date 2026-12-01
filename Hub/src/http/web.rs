//! Web UI: `/ui` console, static module assets, `/api/ui/snapshot`,
//! `/api/agents/{id}/events` SSE, and `/api/agents/telemetry` ingest.

use std::collections::HashMap;
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::stream::{self, StreamExt};
use serde::Deserialize;
use tokio_stream::wrappers::BroadcastStream;
use uuid::Uuid;

use crate::AppState;
use crate::http::{authenticate, error_response, require_leader};

const CSP_HEADER: &str =
    "default-src 'self'; connect-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:";

fn embedded_asset(path: &str) -> Option<(&'static str, &'static str)> {
    Some(match path {
        "" | "index.html" => ("text/html; charset=utf-8", include_str!("../../web/index.html")),
        "styles.css" => ("text/css; charset=utf-8", include_str!("../../web/styles.css")),
        "js/main.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/main.js")),
        "js/dom.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/dom.js")),
        "js/store.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/store.js")),
        "js/api.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/api.js")),
        "js/i18n.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/i18n.js")),
        "js/views/topbar.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/topbar.js")),
        "js/views/sidebar.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/sidebar.js")),
        "js/views/agent-head.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/agent-head.js")),
        "js/views/inspector.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/inspector.js")),
        "js/views/input-panel.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/input-panel.js")),
        "js/views/question-banner.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/question-banner.js")),
        "js/views/statusbar.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/statusbar.js")),
        "js/views/command-palette.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/command-palette.js")),
        "js/views/tabs/registry.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/tabs/registry.js")),
        "js/views/tabs/timeline.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/tabs/timeline.js")),
        "js/views/tabs/conversation.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/tabs/conversation.js")),
        "js/views/tabs/tools.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/tabs/tools.js")),
        "js/views/tabs/messages.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/tabs/messages.js")),
        "js/views/tabs/usage.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/tabs/usage.js")),
        "js/views/tabs/subagents.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/tabs/subagents.js")),
        "js/views/tabs/tasks.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/tabs/tasks.js")),
        "js/views/tabs/raw.js" => ("application/javascript; charset=utf-8", include_str!("../../web/js/views/tabs/raw.js")),
        _ => return None,
    })
}

async fn serve_web_file(rel: &str) -> Response {
    let clean = rel.trim_start_matches('/');
    let Some((content_type, embedded)) = embedded_asset(clean) else {
        return StatusCode::NOT_FOUND.into_response();
    };

    // Optional dev override: serve directly from disk when CM_WEB_DIR is set.
    let body = if let Ok(dir) = std::env::var("CM_WEB_DIR") {
        let target = if clean.is_empty() { "index.html" } else { clean };
        let path = PathBuf::from(dir).join(target);
        tokio::fs::read_to_string(path)
            .await
            .unwrap_or_else(|_| embedded.to_string())
    } else {
        embedded.to_string()
    };

    let mut resp = (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        body,
    )
        .into_response();
    if let Ok(csp) = HeaderValue::from_str(CSP_HEADER) {
        resp.headers_mut()
            .insert(header::CONTENT_SECURITY_POLICY, csp);
    }
    resp
}

/// Serve the embedded HTML console at `/ui`.
pub async fn ui_console() -> Response {
    serve_web_file("index.html").await
}

/// Serve modular static assets under `/ui/{*path}`.
pub async fn ui_asset(Path(path): Path<String>) -> Response {
    serve_web_file(&path).await
}

/// `GET /api/ui/snapshot` — snapshot of agents (online + persisted offline),
/// sanitized launches, and proxies.
pub async fn ui_snapshot(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(err) = require_leader(&state, &headers).await {
        return error_response(&err);
    }

    let online_list = state.registry.summaries();
    let online_map: HashMap<Uuid, _> = online_list.into_iter().map(|s| (s.id, s)).collect();
    let persisted = state.store.all_agent_records().await.unwrap_or_default();

    let mut seen = std::collections::HashSet::new();
    let mut agents = Vec::new();

    for rec in persisted {
        if rec.released {
            continue;
        }
        seen.insert(rec.id);
        let online = online_map.get(&rec.id);
        let entry_live = state.registry.get(rec.id);
        let stats = state.events.stats_for(rec.id);
        let status = match online {
            Some(s) => serde_json::to_value(s.status)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_else(|| "idle".to_string()),
            None => "offline".to_string(),
        };
        let rooms = state.rooms.rooms_of(rec.id);
        agents.push(serde_json::json!({
            "id": rec.id,
            "address": online.map(|s| s.address.as_str()).unwrap_or(&rec.address),
            "machine": online.map(|s| s.machine.as_str()).unwrap_or(&rec.machine),
            "harness": online.map(|s| s.harness.as_str()).unwrap_or(&rec.harness),
            "name": online.map(|s| s.name.as_str()).unwrap_or(&rec.name),
            "role": online.map(|s| s.role).unwrap_or(rec.role),
            "online": online.is_some(),
            "status": status,
            "last_seen": online.map(|s| s.last_seen).unwrap_or(rec.last_seen),
            "cwd": entry_live.as_ref().and_then(|e| e.info.cwd.clone()).or(rec.cwd),
            "ip": online.and_then(|s| s.ip.clone()).or(rec.ip),
            "port": online.and_then(|s| s.port).or(rec.port),
            "rooms": rooms,
            "event_count": stats.event_count,
            "error_count": stats.error_count,
            "has_subagents": stats.has_subagents,
            "last_event_at": stats.last_event_at,
            "last_seq": stats.last_seq,
            "activity": if online.is_some() { stats.activity.as_str() } else { "offline" },
            "current_tool": if online.is_some() { stats.current_tool } else { None },
            "pending_question": if online.is_some() { stats.pending_question } else { None },
            "active_tasks": if online.is_some() { stats.active_tasks } else { 0 },
            "active_monitors": if online.is_some() { stats.active_monitors } else { 0 },
        }));
    }

    // Include any live agent whose persisted record hasn't been written yet.
    for (id, s) in online_map {
        if seen.contains(&id) {
            continue;
        }
        let stats = state.events.stats_for(id);
        let entry_live = state.registry.get(id);
        let rooms = state.rooms.rooms_of(id);
        agents.push(serde_json::json!({
            "id": s.id,
            "address": s.address,
            "machine": s.machine,
            "harness": s.harness,
            "name": s.name,
            "role": s.role,
            "online": true,
            "status": s.status,
            "last_seen": s.last_seen,
            "cwd": entry_live.as_ref().and_then(|e| e.info.cwd.clone()),
            "ip": s.ip,
            "port": s.port,
            "rooms": rooms,
            "event_count": stats.event_count,
            "error_count": stats.error_count,
            "has_subagents": stats.has_subagents,
            "last_event_at": stats.last_event_at,
            "last_seq": stats.last_seq,
            "activity": stats.activity,
            "current_tool": stats.current_tool,
            "pending_question": stats.pending_question,
            "active_tasks": stats.active_tasks,
            "active_monitors": stats.active_monitors,
        }));
    }

    // Deterministic sort so snapshot order is stable across polls (no HashMap jitter).
    agents.sort_by(|a, b| {
        let key = |v: &serde_json::Value| {
            (
                v["machine"].as_str().unwrap_or("").to_string(),
                v["harness"].as_str().unwrap_or("").to_string(),
                !v["online"].as_bool().unwrap_or(false),
                v["name"].as_str().unwrap_or("").to_string(),
                v["id"].as_str().unwrap_or("").to_string(),
            )
        };
        key(a).cmp(&key(b))
    });

    // Sanitize launches: never expose token_hash, session_secret, or raw session.
    let launches: Vec<_> = state
        .proxies
        .launches()
        .into_iter()
        .map(|l| {
            serde_json::json!({
                "launch_id": l.launch_id,
                "proxy_id": l.proxy_id,
                "agent_id": l.agent_id,
                "machine": l.machine,
                "harness": l.harness,
                "name": l.name,
                "cwd": l.cwd,
                "room": l.room,
                "rooms": l.rooms,
                "created_at": l.created_at,
                "state": l.state,
            })
        })
        .collect();

    let proxies = state.proxies.connections();

    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store")],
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
        })),
    )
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
    let auth_result = if let Some(ref t) = q.token {
        let mut h = HeaderMap::new();
        if let Ok(v) = HeaderValue::from_str(&format!("Bearer {t}")) {
            h.insert(header::AUTHORIZATION, v);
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

    let live_stream = BroadcastStream::new(rx).filter_map(|r| async move {
        match r {
            Ok(ev) => {
                let data = serde_json::to_string(&ev).unwrap_or_default();
                Some(Ok::<Event, Infallible>(
                    Event::default().data(data).id(ev.seq.to_string()),
                ))
            }
            Err(_) => None,
        }
    });

    Sse::new(history_stream.chain(live_stream))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

#[derive(Deserialize)]
pub struct TelemetryBatch {
    #[serde(default)]
    pub agent_id: Option<Uuid>,
    #[serde(default)]
    pub address: Option<String>,
    pub events: Vec<TelemetryEvent>,
}

#[derive(Deserialize)]
pub struct TelemetryEvent {
    #[serde(default)]
    pub event_id: Option<Uuid>,
    pub kind: String,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub ts: Option<i64>,
    #[serde(default)]
    pub data: serde_json::Value,
}

async fn resolve_telemetry_agent(
    state: &AppState,
    identity_agent_id: Option<Uuid>,
    batch: &TelemetryBatch,
) -> Option<Uuid> {
    // Per-launch child token is pinned to its bound agent_id (cannot spoof another).
    if let Some(id) = identity_agent_id {
        return Some(id);
    }
    if let Some(id) = batch.agent_id {
        if state.registry.contains(id) || state.store.agent_exists(id).await.unwrap_or(false) {
            return Some(id);
        }
    }
    if let Some(addr) = batch.address.as_deref() {
        let trimmed = addr.trim();
        if !trimmed.is_empty() {
            if let Some(id) = state.identities.get(trimmed).map(|e| *e) {
                return Some(id);
            }
            let matches = state.registry.find_by_address(trimmed);
            if matches.len() == 1 {
                return Some(matches[0].id);
            }
        }
    }
    None
}

/// `POST /api/agents/telemetry` — ingest telemetry events from Claude/DSH adapters.
/// Per-launch child tokens bind automatically; shared/role tokens may specify `agent_id` or `address`.
pub async fn ingest_telemetry(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(batch): Json<TelemetryBatch>,
) -> Response {
    let identity = match authenticate(&state, &headers).await {
        Ok(id) => id,
        Err(err) => return error_response(&err),
    };

    let Some(agent_id) = resolve_telemetry_agent(&state, identity.agent_id, &batch).await else {
        return error_response(&crate::error::HubError::InvalidFrame(
            "telemetry requires a per-launch child token or a valid agent_id/address".to_string(),
        ));
    };

    let now = crate::util::now_ms();
    let mut accepted = 0usize;
    for ev in batch.events.into_iter().take(100) {
        if ev.kind.is_empty() {
            continue;
        }
        let source = if ev.source.is_empty() {
            "claude".to_string()
        } else {
            ev.source
        };
        if state
            .events
            .push_with_id(
                agent_id,
                ev.event_id,
                &ev.kind,
                &source,
                ev.ts.unwrap_or(now),
                ev.data,
            )
            .is_some()
        {
            accepted += 1;
        }
    }

    (
        StatusCode::OK,
        Json(serde_json::json!({"accepted": true, "count": accepted, "agent_id": agent_id})),
    )
        .into_response()
}

#[derive(Deserialize)]
pub struct AuditQuery {
    #[serde(default)]
    date: Option<String>,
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
        if let Ok(v) = HeaderValue::from_str(&format!("Bearer {t}")) {
            h.insert(header::AUTHORIZATION, v);
        }
        require_leader(&state, &h).await
    } else {
        require_leader(&state, &headers).await
    };
    if let Err(err) = auth_result {
        return error_response(&err);
    }
    let date = q
        .date
        .unwrap_or_else(|| chrono::Utc::now().format("%Y%m%d").to_string());
    if date.len() != 8 || !date.chars().all(|c| c.is_ascii_digit()) {
        return error_response(&crate::error::HubError::InvalidFrame(
            "date must be YYYYMMDD".to_string(),
        ));
    }
    let path = crate::store::jsonl::audit_log_path(state.store.data_root(), &date);
    match tokio::fs::read_to_string(&path).await {
        Ok(content) => {
            let mut resp = (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                content,
            )
                .into_response();
            if let Ok(cd) = HeaderValue::from_str(&format!("attachment; filename=\"audit-{date}.jsonl\"")) {
                resp.headers_mut().insert(header::CONTENT_DISPOSITION, cd);
            }
            resp
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            error_response(&crate::error::HubError::UnknownAgent("audit log not found".to_string()))
        }
        Err(err) => error_response(&crate::error::HubError::Internal(err.to_string())),
    }
}

/// `DELETE /api/agents/:agent_id/events` — purge all persisted and in-memory events for an agent.
pub async fn clear_agent_events(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(agent_id): Path<Uuid>,
) -> Response {
    if let Err(err) = require_leader(&state, &headers).await {
        return error_response(&err);
    }
    state.events.clear(agent_id);
    match state.store.prune_events(agent_id, i64::MAX).await {
        Ok(removed) => Json(serde_json::json!({
            "agent_id": agent_id,
            "removed": removed,
        }))
        .into_response(),
        Err(err) => error_response(&crate::error::HubError::Internal(err.to_string())),
    }
}

/// `DELETE /api/agents/:agent_id` — delete one offline agent session: release
/// the address binding, drop its launch records, and purge its events.
pub async fn delete_agent(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(agent_id): Path<Uuid>,
) -> Response {
    let identity = match require_leader(&state, &headers).await {
        Ok(identity) => identity,
        Err(err) => return error_response(&err),
    };
    if state.registry.get(agent_id).is_some() {
        return error_response(&crate::error::HubError::AgentOnline);
    }
    let mut record = match state.store.get_agent(agent_id).await {
        Ok(Some(record)) => record,
        Ok(None) => {
            return error_response(&crate::error::HubError::UnknownAgent(agent_id.to_string()));
        }
        Err(err) => {
            tracing::error!(%err, "failed to load agent for deletion");
            return error_response(&crate::error::HubError::Internal(
                "delete failed".to_string(),
            ));
        }
    };
    let address = record.address.clone();
    record.canonical = false;
    record.released = true;
    record.session_hash = None;
    record.session_secret_hash = None;
    if let Err(err) = state.store.remember_agent(record).await {
        tracing::error!(%err, "failed to persist deleted agent");
        return error_response(&crate::error::HubError::Internal(
            "delete failed".to_string(),
        ));
    }
    state.proxies.remove_launches_for_agent(agent_id);
    state.identities.remove_if(&address, |_, id| *id == agent_id);
    state.events.clear(agent_id);
    let removed_events = match state.store.prune_events(agent_id, i64::MAX).await {
        Ok(removed) => removed,
        Err(err) => {
            tracing::warn!(%err, "failed to purge events for deleted agent");
            0
        }
    };
    state
        .store
        .audit(
            "agent_delete",
            serde_json::json!({
                "agent_id": agent_id,
                "address": address,
                "by_token": identity.token_id,
                "removed_events": removed_events,
            }),
        )
        .await;
    Json(serde_json::json!({
        "deleted": true,
        "agent_id": agent_id,
        "address": address,
        "removed_events": removed_events,
    }))
    .into_response()
}

/// `DELETE /api/launches/:launch_id` — delete one stopped/failed launch record
/// that is not bound to an agent (e.g. a create that never connected).
pub async fn delete_launch(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(launch_id): Path<Uuid>,
) -> Response {
    let identity = match require_leader(&state, &headers).await {
        Ok(identity) => identity,
        Err(err) => return error_response(&err),
    };
    let Some(launch) = state.proxies.get_launch(launch_id) else {
        return error_response(&crate::error::HubError::UnknownAgent(launch_id.to_string()));
    };
    if let Some(agent_id) = launch.agent_id {
        return error_response(&crate::error::HubError::InvalidFrame(format!(
            "launch is bound to agent {agent_id}; delete the agent session instead"
        )));
    }
    if !launch.state.is_terminal() {
        return error_response(&crate::error::HubError::InvalidFrame(
            "stop the launch before deleting it".to_string(),
        ));
    }
    state.proxies.remove_launch(launch_id);
    state
        .store
        .audit(
            "launch_delete",
            serde_json::json!({
                "launch_id": launch_id,
                "machine": launch.machine,
                "harness": launch.harness,
                "name": launch.name,
                "state": launch.state,
                "by_token": identity.token_id,
            }),
        )
        .await;
    Json(serde_json::json!({"deleted": true, "launch_id": launch_id})).into_response()
}
