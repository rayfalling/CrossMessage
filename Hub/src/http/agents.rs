//! Agent lookup, move, and explicit authorization (protocol v2, G1/G2).

use std::sync::Arc;

use axum::Json;
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use crate::AppState;
use crate::error::HubError;
use crate::http::{authenticate, error_response};
use crate::protocol::LookupMatch as WireLookupMatch;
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

/// `GET /api/lookup?name=...` — same result as the WebSocket lookup frame.
pub async fn lookup(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<LookupQuery>,
) -> Response {
    if let Err(err) = authenticate(&state, &headers).await {
        return error_response(&err);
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
            let (wakeable, host) = crate::proxy::wake_metadata(&state.proxies, record.id);
            WireLookupMatch {
                online: state.registry.get(record.id).is_some(),
                id: record.id,
                address: record.address,
                machine: record.machine,
                harness: record.harness,
                name: record.name,
                role: record.role.effective(),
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
