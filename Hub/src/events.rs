//! In-memory agent event store with SSE broadcast and redb persistence.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::util::now_ms;

pub const MAX_EVENTS: usize = 2000;
const BROADCAST_CAP: usize = 256;

/// Thinking state without active tools falls back to idle after 120s of silence.
const THINKING_STALE_MS: i64 = 120_000;

#[derive(Debug, Clone, Serialize)]
pub struct AgentEventStats {
    pub event_count: usize,
    pub error_count: usize,
    pub has_subagents: bool,
    pub last_event_at: Option<i64>,
    pub last_seq: u64,
    /// Derived fine-grained activity: "idle" | "thinking" | "tool" | "waiting_input".
    pub activity: String,
    pub current_tool: Option<String>,
    pub pending_question: Option<serde_json::Value>,
    pub active_tasks: usize,
    pub active_monitors: usize,
}

impl Default for AgentEventStats {
    fn default() -> Self {
        Self {
            event_count: 0,
            error_count: 0,
            has_subagents: false,
            last_event_at: None,
            last_seq: 0,
            activity: "idle".to_string(),
            current_tool: None,
            pending_question: None,
            active_tasks: 0,
            active_monitors: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentEvent {
    pub event_id: Uuid,
    pub seq: u64,
    pub ts: i64,
    pub received_at: i64,
    pub agent_id: Uuid,
    pub kind: String,
    #[serde(default)]
    pub source: String,
    pub data: serde_json::Value,
}

struct Bucket {
    ring: VecDeque<AgentEvent>,
    next_seq: u64,
    /// Ids of cleared events, so a replaying adapter cannot bring them back.
    cleared_ids: VecDeque<Uuid>,
    tx: broadcast::Sender<AgentEvent>,
}

impl Bucket {
    fn new() -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAP);
        Self { ring: VecDeque::new(), next_seq: 1, cleared_ids: VecDeque::new(), tx }
    }

    fn push(&mut self, mut event: AgentEvent) -> AgentEvent {
        let seq = self.next_seq;
        self.next_seq += 1;
        event.seq = seq;
        if self.ring.len() >= MAX_EVENTS {
            self.ring.pop_front();
        }
        self.ring.push_back(event.clone());
        let _ = self.tx.send(event.clone());
        event
    }
}

pub struct EventStore {
    buckets: DashMap<Uuid, std::sync::Mutex<Bucket>>,
    store: Option<Arc<crate::store::Store>>,
}

impl EventStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self { buckets: DashMap::new(), store: None })
    }

    pub fn with_store(store: Arc<crate::store::Store>) -> Arc<Self> {
        Arc::new(Self { buckets: DashMap::new(), store: Some(store) })
    }

    /// Create with store and warm the ring buffer from persisted events.
    /// Loads the most recent MAX_EVENTS events per agent at startup.
    pub async fn with_store_and_warmup(
        store: Arc<crate::store::Store>,
        agent_ids: &[Uuid],
    ) -> Arc<Self> {
        let es = Arc::new(Self { buckets: DashMap::new(), store: Some(Arc::clone(&store)) });
        for &agent_id in agent_ids {
            match store.event_clear_marker(agent_id).await {
                Ok(Some((cleared_seq, cleared_ids))) => {
                    let mut bucket = Bucket::new();
                    bucket.next_seq = cleared_seq + 1;
                    bucket.cleared_ids = cleared_ids.into();
                    es.buckets.insert(agent_id, std::sync::Mutex::new(bucket));
                }
                Ok(None) => {}
                Err(err) => tracing::warn!(%err, %agent_id, "event clear marker load failed"),
            }
            match store.events_since(agent_id, 0, MAX_EVENTS).await {
                Ok(events) if !events.is_empty() => {
                    let binding = es
                        .buckets
                        .entry(agent_id)
                        .or_insert_with(|| std::sync::Mutex::new(Bucket::new()));
                    let mut bucket = binding.lock().unwrap();
                    // Find max seq to avoid re-assigning.
                    let max_seq = events.iter().map(|e| e.seq).max().unwrap_or(0);
                    for ev in events {
                        if bucket.ring.len() >= MAX_EVENTS {
                            bucket.ring.pop_front();
                        }
                        bucket.ring.push_back(ev);
                    }
                    // Advance next_seq past the highest persisted seq.
                    if max_seq >= bucket.next_seq {
                        bucket.next_seq = max_seq + 1;
                    }
                }
                Ok(_) => {}
                Err(err) => tracing::warn!(%err, %agent_id, "event warmup failed"),
            }
        }
        es
    }

    pub fn push(
        &self,
        agent_id: Uuid,
        kind: impl Into<String>,
        source: impl Into<String>,
        data: serde_json::Value,
    ) -> AgentEvent {
        self.push_with_ts(agent_id, kind, source, now_ms(), data)
    }

    pub fn push_with_ts(
        &self,
        agent_id: Uuid,
        kind: impl Into<String>,
        source: impl Into<String>,
        ts: i64,
        data: serde_json::Value,
    ) -> AgentEvent {
        self.push_with_id(agent_id, None, kind, source, ts, data)
            .expect("generated event_id is unique")
    }

    /// Push an event with an optional client-supplied `event_id` for deduplication.
    /// Returns `None` if an event with the same `event_id` is already in the ring buffer
    /// or was cleared.
    pub fn push_with_id(
        &self,
        agent_id: Uuid,
        event_id: Option<Uuid>,
        kind: impl Into<String>,
        source: impl Into<String>,
        ts: i64,
        data: serde_json::Value,
    ) -> Option<AgentEvent> {
        let now = now_ms();
        let eid = event_id.unwrap_or_else(Uuid::now_v7);
        let event = AgentEvent {
            event_id: eid,
            seq: 0,
            ts: if ts > 0 { ts } else { now },
            received_at: now,
            agent_id,
            kind: kind.into(),
            source: source.into(),
            data,
        };
        let binding = self
            .buckets
            .entry(agent_id)
            .or_insert_with(|| std::sync::Mutex::new(Bucket::new()));
        let pushed = {
            let mut bucket = binding.lock().unwrap();
            if event_id.is_some()
                && (bucket.ring.iter().any(|e| e.event_id == eid)
                    || bucket.cleared_ids.contains(&eid))
            {
                return None;
            }
            bucket.push(event)
        };

        // Persist asynchronously; never block the caller.
        if let Some(store) = &self.store {
            let store = Arc::clone(store);
            let ev = pushed.clone();
            tokio::spawn(async move {
                store.append_event(&ev).await;
            });
        }
        Some(pushed)
    }

    /// Remove all current events of an agent from memory and disk.
    /// Returns the number of persisted events removed.
    pub async fn clear(&self, agent_id: Uuid) -> anyhow::Result<usize> {
        let (cleared_seq, cleared_ids) = {
            let binding = self
                .buckets
                .entry(agent_id)
                .or_insert_with(|| std::sync::Mutex::new(Bucket::new()));
            let mut guard = binding.lock().unwrap();
            let bucket = &mut *guard;
            bucket.cleared_ids.extend(bucket.ring.drain(..).map(|e| e.event_id));
            let excess = bucket.cleared_ids.len().saturating_sub(MAX_EVENTS);
            bucket.cleared_ids.drain(..excess);
            (bucket.next_seq - 1, Vec::from(bucket.cleared_ids.clone()))
        };
        match &self.store {
            Some(store) => store.clear_events(agent_id, cleared_seq, cleared_ids).await,
            None => Ok(0),
        }
    }

    pub fn stats_for(&self, agent_id: Uuid) -> AgentEventStats {
        let Some(entry) = self.buckets.get(&agent_id) else {
            return AgentEventStats::default();
        };
        let bucket = entry.lock().unwrap();
        let mut stats = AgentEventStats {
            event_count: bucket.ring.len(),
            last_seq: bucket.ring.back().map(|e| e.seq).unwrap_or(0),
            last_event_at: bucket.ring.back().map(|e| e.ts),
            ..Default::default()
        };

        let mut in_turn = false;
        let mut active_tools: HashMap<String, String> = HashMap::new();
        let mut active_tasks_map: HashMap<String, (String, Option<i64>)> = HashMap::new();
        let mut last_tool_name: Option<String> = None;
        let mut pending_question: Option<(Option<String>, serde_json::Value)> = None;
        let mut last_turn_activity_ms: i64 = 0;

        for ev in &bucket.ring {
            let d = &ev.data;
            match ev.kind.as_str() {
                "error" | "launch.failed" => {
                    stats.error_count += 1;
                }
                "turn.started" => {
                    let prompt = d.get("prompt").and_then(|v| v.as_str()).unwrap_or("");
                    if !is_internal_prompt(prompt) {
                        in_turn = true;
                        last_turn_activity_ms = ev.ts;
                    }
                }
                "turn.message" => {
                    in_turn = true;
                    last_turn_activity_ms = ev.ts;
                }
                "turn.completed" => {
                    let stop = d.get("stop_reason").and_then(|v| v.as_str()).unwrap_or("");
                    if stop != "tool_use" {
                        in_turn = false;
                        active_tools.clear();
                        last_tool_name = None;
                        pending_question = None;
                    }
                    last_turn_activity_ms = ev.ts;
                }
                "tool.started" => {
                    in_turn = true;
                    let tool = d
                        .get("tool")
                        .and_then(|v| v.as_str())
                        .unwrap_or("tool")
                        .to_string();
                    let cid = d
                        .get("call_id")
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                        .unwrap_or_else(|| format!("seq-{}", ev.seq));
                    if tool == "AskUserQuestion" && pending_question.is_none() {
                        let questions = extract_questions_from_tool_args(d);
                        if !questions.is_empty() {
                            pending_question = Some((
                                Some(cid.clone()),
                                serde_json::json!({
                                    "call_id": cid,
                                    "ts": ev.ts,
                                    "questions": questions,
                                }),
                            ));
                        }
                    }
                    last_tool_name = Some(tool.clone());
                    active_tools.insert(cid, tool);
                    last_turn_activity_ms = ev.ts;
                }
                "tool.completed" | "tool.failed" => {
                    if ev.kind == "tool.failed" || d.get("ok").and_then(|v| v.as_bool()) == Some(false) {
                        stats.error_count += 1;
                    }
                    if let Some(cid) = d.get("call_id").and_then(|v| v.as_str()) {
                        active_tools.remove(cid);
                        if let Some((Some(qcid), _)) = &pending_question
                            && qcid == cid
                        {
                            pending_question = None;
                        }
                    } else {
                        active_tools.clear();
                    }
                    last_tool_name = active_tools.values().next().cloned();
                    last_turn_activity_ms = ev.ts;
                }
                "agent.question" => {
                    in_turn = true;
                    let cid = d.get("call_id").and_then(|v| v.as_str()).map(str::to_string);
                    let mut q_obj = d.clone();
                    if let Some(map) = q_obj.as_object_mut() {
                        map.entry("ts".to_string()).or_insert_with(|| serde_json::json!(ev.ts));
                    }
                    pending_question = Some((cid, q_obj));
                    last_turn_activity_ms = ev.ts;
                }
                "agent.question_answered" => {
                    if let Some(cid) = d.get("call_id").and_then(|v| v.as_str()) {
                        if let Some((Some(qcid), _)) = &pending_question
                            && qcid == cid
                        {
                            pending_question = None;
                        }
                    } else {
                        pending_question = None;
                    }
                    last_turn_activity_ms = ev.ts;
                }
                "task.started" => {
                    if let Some(tid) = d.get("task_id").and_then(|v| v.as_str()) {
                        let kind = d
                            .get("kind")
                            .and_then(|v| v.as_str())
                            .unwrap_or("background")
                            .to_string();
                        let exp = d.get("expires_at").and_then(|v| v.as_i64());
                        active_tasks_map.insert(tid.to_string(), (kind, exp));
                    }
                }
                "task.completed" => {
                    if let Some(tid) = d.get("task_id").and_then(|v| v.as_str()) {
                        active_tasks_map.remove(tid);
                    }
                }
                "agent.disconnected" => {
                    in_turn = false;
                    active_tools.clear();
                    active_tasks_map.clear();
                    last_tool_name = None;
                    pending_question = None;
                }
                "agent.status" => {
                    if d.get("status").and_then(|v| v.as_str()) == Some("idle")
                        && active_tools.is_empty()
                        && pending_question.is_none()
                    {
                        in_turn = false;
                    }
                }
                _ => {}
            }
            if ev.kind.starts_with("subagent.") {
                stats.has_subagents = true;
            }
        }

        let now = now_ms();
        for (kind, exp) in active_tasks_map.values() {
            if let Some(e) = exp
                && *e <= now
            {
                continue;
            }
            if kind == "monitor" {
                stats.active_monitors += 1;
            } else {
                stats.active_tasks += 1;
            }
        }
        if let Some((_, q_val)) = pending_question {
            stats.activity = "waiting_input".to_string();
            stats.current_tool = Some("AskUserQuestion".to_string());
            stats.pending_question = Some(q_val);
        } else if !active_tools.is_empty() {
            stats.activity = "tool".to_string();
            stats.current_tool = last_tool_name.or_else(|| active_tools.values().next().cloned());
        } else if in_turn && now.saturating_sub(last_turn_activity_ms) < THINKING_STALE_MS {
            stats.activity = "thinking".to_string();
        } else {
            stats.activity = "idle".to_string();
        }

        stats
    }

    pub fn since(&self, agent_id: Uuid, after: u64) -> Vec<AgentEvent> {
        let Some(entry) = self.buckets.get(&agent_id) else { return vec![] };
        let bucket = entry.lock().unwrap();
        bucket.ring.iter().filter(|e| e.seq > after).cloned().collect()
    }

    pub fn subscribe(&self, agent_id: Uuid) -> broadcast::Receiver<AgentEvent> {
        let binding = self
            .buckets
            .entry(agent_id)
            .or_insert_with(|| std::sync::Mutex::new(Bucket::new()));
        binding.lock().unwrap().tx.subscribe()
    }

    pub fn total(&self) -> usize {
        self.buckets.iter().map(|e| e.lock().unwrap().ring.len()).sum()
    }
}

fn is_internal_prompt(prompt: &str) -> bool {
    let s = prompt.trim_start();
    s.starts_with("<command-name>")
        || s.starts_with("<command-message>")
        || s.starts_with("<local-command-")
        || s.starts_with("<system-reminder>")
        || s.starts_with("[Request interrupted by user")
}

fn extract_questions_from_tool_args(data: &serde_json::Value) -> Vec<serde_json::Value> {
    if let Some(arr) = data.get("questions").and_then(|v| v.as_array()) {
        return arr.clone();
    }
    let Some(args) = data.get("args") else {
        return Vec::new();
    };
    if let Some(arr) = args.get("questions").and_then(|v| v.as_array()) {
        return arr.clone();
    }
    if let Some(s) = args.as_str()
        && let Ok(parsed) = serde_json::from_str::<serde_json::Value>(s)
        && let Some(arr) = parsed.get("questions").and_then(|v| v.as_array())
    {
        return arr.clone();
    }
    Vec::new()
}
