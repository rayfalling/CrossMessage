//! In-memory agent event store with SSE broadcast.
//!
//! Each agent gets a ring buffer of up to `MAX_EVENTS` events. Consumers
//! subscribe with `subscribe()` and receive a stream of JSON-serialised
//! `AgentEvent` values via `tokio::sync::broadcast`.

use std::collections::VecDeque;
use std::sync::Arc;

use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::util::now_ms;

pub const MAX_EVENTS: usize = 2000;
const BROADCAST_CAP: usize = 256;

// ── Event types ───────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentEvent {
    pub event_id: Uuid,
    /// Hub-assigned monotonic sequence per agent.
    pub seq: u64,
    /// Milliseconds since Unix epoch (adapter observation time).
    pub ts: i64,
    /// Hub receive time.
    pub received_at: i64,
    pub agent_id: Uuid,
    pub kind: String,
    #[serde(default)]
    pub source: String,
    pub data: serde_json::Value,
}

// ── Per-agent bucket ──────────────────────────────────────────────────

struct Bucket {
    ring: VecDeque<AgentEvent>,
    next_seq: u64,
    tx: broadcast::Sender<AgentEvent>,
}

impl Bucket {
    fn new() -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAP);
        Self { ring: VecDeque::new(), next_seq: 1, tx }
    }

    fn push(&mut self, mut event: AgentEvent) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        event.seq = seq;
        if self.ring.len() >= MAX_EVENTS {
            self.ring.pop_front();
        }
        self.ring.push_back(event.clone());
        let _ = self.tx.send(event);
        seq
    }
}

// ── Store ─────────────────────────────────────────────────────────────

pub struct EventStore {
    buckets: DashMap<Uuid, std::sync::Mutex<Bucket>>,
}

impl Default for EventStore {
    fn default() -> Self { Self { buckets: DashMap::new() } }
}

impl EventStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Append an event for `agent_id`. Hub fills `seq`, `received_at`.
    pub fn push(
        &self,
        agent_id: Uuid,
        kind: impl Into<String>,
        source: impl Into<String>,
        data: serde_json::Value,
    ) -> AgentEvent {
        let event = AgentEvent {
            event_id: Uuid::now_v7(),
            seq: 0,
            ts: now_ms(),
            received_at: now_ms(),
            agent_id,
            kind: kind.into(),
            source: source.into(),
            data,
        };
        let binding = self
            .buckets
            .entry(agent_id)
            .or_insert_with(|| std::sync::Mutex::new(Bucket::new()));
        let mut bucket = binding.lock().unwrap();
        bucket.push(event.clone());
        event
    }

    /// Return all buffered events for `agent_id` with seq > `after`.
    pub fn since(&self, agent_id: Uuid, after: u64) -> Vec<AgentEvent> {
        let Some(entry) = self.buckets.get(&agent_id) else { return vec![] };
        let bucket = entry.lock().unwrap();
        bucket.ring.iter().filter(|e| e.seq > after).cloned().collect()
    }

    /// Subscribe to live events for `agent_id`.
    pub fn subscribe(&self, agent_id: Uuid) -> broadcast::Receiver<AgentEvent> {
        let binding = self
            .buckets
            .entry(agent_id)
            .or_insert_with(|| std::sync::Mutex::new(Bucket::new()));
        binding.lock().unwrap().tx.subscribe()
    }

    /// Total buffered event count across all agents.
    pub fn total(&self) -> usize {
        self.buckets.iter().map(|e| e.lock().unwrap().ring.len()).sum()
    }
}
