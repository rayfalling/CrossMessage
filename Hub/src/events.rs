//! In-memory agent event store with SSE broadcast and redb persistence.

use std::collections::VecDeque;
use std::sync::Arc;

use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::util::now_ms;

pub const MAX_EVENTS: usize = 2000;
const BROADCAST_CAP: usize = 256;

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
    tx: broadcast::Sender<AgentEvent>,
}

impl Bucket {
    fn new() -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAP);
        Self { ring: VecDeque::new(), next_seq: 1, tx }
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
        let event = binding.lock().unwrap().push(event);

        // Persist asynchronously; never block the caller.
        if let Some(store) = &self.store {
            let store = Arc::clone(store);
            let ev = event.clone();
            tokio::spawn(async move {
                store.append_event(&ev).await;
            });
        }
        event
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
