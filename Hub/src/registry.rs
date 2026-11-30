//! In-memory registry of online agents and their outbound queues.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, Ordering};

use dashmap::DashMap;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::auth::Role;
use crate::net::ws::Outbound;
use crate::protocol::{AgentInfo, AgentStatus, AgentSummary, Codec, ServerFrame, WireFrame};

pub struct AgentEntry {
    /// Unique per WebSocket connection. A reconnecting agent reuses its
    /// canonical id but gets a fresh `conn_id`.
    pub conn_id: Uuid,
    pub id: Uuid,
    pub info: AgentInfo,
    pub address: String,
    /// Negotiated protocol version (1 or 2).
    pub protocol: u8,
    /// Role of the credential that opened this connection, or Admin for the
    /// legacy shared token.
    pub role: Role,
    status: AtomicU8,
    pub last_seen: AtomicI64,
    pub codec: Codec,
    pub tx: mpsc::Sender<Outbound>,
    pub cancel: CancellationToken,
    /// Per-connection outbound byte budget.
    pub budget: Arc<Semaphore>,
    pub budget_bytes: usize,
    /// Ensures agent-wide teardown (rooms, ephemeral purge, presence) runs once.
    pub cleaned: AtomicBool,
}

impl AgentEntry {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        conn_id: Uuid,
        id: Uuid,
        info: AgentInfo,
        codec: Codec,
        protocol: u8,
        role: Role,
        tx: mpsc::Sender<Outbound>,
        cancel: CancellationToken,
        budget_bytes: usize,
        now: i64,
    ) -> Self {
        Self {
            conn_id,
            id,
            address: info.address(),
            info,
            protocol,
            role,
            status: AtomicU8::new(0),
            last_seen: AtomicI64::new(now),
            codec,
            tx,
            cancel,
            budget: Arc::new(Semaphore::new(budget_bytes)),
            budget_bytes,
            cleaned: AtomicBool::new(false),
        }
    }

    pub fn status(&self) -> AgentStatus {
        match self.status.load(Ordering::Relaxed) {
            1 => AgentStatus::Busy,
            _ => AgentStatus::Idle,
        }
    }

    pub fn set_status(&self, status: AgentStatus) {
        self.status.store(
            match status {
                AgentStatus::Idle => 0,
                AgentStatus::Busy => 1,
            },
            Ordering::Relaxed,
        );
    }

    pub fn touch(&self, now: i64) {
        self.last_seen.store(now, Ordering::Relaxed);
    }

    pub fn summary(&self) -> AgentSummary {
        AgentSummary {
            id: self.id,
            address: self.address.clone(),
            machine: self.info.machine.clone(),
            harness: self.info.harness.clone(),
            name: self.info.name.clone(),
            role: self.role.effective(),
            status: self.status(),
            last_seen: self.last_seen.load(Ordering::Relaxed),
            ip: self.info.ip.clone(),
            port: self.info.port,
        }
    }

    /// Reserve `wire.data.len()` bytes from this connection's budget and
    /// produce a frame carrying the permit. `None` means the client is too far
    /// behind and should be evicted.
    pub fn frame_outbound(
        &self,
        wire: WireFrame,
        drop_after: Option<(Uuid, Uuid)>,
    ) -> Option<Outbound> {
        let permits = self.reserve(wire.data.len())?;
        Some(Outbound::Frame {
            wire,
            drop_after,
            close_after: false,
            permit: permits,
        })
    }

    fn reserve(&self, bytes: usize) -> Option<Option<OwnedSemaphorePermit>> {
        if bytes == 0 {
            return Some(None);
        }
        let amount = u32::try_from(bytes).ok()?;
        match self.budget.clone().try_acquire_many_owned(amount) {
            Ok(permit) => Some(Some(permit)),
            Err(_) => None,
        }
    }
}

#[derive(Default)]
pub struct Registry {
    agents: DashMap<Uuid, Arc<AgentEntry>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, entry: Arc<AgentEntry>) {
        self.agents.insert(entry.id, entry);
    }

    pub fn get(&self, id: Uuid) -> Option<Arc<AgentEntry>> {
        self.agents.get(&id).map(|entry| Arc::clone(&entry))
    }

    pub fn contains(&self, id: Uuid) -> bool {
        self.agents.contains_key(&id)
    }

    pub fn len(&self) -> usize {
        self.agents.len()
    }

    pub fn is_empty(&self) -> bool {
        self.agents.is_empty()
    }

    /// Remove only if the currently stored entry belongs to `conn_id`.
    pub fn disconnect(&self, id: Uuid, conn_id: Uuid) -> Option<Arc<AgentEntry>> {
        let removed = self
            .agents
            .remove_if(&id, |_, entry| entry.conn_id == conn_id)
            .map(|(_, value)| value);
        if let Some(entry) = &removed {
            entry.cancel.cancel();
        }
        removed
    }

    /// Remove by id regardless of connection (used by the liveness sweeper).
    pub fn evict(&self, id: Uuid) -> Option<Arc<AgentEntry>> {
        let entry = self.agents.remove(&id).map(|(_, value)| value);
        if let Some(entry) = &entry {
            entry.cancel.cancel();
        }
        entry
    }

    pub fn find_by_address(&self, address: &str) -> Vec<Arc<AgentEntry>> {
        self.agents
            .iter()
            .filter(|entry| entry.address == address)
            .map(|entry| Arc::clone(entry.value()))
            .collect()
    }

    pub fn online_agents(&self) -> Vec<Arc<AgentEntry>> {
        self.agents
            .iter()
            .map(|entry| Arc::clone(entry.value()))
            .collect()
    }

    pub fn summaries(&self) -> Vec<AgentSummary> {
        let mut out: Vec<AgentSummary> = self.agents.iter().map(|entry| entry.summary()).collect();
        out.sort_by(|a, b| {
            a.machine
                .cmp(&b.machine)
                .then(a.harness.cmp(&b.harness))
                .then(a.name.cmp(&b.name))
                .then(a.id.cmp(&b.id))
        });
        out
    }

    /// Number of distinct agent addresses online. Takeover guarantees this
    /// equals the number of connections today, but the distinction is explicit
    /// for `/health`.
    pub fn unique_address_count(&self) -> usize {
        let mut addresses = std::collections::HashSet::new();
        for entry in self.agents.iter() {
            addresses.insert(entry.address.clone());
        }
        addresses.len()
    }

    /// Encode a frame for the recipient's negotiated codec and enqueue it.
    /// A full queue or exhausted byte budget means the client is too slow and
    /// is evicted.
    pub fn push(&self, id: Uuid, frame: &ServerFrame) -> bool {
        let Some(entry) = self.get(id) else {
            return false;
        };
        let wire = match WireFrame::new(entry.codec, frame) {
            Ok(wire) => wire,
            Err(err) => {
                tracing::error!(%err, agent = %entry.address, "failed to encode outbound frame");
                return false;
            }
        };
        self.enqueue_frame(&entry, wire, None)
    }

    /// Like [`Registry::push`], but deletes the direct message after the write.
    pub fn push_ephemeral(&self, id: Uuid, frame: &ServerFrame, msg_id: Uuid) -> bool {
        let Some(entry) = self.get(id) else {
            return false;
        };
        let wire = match WireFrame::new(entry.codec, frame) {
            Ok(wire) => wire,
            Err(err) => {
                tracing::error!(%err, agent = %entry.address, "failed to encode outbound frame");
                return false;
            }
        };
        self.enqueue_frame(&entry, wire, Some((entry.id, msg_id)))
    }

    pub fn enqueue_raw(&self, id: Uuid, outbound: Outbound) -> bool {
        let Some(entry) = self.get(id) else {
            return false;
        };
        self.enqueue(&entry, outbound)
    }

    fn enqueue_frame(
        &self,
        entry: &Arc<AgentEntry>,
        wire: WireFrame,
        drop_after: Option<(Uuid, Uuid)>,
    ) -> bool {
        let Some(outbound) = entry.frame_outbound(wire, drop_after) else {
            tracing::warn!(
                agent = %entry.address,
                budget = entry.budget_bytes,
                "outbound byte budget exhausted; evicting"
            );
            self.disconnect(entry.id, entry.conn_id);
            return false;
        };
        self.enqueue(entry, outbound)
    }

    fn enqueue(&self, entry: &Arc<AgentEntry>, outbound: Outbound) -> bool {
        match entry.tx.try_send(outbound) {
            Ok(()) => true,
            Err(err) => {
                tracing::warn!(agent = %entry.address, %err, "outbound queue full or closed; evicting");
                self.disconnect(entry.id, entry.conn_id);
                false
            }
        }
    }

    pub fn broadcast(&self, frame: &ServerFrame) {
        self.broadcast_except(frame, None);
    }

    /// Send to every online agent except `except` (typically the sender).
    pub fn broadcast_except(&self, frame: &ServerFrame, except: Option<Uuid>) {
        for entry in self.online_agents() {
            if Some(entry.id) == except {
                continue;
            }
            let wire = match WireFrame::new(entry.codec, frame) {
                Ok(wire) => wire,
                Err(err) => {
                    tracing::error!(%err, agent = %entry.address, "failed to encode broadcast");
                    continue;
                }
            };
            self.enqueue_frame(&entry, wire, None);
        }
    }

    /// Evict agents that have not sent anything for `timeout_ms`. Removal is
    /// guarded by the connection id captured during the scan, so a takeover
    /// between scan and removal cannot evict the new connection.
    pub fn sweep(&self, now: i64, timeout_ms: i64) -> Vec<Arc<AgentEntry>> {
        let stale: Vec<(Uuid, Uuid)> = self
            .agents
            .iter()
            .filter(|entry| now - entry.last_seen.load(Ordering::Relaxed) > timeout_ms)
            .map(|entry| (entry.id, entry.conn_id))
            .collect();
        stale
            .into_iter()
            .filter_map(|(id, conn_id)| self.disconnect(id, conn_id))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{AgentInfo, Body, Envelope, MsgKind, PROTOCOL_VERSION, TextBody, To};

    fn info() -> AgentInfo {
        AgentInfo {
            machine: "m1".to_string(),
            harness: "cc".to_string(),
            name: "slow".to_string(),
            id: None,
            rooms: Vec::new(),
            session: None,
            session_secret: None,
            cwd: None,
            ip: None,
            port: None,
            caps: Vec::new(),
        }
    }

    fn entry(budget: usize) -> (Arc<AgentEntry>, mpsc::Receiver<Outbound>) {
        let (tx, rx) = mpsc::channel(8);
        let entry = Arc::new(AgentEntry::new(
            Uuid::now_v7(),
            Uuid::now_v7(),
            info(),
            Codec::Json,
            PROTOCOL_VERSION,
            Role::Admin,
            tx,
            CancellationToken::new(),
            budget,
            0,
        ));
        (entry, rx)
    }

    fn big_message() -> ServerFrame {
        ServerFrame::Msg {
            msg: Envelope {
                id: Uuid::now_v7(),
                seq: 1,
                from: "m1/cc/sender".to_string(),
                from_id: Uuid::now_v7(),
                to: To::Broadcast,
                kind: MsgKind::Text,
                thread_id: None,
                reply_to: None,
                sent_at: 0,
                expires_at: None,
                ack_required: true,
                body: Body::Text(TextBody {
                    text: "x".repeat(200),
                }),
            },
        }
    }

    #[tokio::test]
    async fn byte_budget_evicts_slow_clients() {
        let (entry, mut rx) = entry(64);
        let registry = Registry::new();
        registry.insert(entry.clone());

        assert!(registry.push(entry.id, &ServerFrame::Pong { ts: 1 }));
        let first = rx.recv().await.expect("queued frame");
        // Dropping the queued frame releases its byte permits.
        drop(first);

        assert!(registry.push(entry.id, &ServerFrame::Pong { ts: 2 }));
        let _held = rx.recv().await.expect("queued frame");

        // The next frame cannot fit in the remaining budget and evicts the
        // connection instead of growing memory without bound.
        assert!(!registry.push(entry.id, &big_message()));
        assert!(!registry.contains(entry.id));
        assert!(entry.cancel.is_cancelled());
    }

    #[test]
    fn disconnect_does_not_remove_a_replacement_connection() {
        let (first, _rx) = entry(64);
        let id = first.id;
        let registry = Registry::new();
        registry.insert(first.clone());

        let (tx, _rx2) = mpsc::channel(4);
        let second = Arc::new(AgentEntry::new(
            Uuid::now_v7(),
            id,
            info(),
            Codec::Json,
            PROTOCOL_VERSION,
            Role::Admin,
            tx,
            CancellationToken::new(),
            64,
            0,
        ));
        registry.insert(second.clone());

        assert!(registry.disconnect(id, first.conn_id).is_none());
        let current = registry.get(id).expect("replacement still registered");
        assert_eq!(current.conn_id, second.conn_id);
        assert!(!second.cancel.is_cancelled());
    }
}
