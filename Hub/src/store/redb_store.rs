//! redb-backed store.
//!
//! All blocking database work runs inside [`tokio::task::spawn_blocking`], and
//! writes are additionally serialized by a mutex. Sequence numbers are handed
//! out by per-agent / per-room in-memory atomics. Counters are persisted in
//! `meta` with a max-write (never lowered), restored from `meta` at startup,
//! and repaired once for legacy databases by scanning the corresponding table
//! prefix and raising any stale counter to the actual maximum.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::UNIX_EPOCH;

use anyhow::Context;
use dashmap::DashMap;
use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::auth::{AuthorizationRecord, CredentialRecord};
use crate::error::HubError;
use crate::protocol::{AgentInfo, Envelope, RoomAck, SendStatus, To};
use crate::store::jsonl;
use crate::util::now_ms;

const AGENTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("agents");
const INBOX: TableDefinition<&[u8], &[u8]> = TableDefinition::new("inbox");
const INBOX_BY_ID: TableDefinition<&[u8], &[u8]> = TableDefinition::new("inbox_by_id");
const ROOM_MESSAGES: TableDefinition<&[u8], &[u8]> = TableDefinition::new("room_messages");
const ROOM_CURSORS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("room_cursors");
const AGENT_ROOMS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("agent_rooms");
const FILES: TableDefinition<&[u8], &[u8]> = TableDefinition::new("files");
const META: TableDefinition<&[u8], &[u8]> = TableDefinition::new("meta");
const CREDENTIALS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("credentials");
const AGENT_CREDENTIALS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("agent_credentials");
const AUTHORIZATIONS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("authorizations");
const SEND_RESULTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("send_results");

const ALL_TABLES: [TableDefinition<'static, &'static [u8], &'static [u8]>; 12] = [
    AGENTS,
    INBOX,
    INBOX_BY_ID,
    ROOM_MESSAGES,
    ROOM_CURSORS,
    AGENT_ROOMS,
    FILES,
    META,
    CREDENTIALS,
    AGENT_CREDENTIALS,
    AUTHORIZATIONS,
    SEND_RESULTS,
];

/// One-time marker for building the `agent_rooms` index from legacy cursors.
const AGENT_ROOMS_MIGRATION: &[u8] = b"migrated:agent_rooms";

/// One-time marker for repairing legacy sequence counters that regressed.
const SEQ_REPAIR_MARKER: &[u8] = b"repaired:seq_counters:v1";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentRecord {
    pub id: Uuid,
    pub address: String,
    pub machine: String,
    pub harness: String,
    pub name: String,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub ip: Option<String>,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub caps: Vec<String>,
    /// Opaque host session reference used for wake (v2).
    #[serde(default)]
    pub session: Option<String>,
    /// HMAC of the session id that owns this address (credential mode).
    #[serde(default)]
    pub session_hash: Option<String>,
    /// HMAC of the headless session secret that owns this address.
    #[serde(default)]
    pub session_secret_hash: Option<String>,
    /// Effective role last reported for this agent.
    #[serde(default)]
    pub role: crate::auth::Role,
    /// Role granted by the token before lineage downgrade.
    #[serde(default)]
    pub token_role: crate::auth::Role,
    pub last_seen: i64,
    /// Canonical records own the address -> id mapping and are the only ones
    /// accepted by routing. Records written by older builds default to
    /// canonical (they predate the field).
    #[serde(default = "default_true")]
    pub canonical: bool,
    /// The operator released this address; do not revive it on startup.
    #[serde(default)]
    pub released: bool,
}

fn default_true() -> bool {
    true
}

impl AgentRecord {
    pub fn from_info(id: Uuid, info: &AgentInfo) -> Self {
        Self {
            id,
            address: info.address(),
            machine: info.machine.clone(),
            harness: info.harness.clone(),
            name: info.name.clone(),
            cwd: info.cwd.clone(),
            ip: info.ip.clone(),
            port: info.port,
            caps: info.caps.clone(),
            session: info.session.clone(),
            session_hash: None,
            session_secret_hash: None,
            role: crate::auth::Role::Member,
            token_role: crate::auth::Role::Member,
            last_seen: now_ms(),
            canonical: true,
            released: false,
        }
    }

    /// Attach the effective role to a freshly built record.
    pub fn with_role(mut self, role: crate::auth::Role) -> Self {
        self.role = role.effective();
        self
    }

    /// Attach both the effective and the token role.
    pub fn with_roles(mut self, role: crate::auth::Role, token_role: crate::auth::Role) -> Self {
        self.role = role.effective();
        self.token_role = token_role.effective();
        self
    }

    /// Attach a session binding to a freshly built record.
    pub fn with_binding(
        mut self,
        session_hash: Option<String>,
        session_secret_hash: Option<String>,
    ) -> Self {
        self.session_hash = session_hash;
        self.session_secret_hash = session_secret_hash;
        self
    }
}

/// Cached positive/negative send outcome for `(agent_id, request_id)`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendResultRecord {
    pub agent_id: Uuid,
    pub request_id: String,
    /// SHA-256 of the serialized `IncomingMessage`, hex.
    pub payload_hash: String,
    pub status: SendStatus,
    #[serde(default)]
    pub envelope_id: Option<Uuid>,
    #[serde(default)]
    pub seq: Option<u64>,
    #[serde(default)]
    pub to: Option<To>,
    #[serde(default)]
    pub code: Option<crate::error::ErrorCode>,
    #[serde(default)]
    pub message: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileMeta {
    pub file_id: String,
    pub name: String,
    pub size: u64,
    pub sha256: String,
    #[serde(default)]
    pub content_type: Option<String>,
    pub created_at: i64,
}

struct Counters {
    agents: DashMap<Uuid, AtomicU64>,
    rooms: DashMap<String, AtomicU64>,
}

impl Counters {
    fn new() -> Self {
        Self {
            agents: DashMap::new(),
            rooms: DashMap::new(),
        }
    }

    fn next_agent(&self, id: Uuid) -> u64 {
        self.agents
            .entry(id)
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_add(1, Ordering::SeqCst)
            + 1
    }

    fn next_room(&self, room: &str) -> u64 {
        self.rooms
            .entry(room.to_string())
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_add(1, Ordering::SeqCst)
            + 1
    }

    fn room_max(&self, room: &str) -> u64 {
        self.rooms
            .get(room)
            .map(|v| v.load(Ordering::SeqCst))
            .unwrap_or(0)
    }

    fn observe_agent(&self, id: Uuid, seq: u64) {
        self.agents
            .entry(id)
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_max(seq, Ordering::SeqCst);
    }

    fn observe_room(&self, room: &str, seq: u64) {
        self.rooms
            .entry(room.to_string())
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_max(seq, Ordering::SeqCst);
    }
}

pub struct Store {
    db: Arc<Database>,
    root: PathBuf,
    counters: Counters,
    writes: Arc<Mutex<()>>,
}

fn agent_bytes(id: Uuid) -> [u8; 16] {
    *id.as_bytes()
}

fn inbox_key(agent: Uuid, seq: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(24);
    key.extend_from_slice(&agent_bytes(agent));
    key.extend_from_slice(&seq.to_be_bytes());
    key
}

fn inbox_by_id_key(agent: Uuid, id: Uuid) -> Vec<u8> {
    let mut key = Vec::with_capacity(32);
    key.extend_from_slice(&agent_bytes(agent));
    key.extend_from_slice(&agent_bytes(id));
    key
}

fn room_prefix(room: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(room.len() + 1);
    key.extend_from_slice(room.as_bytes());
    key.push(0);
    key
}

fn room_message_key(room: &str, seq: u64) -> Vec<u8> {
    let mut key = room_prefix(room);
    key.extend_from_slice(&seq.to_be_bytes());
    key
}

fn room_cursor_key(room: &str, agent: Uuid) -> Vec<u8> {
    let mut key = room_prefix(room);
    key.extend_from_slice(&agent_bytes(agent));
    key
}

fn agent_room_prefix(agent: Uuid) -> Vec<u8> {
    let mut key = agent_bytes(agent).to_vec();
    key.push(0);
    key
}

fn agent_room_key(agent: Uuid, room: &str) -> Vec<u8> {
    let mut key = agent_room_prefix(agent);
    key.extend_from_slice(room.as_bytes());
    key
}

/// Key for a cached send result: agent id + NUL + raw request id.
fn send_result_key(agent: Uuid, request_id: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(17 + request_id.len());
    key.extend_from_slice(&agent_bytes(agent));
    key.push(0);
    key.extend_from_slice(request_id.as_bytes());
    key
}

fn agent_seq_meta_key(id: Uuid) -> Vec<u8> {
    let mut key = b"a:".to_vec();
    key.extend_from_slice(hex::encode(agent_bytes(id)).as_bytes());
    key
}

fn room_seq_meta_key(room: &str) -> Vec<u8> {
    let mut key = b"r:".to_vec();
    key.extend_from_slice(room.as_bytes());
    key
}

fn read_u64(value: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    if value.len() == 8 {
        buf.copy_from_slice(value);
    }
    u64::from_be_bytes(buf)
}

fn room_from_cursor_key(key: &[u8]) -> Option<String> {
    if key.len() < 18 {
        return None;
    }
    let room = &key[..key.len() - 17];
    std::str::from_utf8(room).ok().map(|s| s.to_string())
}

/// Retention expiry for direct messages: either the sender's absolute
/// `expires_at` hint or the hub's inbox TTL has passed.
fn is_retention_expired(envelope: &Envelope, now: i64, inbox_ttl_ms: i64) -> bool {
    envelope.expires_at.is_some_and(|expires| expires < now)
        || envelope.sent_at.saturating_add(inbox_ttl_ms) < now
}

fn is_absolutely_expired(envelope: &Envelope, now: i64) -> bool {
    envelope.expires_at.is_some_and(|expires| expires < now)
}

/// Remove stale upload staging files (older than one hour) and report how many
/// were deleted.
fn file_modified_ms(metadata: &std::fs::Metadata, fallback: i64) -> i64 {
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(fallback)
}

fn cleanup_tmp_files(root: &Path, now: i64) -> usize {
    let mut removed = 0;
    let Ok(entries) = std::fs::read_dir(root.join("tmp")) else {
        return 0;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if now.saturating_sub(file_modified_ms(&metadata, now)) > 3_600_000
            && std::fs::remove_file(&path).is_ok()
        {
            removed += 1;
        }
    }
    removed
}

/// Remove content-addressed blobs that have no metadata and are older than one
/// hour. The age guard leaves a window for an upload between rename and
/// metadata insertion.
fn cleanup_orphan_blobs(root: &Path, known: &HashSet<String>, now: i64) -> usize {
    let mut removed = 0;
    let Ok(entries) = std::fs::read_dir(root.join("files")) else {
        return 0;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if !crate::files::is_sha256_hex(&name) || known.contains(&name) {
            continue;
        }
        let path = entry.path();
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        if now.saturating_sub(file_modified_ms(&metadata, now)) > 3_600_000
            && std::fs::remove_file(&path).is_ok()
        {
            removed += 1;
        }
    }
    removed
}

/// Counters for one retention sweep, for logging/tests.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SweepStats {
    pub inbox_removed: usize,
    pub rooms_trimmed: usize,
    pub files_removed: usize,
    pub orphan_blobs_removed: usize,
    pub tmp_removed: usize,
}

/// `(seq, message id, sent_at, expires_at)` for one inbox row during a sweep.
type InboxRow = (u64, Uuid, i64, Option<i64>);

/// A JSONL audit record is best-effort: failures are logged, not propagated.
pub struct AuditRecord {
    pub event: String,
    pub fields: serde_json::Value,
}

impl Store {
    pub async fn open(root: PathBuf) -> anyhow::Result<Self> {
        tokio::task::spawn_blocking(move || Self::open_blocking(&root))
            .await
            .context("store open task panicked")?
    }

    fn open_blocking(root: &Path) -> anyhow::Result<Self> {
        std::fs::create_dir_all(root)
            .with_context(|| format!("creating data dir {}", root.display()))?;
        std::fs::create_dir_all(root.join("files"))?;
        std::fs::create_dir_all(root.join("logs").join("rooms"))?;
        std::fs::create_dir_all(root.join("tmp"))?;

        // No uploads can be in flight at startup; discard stale staging files.
        if let Ok(entries) = std::fs::read_dir(root.join("tmp")) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|ext| ext.to_str()) == Some("part") {
                    let _ = std::fs::remove_file(path);
                }
            }
        }

        let db = Database::create(root.join("hub.redb"))
            .with_context(|| format!("opening {}", root.join("hub.redb").display()))?;
        {
            let write = db.begin_write()?;
            for definition in ALL_TABLES {
                let _ = write.open_table(definition)?;
            }
            write.commit()?;
        }
        Self::migrate_agent_rooms(&db)?;
        Self::repair_seq_counters(&db)?;

        let store = Self {
            db: Arc::new(db),
            root: root.to_path_buf(),
            counters: Counters::new(),
            writes: Arc::new(Mutex::new(())),
        };
        store.load_counters()?;
        Ok(store)
    }

    /// Build the `agent_rooms` index from legacy `room_cursors` rows once.
    /// This is a startup-only scan; normal operation uses prefix ranges.
    fn migrate_agent_rooms(db: &Database) -> anyhow::Result<()> {
        {
            let read = db.begin_read()?;
            let meta = read.open_table(META)?;
            if meta.get(AGENT_ROOMS_MIGRATION)?.is_some() {
                return Ok(());
            }
        }

        let write = db.begin_write()?;
        {
            let cursors = write.open_table(ROOM_CURSORS)?;
            let mut index = write.open_table(AGENT_ROOMS)?;
            for item in cursors.iter()? {
                let (key, _) = item?;
                let key = key.value();
                if key.len() < 18 {
                    continue;
                }
                let Some(room) = room_from_cursor_key(key) else {
                    continue;
                };
                let Ok(agent) = <[u8; 16]>::try_from(&key[key.len() - 16..]) else {
                    continue;
                };
                index.insert(
                    agent_room_key(Uuid::from_bytes(agent), &room).as_slice(),
                    b"".as_slice(),
                )?;
            }
            let mut meta = write.open_table(META)?;
            meta.insert(AGENT_ROOMS_MIGRATION, b"1".as_slice())?;
        }
        write.commit()?;
        Ok(())
    }

    /// One-time repair of sequence counters left below the actual maximum by
    /// older builds. Runs before counters are loaded and scans only each
    /// counter's corresponding table prefix.
    fn repair_seq_counters(db: &Database) -> anyhow::Result<()> {
        {
            let read = db.begin_read()?;
            let meta = read.open_table(META)?;
            if meta.get(SEQ_REPAIR_MARKER)?.is_some() {
                return Ok(());
            }
        }

        let write = db.begin_write()?;
        {
            let mut meta = write.open_table(META)?;
            let mut updates: Vec<(Vec<u8>, u64)> = Vec::new();
            {
                let inbox = write.open_table(INBOX)?;
                for entry in meta.range(b"a:".as_slice()..)? {
                    let (key, value) = entry?;
                    let key = key.value();
                    if !key.starts_with(b"a:") {
                        break;
                    }
                    let hex_id = &key[2..];
                    let Ok(bytes) = hex::decode(hex_id) else {
                        continue;
                    };
                    let Ok(bytes) = <[u8; 16]>::try_from(bytes.as_slice()) else {
                        continue;
                    };
                    let agent = Uuid::from_bytes(bytes);
                    let prefix = agent_bytes(agent).to_vec();
                    let mut actual_max = 0u64;
                    for item in inbox.range(prefix.as_slice()..)? {
                        let (stored_key, _) = item?;
                        let stored_key = stored_key.value();
                        if !stored_key.starts_with(&prefix) {
                            break;
                        }
                        if stored_key.len() == 24 {
                            actual_max = actual_max.max(read_u64(&stored_key[16..24]));
                        }
                    }
                    let effective = read_u64(value.value()).max(actual_max);
                    if effective > read_u64(value.value()) {
                        updates.push((key.to_vec(), effective));
                    }
                }
            }
            {
                let messages = write.open_table(ROOM_MESSAGES)?;
                for entry in meta.range(b"r:".as_slice()..)? {
                    let (key, value) = entry?;
                    let key = key.value();
                    if !key.starts_with(b"r:") {
                        break;
                    }
                    let Ok(room) = std::str::from_utf8(&key[2..]) else {
                        continue;
                    };
                    let prefix = room_prefix(room);
                    let mut actual_max = 0u64;
                    for item in messages.range(prefix.as_slice()..)? {
                        let (stored_key, _) = item?;
                        let stored_key = stored_key.value();
                        if !stored_key.starts_with(&prefix) {
                            break;
                        }
                        if stored_key.len() == prefix.len() + 8 {
                            actual_max = actual_max.max(read_u64(&stored_key[prefix.len()..]));
                        }
                    }
                    let current = read_u64(value.value());
                    let effective = current.max(actual_max);
                    if effective > current {
                        updates.push((key.to_vec(), effective));
                    }
                }
            }
            for (key, seq) in updates {
                meta.insert(key.as_slice(), seq.to_be_bytes().as_slice())?;
            }
            meta.insert(SEQ_REPAIR_MARKER, b"1".as_slice())?;
        }
        write.commit()?;
        Ok(())
    }

    fn load_counters(&self) -> anyhow::Result<()> {
        let rtx = self.db.begin_read()?;

        {
            let meta = rtx.open_table(META)?;
            for entry in meta.range(b"a:".as_slice()..)? {
                let (key, value) = entry?;
                let key = key.value();
                if !key.starts_with(b"a:") {
                    break;
                }
                let seq = read_u64(value.value());
                let hex_id = &key[2..];
                if hex_id.len() == 32
                    && let Ok(bytes) = hex::decode(hex_id)
                    && let Ok(bytes) = <[u8; 16]>::try_from(bytes.as_slice())
                {
                    self.counters.observe_agent(Uuid::from_bytes(bytes), seq);
                }
            }
        }

        {
            let meta = rtx.open_table(META)?;
            for entry in meta.range(b"r:".as_slice()..)? {
                let (key, value) = entry?;
                let key = key.value();
                if !key.starts_with(b"r:") {
                    break;
                }
                if let Ok(room) = std::str::from_utf8(&key[2..]) {
                    self.counters.observe_room(room, read_u64(value.value()));
                }
            }
        }

        Ok(())
    }

    /// Current highest assigned seq for a room (0 when the room is empty).
    pub fn room_max(&self, room: &str) -> u64 {
        self.counters.room_max(room)
    }

    pub async fn remember_agent(&self, record: AgentRecord) -> anyhow::Result<()> {
        let bytes = serde_json::to_vec(&record)?;
        let key = agent_bytes(record.id);
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            {
                let mut table = write.open_table(AGENTS)?;
                table.insert(key.as_slice(), bytes.as_slice())?;
            }
            write.commit()?;
            Ok(())
        })
        .await
        .context("store task panicked")??;
        Ok(())
    }

    pub async fn get_agent(&self, id: Uuid) -> anyhow::Result<Option<AgentRecord>> {
        let db = self.db.clone();
        let key = agent_bytes(id);
        let result = tokio::task::spawn_blocking(move || -> anyhow::Result<Option<AgentRecord>> {
            let read = db.begin_read()?;
            let table = read.open_table(AGENTS)?;
            let Some(value) = table.get(key.as_slice())? else {
                return Ok(None);
            };
            Ok(Some(serde_json::from_slice(value.value())?))
        })
        .await
        .context("store task panicked")??;
        Ok(result)
    }

    pub async fn agent_exists(&self, id: Uuid) -> anyhow::Result<bool> {
        Ok(self
            .get_agent(id)
            .await?
            .is_some_and(|record| record.canonical))
    }

    pub async fn all_agent_records(&self) -> anyhow::Result<Vec<AgentRecord>> {
        let db = self.db.clone();
        let records = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<AgentRecord>> {
            let read = db.begin_read()?;
            let table = read.open_table(AGENTS)?;
            let mut out = Vec::new();
            for entry in table.iter()? {
                let (key, value) = entry?;
                match serde_json::from_slice::<AgentRecord>(value.value()) {
                    Ok(record) => out.push(record),
                    Err(err) => {
                        let raw = key.value();
                        tracing::warn!(%err, key_len = raw.len(), "skipping undecodable agent record");
                    }
                }
            }
            Ok(out)
        })
        .await
        .context("store task panicked")??;
        Ok(records)
    }

    /// Insert or replace a credential verifier and (when bound) its agent index.
    pub async fn upsert_credential(&self, record: CredentialRecord) -> anyhow::Result<()> {
        let bytes = serde_json::to_vec(&record)?;
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            {
                let mut table = write.open_table(CREDENTIALS)?;
                table.insert(record.hash.as_bytes(), bytes.as_slice())?;
            }
            if let Some(agent_id) = record.agent_id {
                let mut index = write.open_table(AGENT_CREDENTIALS)?;
                index.insert(agent_bytes(agent_id).as_slice(), record.hash.as_bytes())?;
            }
            write.commit()?;
            Ok(())
        })
        .await
        .context("store task panicked")??;
        Ok(())
    }

    pub async fn credential_by_hash(&self, hash: &str) -> anyhow::Result<Option<CredentialRecord>> {
        let key = hash.as_bytes().to_vec();
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<Option<CredentialRecord>> {
            let read = db.begin_read()?;
            let table = read.open_table(CREDENTIALS)?;
            let Some(value) = table.get(key.as_slice())? else {
                return Ok(None);
            };
            Ok(Some(serde_json::from_slice(value.value())?))
        })
        .await
        .context("store task panicked")?
    }

    pub async fn credential_for_agent(
        &self,
        agent_id: Uuid,
    ) -> anyhow::Result<Option<CredentialRecord>> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<Option<CredentialRecord>> {
            let read = db.begin_read()?;
            let index = read.open_table(AGENT_CREDENTIALS)?;
            let Some(hash) = index.get(agent_bytes(agent_id).as_slice())? else {
                return Ok(None);
            };
            let table = read.open_table(CREDENTIALS)?;
            let Some(value) = table.get(hash.value())? else {
                return Ok(None);
            };
            Ok(Some(serde_json::from_slice(value.value())?))
        })
        .await
        .context("store task panicked")?
    }

    /// Update the address metadata on an agent's credential (rename/move).
    pub async fn update_credential_address(
        &self,
        agent_id: Uuid,
        address: &str,
    ) -> anyhow::Result<()> {
        let address = address.to_string();
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let hash = {
                let index = write.open_table(AGENT_CREDENTIALS)?;
                let Some(value) = index.get(agent_bytes(agent_id).as_slice())? else {
                    return Ok(());
                };
                value.value().to_vec()
            };
            let mut table = write.open_table(CREDENTIALS)?;
            let Some(value) = table.get(hash.as_slice())? else {
                return Ok(());
            };
            let mut record = serde_json::from_slice::<CredentialRecord>(value.value())?;
            record.address = Some(address);
            let bytes = serde_json::to_vec(&record)?;
            drop(value);
            table.insert(hash.as_slice(), bytes.as_slice())?;
            drop(table);
            write.commit()?;
            Ok(())
        })
        .await
        .context("store task panicked")??;
        Ok(())
    }

    /// Bind an unbound credential to an agent id and address. Refuses to
    /// overwrite a different credential already bound to the same id.
    pub async fn bind_credential(
        &self,
        hash: &str,
        agent_id: Uuid,
        address: &str,
    ) -> anyhow::Result<CredentialRecord> {
        let key = hash.as_bytes().to_vec();
        let address = address.to_string();
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<CredentialRecord> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let mut record = {
                let table = write.open_table(CREDENTIALS)?;
                let Some(value) = table.get(key.as_slice())? else {
                    anyhow::bail!("credential no longer exists");
                };
                serde_json::from_slice::<CredentialRecord>(value.value())?
            };
            if let Some(bound) = record.agent_id
                && bound != agent_id
            {
                anyhow::bail!("credential already bound to another agent");
            }
            {
                let index = write.open_table(AGENT_CREDENTIALS)?;
                if let Some(existing) = index.get(agent_bytes(agent_id).as_slice())?
                    && existing.value() != key.as_slice()
                {
                    anyhow::bail!("agent already has a different credential");
                }
            }
            record.agent_id = Some(agent_id);
            record.address = Some(address);
            let bytes = serde_json::to_vec(&record)?;
            {
                let mut table = write.open_table(CREDENTIALS)?;
                table.insert(key.as_slice(), bytes.as_slice())?;
            }
            {
                let mut index = write.open_table(AGENT_CREDENTIALS)?;
                index.insert(agent_bytes(agent_id).as_slice(), key.as_slice())?;
            }
            write.commit()?;
            Ok(record)
        })
        .await
        .context("store task panicked")?
    }

    /// Mark the agent's credential revoked. The index is kept as a tombstone so
    /// the credential cannot be silently rebound to a new identity.
    pub async fn revoke_credential(&self, agent_id: Uuid) -> anyhow::Result<Option<Uuid>> {
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<Option<Uuid>> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let hash = {
                let index = write.open_table(AGENT_CREDENTIALS)?;
                let Some(value) = index.get(agent_bytes(agent_id).as_slice())? else {
                    return Ok(None);
                };
                value.value().to_vec()
            };
            {
                let mut table = write.open_table(CREDENTIALS)?;
                let Some(value) = table.get(hash.as_slice())? else {
                    return Ok(None);
                };
                let mut record = serde_json::from_slice::<CredentialRecord>(value.value())?;
                record.revoked = true;
                let bytes = serde_json::to_vec(&record)?;
                drop(value);
                table.insert(hash.as_slice(), bytes.as_slice())?;
            }
            write.commit()?;
            Ok(Some(agent_id))
        })
        .await
        .context("store task panicked")?
    }

    /// Replace the agent's credential with a new verifier, marking the old one
    /// revoked. Returns the new record.
    pub async fn replace_credential(
        &self,
        agent_id: Uuid,
        mut new_record: CredentialRecord,
    ) -> anyhow::Result<CredentialRecord> {
        new_record.agent_id = Some(agent_id);
        let new_hash = new_record.hash.clone();
        let new_bytes = serde_json::to_vec(&new_record)?;
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<CredentialRecord> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let old_hash = {
                let index = write.open_table(AGENT_CREDENTIALS)?;
                let Some(value) = index.get(agent_bytes(agent_id).as_slice())? else {
                    anyhow::bail!("agent has no credential");
                };
                value.value().to_vec()
            };
            {
                let mut table = write.open_table(CREDENTIALS)?;
                let Some(value) = table.get(old_hash.as_slice())? else {
                    anyhow::bail!("agent credential record is missing");
                };
                let mut old = serde_json::from_slice::<CredentialRecord>(value.value())?;
                old.revoked = true;
                let old_bytes = serde_json::to_vec(&old)?;
                drop(value);
                table.insert(old_hash.as_slice(), old_bytes.as_slice())?;
                table.insert(new_hash.as_bytes(), new_bytes.as_slice())?;
            }
            {
                let mut index = write.open_table(AGENT_CREDENTIALS)?;
                index.insert(agent_bytes(agent_id).as_slice(), new_hash.as_bytes())?;
            }
            write.commit()?;
            Ok(new_record)
        })
        .await
        .context("store task panicked")?
    }

    pub async fn put_authorization(&self, record: AuthorizationRecord) -> anyhow::Result<()> {
        let bytes = serde_json::to_vec(&record)?;
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            {
                let mut table = write.open_table(AUTHORIZATIONS)?;
                table.insert(agent_bytes(record.agent_id).as_slice(), bytes.as_slice())?;
            }
            write.commit()?;
            Ok(())
        })
        .await
        .context("store task panicked")??;
        Ok(())
    }

    pub async fn authorization_for(
        &self,
        agent_id: Uuid,
    ) -> anyhow::Result<Option<AuthorizationRecord>> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<Option<AuthorizationRecord>> {
            let read = db.begin_read()?;
            let table = read.open_table(AUTHORIZATIONS)?;
            let Some(value) = table.get(agent_bytes(agent_id).as_slice())? else {
                return Ok(None);
            };
            Ok(Some(serde_json::from_slice(value.value())?))
        })
        .await
        .context("store task panicked")?
    }

    pub async fn revoke_authorization(&self, agent_id: Uuid) -> anyhow::Result<bool> {
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<bool> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let mut found = false;
            {
                let mut table = write.open_table(AUTHORIZATIONS)?;
                let updated = match table.get(agent_bytes(agent_id).as_slice())? {
                    Some(value) => {
                        let mut record =
                            serde_json::from_slice::<AuthorizationRecord>(value.value())?;
                        record.revoked_at = Some(now_ms());
                        Some(serde_json::to_vec(&record)?)
                    }
                    None => None,
                };
                if let Some(bytes) = updated {
                    table.insert(agent_bytes(agent_id).as_slice(), bytes.as_slice())?;
                    found = true;
                }
            }
            write.commit()?;
            Ok(found)
        })
        .await
        .context("store task panicked")?
    }

    pub async fn get_send_result(
        &self,
        agent_id: Uuid,
        request_id: &str,
    ) -> anyhow::Result<Option<SendResultRecord>> {
        let key = send_result_key(agent_id, request_id);
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<Option<SendResultRecord>> {
            let read = db.begin_read()?;
            let table = read.open_table(SEND_RESULTS)?;
            let Some(value) = table.get(key.as_slice())? else {
                return Ok(None);
            };
            Ok(Some(serde_json::from_slice(value.value())?))
        })
        .await
        .context("store task panicked")?
    }

    pub async fn put_send_result(&self, record: SendResultRecord) -> anyhow::Result<()> {
        let key = send_result_key(record.agent_id, &record.request_id);
        let bytes = serde_json::to_vec(&record)?;
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            {
                let mut table = write.open_table(SEND_RESULTS)?;
                table.insert(key.as_slice(), bytes.as_slice())?;
            }
            write.commit()?;
            Ok(())
        })
        .await
        .context("store task panicked")??;
        Ok(())
    }

    /// Delete cached send results older than `cutoff` epoch milliseconds.
    pub async fn sweep_send_results(&self, cutoff: i64) -> anyhow::Result<usize> {
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<usize> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let doomed = {
                let read = db.begin_read()?;
                let table = read.open_table(SEND_RESULTS)?;
                let mut keys = Vec::new();
                for entry in table.iter()? {
                    let (key, value) = entry?;
                    let record = serde_json::from_slice::<SendResultRecord>(value.value())?;
                    if record.created_at < cutoff {
                        keys.push(key.value().to_vec());
                    }
                }
                keys
            };
            if doomed.is_empty() {
                return Ok(0);
            }
            let write = db.begin_write()?;
            {
                let mut table = write.open_table(SEND_RESULTS)?;
                for key in &doomed {
                    table.remove(key.as_slice())?;
                }
            }
            write.commit()?;
            Ok(doomed.len())
        })
        .await
        .context("store task panicked")?
    }

    /// Persist a direct message in the recipient's inbox and return the
    /// envelope with its assigned sequence number.
    pub async fn put_direct(
        &self,
        recipient: Uuid,
        mut envelope: Envelope,
    ) -> anyhow::Result<Envelope> {
        let seq = self.counters.next_agent(recipient);
        envelope.seq = seq;
        let bytes = serde_json::to_vec(&envelope)?;
        let msg_id = envelope.id;
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            {
                let mut inbox = write.open_table(INBOX)?;
                inbox.insert(inbox_key(recipient, seq).as_slice(), bytes.as_slice())?;
                let mut by_id = write.open_table(INBOX_BY_ID)?;
                by_id.insert(
                    inbox_by_id_key(recipient, msg_id).as_slice(),
                    seq.to_be_bytes().as_slice(),
                )?;
                let mut meta = write.open_table(META)?;
                let seq_key = agent_seq_meta_key(recipient);
                let existing = meta
                    .get(seq_key.as_slice())?
                    .map(|value| read_u64(value.value()));
                let effective = existing.map_or(seq, |current| current.max(seq));
                meta.insert(seq_key.as_slice(), effective.to_be_bytes().as_slice())?;
            }
            write.commit()?;
            Ok(())
        })
        .await
        .context("store task panicked")??;

        Ok(envelope)
    }

    /// Remove acknowledged direct messages. Returns the ids that existed.
    pub async fn ack_direct(&self, recipient: Uuid, ids: &[Uuid]) -> anyhow::Result<Vec<Uuid>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids = ids.to_vec();
        let db = self.db.clone();
        let lock = self.writes.clone();
        let acked = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<Uuid>> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let mut acked = Vec::new();
            {
                let mut by_id = write.open_table(INBOX_BY_ID)?;
                let mut inbox = write.open_table(INBOX)?;
                for id in ids {
                    let key = inbox_by_id_key(recipient, id);
                    let Some(seq_guard) = by_id.get(key.as_slice())? else {
                        continue;
                    };
                    let seq = read_u64(seq_guard.value());
                    drop(seq_guard);
                    by_id.remove(key.as_slice())?;
                    inbox.remove(inbox_key(recipient, seq).as_slice())?;
                    acked.push(id);
                }
            }
            write.commit()?;
            Ok(acked)
        })
        .await
        .context("store task panicked")??;
        Ok(acked)
    }

    /// Delete a single ephemeral message after it has been written to the
    /// recipient's socket.
    pub async fn delete_ephemeral(&self, recipient: Uuid, id: Uuid) -> anyhow::Result<()> {
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            {
                let mut by_id = write.open_table(INBOX_BY_ID)?;
                let key = inbox_by_id_key(recipient, id);
                let Some(seq_guard) = by_id.get(key.as_slice())? else {
                    return Ok(());
                };
                let seq = read_u64(seq_guard.value());
                drop(seq_guard);
                by_id.remove(key.as_slice())?;
                let mut inbox = write.open_table(INBOX)?;
                inbox.remove(inbox_key(recipient, seq).as_slice())?;
            }
            write.commit()?;
            Ok(())
        })
        .await
        .context("store task panicked")??;
        Ok(())
    }

    /// Drop leftover ephemeral messages for an agent when its connection ends.
    pub async fn purge_ephemeral(&self, recipient: Uuid) -> anyhow::Result<()> {
        let doomed = self.ephemeral_doomed(recipient).await?;
        if !doomed.is_empty() {
            self.delete_inbox_rows(recipient, &doomed).await?;
        }
        Ok(())
    }

    /// Snapshot the ephemeral rows for one agent without taking the write
    /// lock. Callers that must avoid racing a takeover can capture this under
    /// the identity gate and delete the snapshot afterwards.
    pub async fn ephemeral_doomed(&self, recipient: Uuid) -> anyhow::Result<Vec<(u64, Uuid)>> {
        let db = self.db.clone();
        let doomed = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<(u64, Uuid)>> {
            let read = db.begin_read()?;
            let inbox = read.open_table(INBOX)?;
            let prefix = agent_bytes(recipient).to_vec();
            let mut doomed = Vec::new();
            for entry in inbox.range(prefix.as_slice()..)? {
                let (key, value) = entry?;
                let key = key.value();
                if !key.starts_with(&prefix) {
                    break;
                }
                if key.len() != 24 {
                    continue;
                }
                let Ok(envelope) = serde_json::from_slice::<Envelope>(value.value()) else {
                    continue;
                };
                if !envelope.ack_required {
                    doomed.push((read_u64(&key[16..24]), envelope.id));
                }
            }
            Ok(doomed)
        })
        .await
        .context("store task panicked")??;
        Ok(doomed)
    }

    /// Number of rows currently stored in an agent's inbox. Diagnostics and
    /// tests only; replay applies additional filtering.
    pub async fn inbox_len(&self, agent: Uuid) -> anyhow::Result<usize> {
        let db = self.db.clone();
        let count = tokio::task::spawn_blocking(move || -> anyhow::Result<usize> {
            let read = db.begin_read()?;
            let table = read.open_table(INBOX)?;
            let prefix = agent_bytes(agent).to_vec();
            let mut count = 0;
            for entry in table.range(prefix.as_slice()..)? {
                let (key, _) = entry?;
                let key = key.value();
                if !key.starts_with(&prefix) {
                    break;
                }
                if key.len() == 24 {
                    count += 1;
                }
            }
            Ok(count)
        })
        .await
        .context("store task panicked")??;
        Ok(count)
    }

    async fn replay_direct(
        &self,
        agent: Uuid,
        now: i64,
        inbox_ttl_ms: i64,
    ) -> anyhow::Result<Vec<Envelope>> {
        let db = self.db.clone();
        let direct = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<Envelope>> {
            let read = db.begin_read()?;
            let table = read.open_table(INBOX)?;
            let prefix = agent_bytes(agent).to_vec();
            let mut out = Vec::new();
            for entry in table.range(prefix.as_slice()..)? {
                let (key, value) = entry?;
                let key = key.value();
                if !key.starts_with(&prefix) {
                    break;
                }
                if key.len() != 24 {
                    continue;
                }
                let envelope: Envelope = match serde_json::from_slice(value.value()) {
                    Ok(envelope) => envelope,
                    Err(err) => {
                        tracing::warn!(%err, %agent, "skipping undecodable inbox row");
                        continue;
                    }
                };
                if !envelope.ack_required || is_retention_expired(&envelope, now, inbox_ttl_ms) {
                    continue;
                }
                out.push(envelope);
            }
            out.sort_by_key(|e| e.seq);
            Ok(out)
        })
        .await
        .context("store task panicked")??;
        Ok(direct)
    }

    /// Persist a room message and return it with its assigned room sequence.
    pub async fn put_room(&self, room: &str, mut envelope: Envelope) -> anyhow::Result<Envelope> {
        let seq = self.counters.next_room(room);
        envelope.seq = seq;
        let bytes = serde_json::to_vec(&envelope)?;
        let room_owned = room.to_string();
        let db = self.db.clone();
        let lock = self.writes.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            {
                let mut messages = write.open_table(ROOM_MESSAGES)?;
                messages.insert(
                    room_message_key(&room_owned, seq).as_slice(),
                    bytes.as_slice(),
                )?;
                let mut meta = write.open_table(META)?;
                let seq_key = room_seq_meta_key(&room_owned);
                let existing = meta
                    .get(seq_key.as_slice())?
                    .map(|value| read_u64(value.value()));
                let effective = existing.map_or(seq, |current| current.max(seq));
                meta.insert(seq_key.as_slice(), effective.to_be_bytes().as_slice())?;
            }
            write.commit()?;
            Ok(())
        })
        .await
        .context("store task panicked")??;

        if let Err(err) = self.append_room_log(room, &envelope).await {
            tracing::warn!(%err, room, "failed to append room history");
        }
        Ok(envelope)
    }

    async fn append_room_log(&self, room: &str, envelope: &Envelope) -> anyhow::Result<()> {
        let path = jsonl::room_log_path(&self.root, room);
        let line = serde_json::to_string(envelope)?;
        tokio::task::spawn_blocking(move || jsonl::append_line(&path, &line))
            .await
            .context("store task panicked")??;
        Ok(())
    }

    pub async fn room_backlog(
        &self,
        room: &str,
        after: u64,
        exclude_from: Option<Uuid>,
        now: i64,
    ) -> anyhow::Result<Vec<Envelope>> {
        let db = self.db.clone();
        let room_owned = room.to_string();
        let backlog = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<Envelope>> {
            let read = db.begin_read()?;
            let table = read.open_table(ROOM_MESSAGES)?;
            let prefix = room_prefix(&room_owned);
            let mut out = Vec::new();
            for entry in table.range(prefix.as_slice()..)? {
                let (key, value) = entry?;
                let key = key.value();
                if !key.starts_with(&prefix) {
                    break;
                }
                if key.len() != prefix.len() + 8 {
                    continue;
                }
                let seq = read_u64(&key[prefix.len()..]);
                if seq <= after {
                    continue;
                }
                let envelope: Envelope = match serde_json::from_slice(value.value()) {
                    Ok(envelope) => envelope,
                    Err(err) => {
                        tracing::warn!(%err, room = %room_owned, seq, "skipping undecodable room row");
                        continue;
                    }
                };
                if exclude_from == Some(envelope.from_id) || is_absolutely_expired(&envelope, now) {
                    continue;
                }
                out.push(envelope);
            }
            out.sort_by_key(|e| e.seq);
            Ok(out)
        })
        .await
        .context("store task panicked")??;
        Ok(backlog)
    }

    /// All rooms this agent belongs to (presence of a cursor row = membership).
    /// Uses the `agent_rooms` index, so this is a prefix range rather than a
    /// scan of every cursor row.
    pub async fn rooms_for(&self, agent: Uuid) -> anyhow::Result<Vec<(String, u64)>> {
        let db = self.db.clone();
        let rooms = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<(String, u64)>> {
            let read = db.begin_read()?;
            let prefix = agent_room_prefix(agent);
            let mut room_names = Vec::new();
            {
                let index = read.open_table(AGENT_ROOMS)?;
                for entry in index.range(prefix.as_slice()..)? {
                    let (key, _) = entry?;
                    let key = key.value();
                    if !key.starts_with(&prefix) {
                        break;
                    }
                    if let Ok(room) = std::str::from_utf8(&key[prefix.len()..]) {
                        room_names.push(room.to_string());
                    }
                }
            }

            let cursors = read.open_table(ROOM_CURSORS)?;
            let mut out = Vec::new();
            for room in room_names {
                let key = room_cursor_key(&room, agent);
                if let Some(value) = cursors.get(key.as_slice())? {
                    out.push((room, read_u64(value.value())));
                }
            }
            out.sort();
            Ok(out)
        })
        .await
        .context("store task panicked")??;
        Ok(rooms)
    }

    /// Join a room. New members start at the room's current max seq, so a join
    /// does not replay history. Returns the effective cursor.
    pub async fn join_room(&self, room: &str, agent: Uuid) -> anyhow::Result<u64> {
        let room_owned = room.to_string();
        let db = self.db.clone();
        let lock = self.writes.clone();
        let cursor = tokio::task::spawn_blocking(move || -> anyhow::Result<u64> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let key = room_cursor_key(&room_owned, agent);
            let effective;
            {
                let mut cursors = write.open_table(ROOM_CURSORS)?;
                if let Some(value) = cursors.get(key.as_slice())? {
                    effective = read_u64(value.value());
                } else {
                    // Read the committed room maximum inside the transaction
                    // and under the write lock, so a concurrent sender cannot
                    // move it between the read and the cursor insert.
                    let current_max = {
                        let meta = write.open_table(META)?;
                        meta.get(room_seq_meta_key(&room_owned).as_slice())?
                            .map(|value| read_u64(value.value()))
                            .unwrap_or(0)
                    };
                    cursors.insert(key.as_slice(), current_max.to_be_bytes().as_slice())?;
                    effective = current_max;
                }
                let mut index = write.open_table(AGENT_ROOMS)?;
                index.insert(
                    agent_room_key(agent, &room_owned).as_slice(),
                    b"".as_slice(),
                )?;
            }
            write.commit()?;
            Ok(effective)
        })
        .await
        .context("store task panicked")??;
        Ok(cursor)
    }

    pub async fn leave_room(&self, room: &str, agent: Uuid) -> anyhow::Result<bool> {
        let room_owned = room.to_string();
        let db = self.db.clone();
        let lock = self.writes.clone();
        let existed = tokio::task::spawn_blocking(move || -> anyhow::Result<bool> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let key = room_cursor_key(&room_owned, agent);
            let removed;
            {
                let mut table = write.open_table(ROOM_CURSORS)?;
                removed = table.remove(key.as_slice())?.is_some();
                let mut index = write.open_table(AGENT_ROOMS)?;
                index.remove(agent_room_key(agent, &room_owned).as_slice())?;
            }
            write.commit()?;
            Ok(removed)
        })
        .await
        .context("store task panicked")??;
        Ok(existed)
    }

    /// Advance a member's cursor only when `seq` is the immediate successor of
    /// the current cursor. This is used when the agent is the sender: the
    /// sender's own message is implicitly acked without skipping messages from
    /// other agents that are still unacked (and therefore still need replay).
    /// Returns the effective cursor, or `None` when not a member.
    pub async fn advance_room_cursor_if_next(
        &self,
        room: &str,
        agent: Uuid,
        seq: u64,
    ) -> anyhow::Result<Option<u64>> {
        let room_owned = room.to_string();
        let db = self.db.clone();
        let lock = self.writes.clone();
        let cursor = tokio::task::spawn_blocking(move || -> anyhow::Result<Option<u64>> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let key = room_cursor_key(&room_owned, agent);
            let result;
            {
                let mut table = write.open_table(ROOM_CURSORS)?;
                let current = {
                    let guard = table.get(key.as_slice())?;
                    guard.map(|value| read_u64(value.value()))
                };
                match current {
                    None => result = None,
                    Some(current) if current.checked_add(1) == Some(seq) => {
                        table.insert(key.as_slice(), seq.to_be_bytes().as_slice())?;
                        result = Some(seq);
                    }
                    Some(current) => result = Some(current),
                }
            }
            write.commit()?;
            Ok(result)
        })
        .await
        .context("store task panicked")??;
        Ok(cursor)
    }

    /// Apply room acks. Rooms the agent is not a member of are ignored.
    pub async fn ack_rooms(&self, agent: Uuid, acks: &[RoomAck]) -> anyhow::Result<Vec<RoomAck>> {
        if acks.is_empty() {
            return Ok(Vec::new());
        }
        let acks = acks.to_vec();
        // Clamp acks to the current room maximum: a client cannot fast-forward
        // its cursor past messages it has not seen.
        let caps: Vec<u64> = acks
            .iter()
            .map(|ack| self.counters.room_max(&ack.name))
            .collect();
        let db = self.db.clone();
        let lock = self.writes.clone();
        let effective = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<RoomAck>> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let mut out = Vec::new();
            {
                let mut table = write.open_table(ROOM_CURSORS)?;
                for (ack, cap) in acks.into_iter().zip(caps) {
                    let key = room_cursor_key(&ack.name, agent);
                    let Some(value) = table.get(key.as_slice())? else {
                        continue;
                    };
                    let current = read_u64(value.value());
                    drop(value);
                    let new = current.max(ack.seq.min(cap));
                    table.insert(key.as_slice(), new.to_be_bytes().as_slice())?;
                    out.push(RoomAck {
                        name: ack.name,
                        seq: new,
                    });
                }
            }
            write.commit()?;
            Ok(out)
        })
        .await
        .context("store task panicked")??;
        Ok(effective)
    }

    /// Everything an agent should receive on connect: unacked direct messages
    /// followed by room messages after each room cursor. Messages sent by the
    /// agent itself are never replayed, and retention-expired messages are
    /// skipped.
    pub async fn replay_for(
        &self,
        agent: Uuid,
        now: i64,
        inbox_ttl_ms: i64,
    ) -> anyhow::Result<(Vec<Envelope>, Vec<Envelope>)> {
        let rooms = self.rooms_for(agent).await?;
        let direct = self.replay_direct(agent, now, inbox_ttl_ms).await?;
        let mut room_messages = Vec::new();
        for (room, cursor) in rooms {
            let mut backlog = self.room_backlog(&room, cursor, Some(agent), now).await?;
            room_messages.append(&mut backlog);
        }
        Ok((direct, room_messages))
    }

    /// Insert file metadata only if the content hash is new. Returns the
    /// effective metadata (the first upload's metadata wins).
    pub async fn put_file(&self, meta: FileMeta) -> anyhow::Result<FileMeta> {
        let bytes = serde_json::to_vec(&meta)?;
        let key = meta.file_id.as_bytes().to_vec();
        let db = self.db.clone();
        let lock = self.writes.clone();
        let effective = tokio::task::spawn_blocking(move || -> anyhow::Result<FileMeta> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let existing = {
                let table = write.open_table(FILES)?;
                match table.get(key.as_slice())? {
                    Some(value) => Some(serde_json::from_slice::<FileMeta>(value.value())?),
                    None => None,
                }
            };
            let effective = match existing {
                Some(existing) => existing,
                None => {
                    {
                        let mut table = write.open_table(FILES)?;
                        table.insert(key.as_slice(), bytes.as_slice())?;
                    }
                    meta
                }
            };
            write.commit()?;
            Ok(effective)
        })
        .await
        .context("store task panicked")??;
        Ok(effective)
    }

    pub async fn get_file(&self, file_id: &str) -> anyhow::Result<Option<FileMeta>> {
        let key = file_id.as_bytes().to_vec();
        let db = self.db.clone();
        let meta = tokio::task::spawn_blocking(move || -> anyhow::Result<Option<FileMeta>> {
            let read = db.begin_read()?;
            let table = read.open_table(FILES)?;
            let Some(value) = table.get(key.as_slice())? else {
                return Ok(None);
            };
            Ok(Some(serde_json::from_slice(value.value())?))
        })
        .await
        .context("store task panicked")??;
        Ok(meta)
    }

    /// Files live at `<data_dir>/files/<sha256>`.
    pub fn file_path(&self, file_id: &str) -> PathBuf {
        self.root.join("files").join(file_id)
    }

    pub fn tmp_dir(&self) -> PathBuf {
        self.root.join("tmp")
    }

    /// Apply the retention policy: expired/oversized inboxes, trimmed room
    /// history, expired files, and stale upload temp files.
    ///
    /// Each agent and each room is handled as its own short transaction over a
    /// local key prefix, so the global write lock is never held while scanning
    /// the whole inbox or room history.
    pub async fn sweep(
        &self,
        now: i64,
        inbox_ttl_ms: i64,
        max_inbox_per_agent: usize,
        room_history_max: usize,
        file_ttl_ms: i64,
    ) -> anyhow::Result<SweepStats> {
        let mut stats = SweepStats::default();
        let (agents, rooms) = self.sweep_targets().await?;

        for agent in agents {
            let doomed = self
                .inbox_doomed(agent, now, inbox_ttl_ms, max_inbox_per_agent)
                .await?;
            if !doomed.is_empty() {
                stats.inbox_removed += self.delete_inbox_rows(agent, &doomed).await?;
            }
        }

        for room in rooms {
            let keys = self.room_doomed(&room, room_history_max, now).await?;
            if !keys.is_empty() {
                stats.rooms_trimmed += self.delete_room_rows(&keys).await?;
            }
        }

        let files = self.expired_files(now, file_ttl_ms).await?;
        let mut removable = Vec::new();
        for id in &files {
            match std::fs::remove_file(self.file_path(id)) {
                Ok(()) => removable.push(id.clone()),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    removable.push(id.clone());
                }
                Err(err) => {
                    tracing::warn!(
                        %err,
                        file_id = %id,
                        "failed to delete expired blob; keeping metadata for retry"
                    );
                }
            }
        }
        if !removable.is_empty() {
            stats.files_removed = self.delete_file_meta(&removable).await?;
        }

        let known = self.all_file_ids().await?;
        stats.orphan_blobs_removed = cleanup_orphan_blobs(&self.root, &known, now);
        stats.tmp_removed = cleanup_tmp_files(&self.root, now);
        Ok(stats)
    }

    /// Agent ids and room names that have sequence counters, read from `meta`
    /// with prefix ranges (the meta table is small).
    async fn sweep_targets(&self) -> anyhow::Result<(Vec<Uuid>, Vec<String>)> {
        let db = self.db.clone();
        let targets =
            tokio::task::spawn_blocking(move || -> anyhow::Result<(Vec<Uuid>, Vec<String>)> {
                let read = db.begin_read()?;
                let meta = read.open_table(META)?;
                let mut agents = Vec::new();
                for entry in meta.range(b"a:".as_slice()..)? {
                    let (key, _) = entry?;
                    let key = key.value();
                    if !key.starts_with(b"a:") {
                        break;
                    }
                    let hex_id = &key[2..];
                    if hex_id.len() == 32
                        && let Ok(bytes) = hex::decode(hex_id)
                        && let Ok(bytes) = <[u8; 16]>::try_from(bytes.as_slice())
                    {
                        agents.push(Uuid::from_bytes(bytes));
                    }
                }
                let mut rooms = Vec::new();
                for entry in meta.range(b"r:".as_slice()..)? {
                    let (key, _) = entry?;
                    let key = key.value();
                    if !key.starts_with(b"r:") {
                        break;
                    }
                    if let Ok(room) = std::str::from_utf8(&key[2..]) {
                        rooms.push(room.to_string());
                    }
                }
                Ok((agents, rooms))
            })
            .await
            .context("store task panicked")??;
        Ok(targets)
    }

    /// Which inbox rows for one agent are expired or beyond the per-agent cap.
    async fn inbox_doomed(
        &self,
        agent: Uuid,
        now: i64,
        inbox_ttl_ms: i64,
        max_inbox_per_agent: usize,
    ) -> anyhow::Result<Vec<(u64, Uuid)>> {
        let db = self.db.clone();
        let doomed = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<(u64, Uuid)>> {
            let read = db.begin_read()?;
            let table = read.open_table(INBOX)?;
            let prefix = agent_bytes(agent).to_vec();
            let mut rows: Vec<InboxRow> = Vec::new();
            for entry in table.range(prefix.as_slice()..)? {
                let (key, value) = entry?;
                let key = key.value();
                if !key.starts_with(&prefix) {
                    break;
                }
                if key.len() != 24 {
                    continue;
                }
                let seq = read_u64(&key[16..24]);
                let Ok(envelope) = serde_json::from_slice::<Envelope>(value.value()) else {
                    continue;
                };
                rows.push((seq, envelope.id, envelope.sent_at, envelope.expires_at));
            }
            rows.sort_by_key(|row| row.0);

            let mut doomed = Vec::new();
            let mut kept = Vec::with_capacity(rows.len());
            for row in rows {
                let ttl_expired = row.2.saturating_add(inbox_ttl_ms) < now;
                let abs_expired = row.3.is_some_and(|expires| expires < now);
                if ttl_expired || abs_expired {
                    doomed.push((row.0, row.1));
                } else {
                    kept.push(row);
                }
            }
            if kept.len() > max_inbox_per_agent {
                let excess = kept.len() - max_inbox_per_agent;
                for row in kept.drain(..excess) {
                    doomed.push((row.0, row.1));
                }
            }
            Ok(doomed)
        })
        .await
        .context("store task panicked")??;
        Ok(doomed)
    }

    pub async fn delete_inbox_rows(
        &self,
        agent: Uuid,
        doomed: &[(u64, Uuid)],
    ) -> anyhow::Result<usize> {
        let doomed = doomed.to_vec();
        let db = self.db.clone();
        let lock = self.writes.clone();
        let removed = tokio::task::spawn_blocking(move || -> anyhow::Result<usize> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let mut removed = 0;
            {
                let mut inbox = write.open_table(INBOX)?;
                let mut by_id = write.open_table(INBOX_BY_ID)?;
                for (seq, id) in doomed {
                    if inbox.remove(inbox_key(agent, seq).as_slice())?.is_some() {
                        removed += 1;
                    }
                    by_id.remove(inbox_by_id_key(agent, id).as_slice())?;
                }
            }
            write.commit()?;
            Ok(removed)
        })
        .await
        .context("store task panicked")??;
        Ok(removed)
    }

    /// Room history keys to delete: absolutely expired rows plus the oldest
    /// rows beyond `room_history_max`.
    async fn room_doomed(
        &self,
        room: &str,
        room_history_max: usize,
        now: i64,
    ) -> anyhow::Result<Vec<Vec<u8>>> {
        let db = self.db.clone();
        let room_owned = room.to_string();
        let keys = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<Vec<u8>>> {
            let read = db.begin_read()?;
            let table = read.open_table(ROOM_MESSAGES)?;
            let prefix = room_prefix(&room_owned);
            let mut rows: Vec<(u64, Vec<u8>)> = Vec::new();
            let mut doomed = Vec::new();
            for entry in table.range(prefix.as_slice()..)? {
                let (key, value) = entry?;
                let key = key.value();
                if !key.starts_with(&prefix) {
                    break;
                }
                if key.len() != prefix.len() + 8 {
                    continue;
                }
                let expired = serde_json::from_slice::<Envelope>(value.value())
                    .ok()
                    .is_some_and(|envelope| is_absolutely_expired(&envelope, now));
                if expired {
                    doomed.push(key.to_vec());
                } else {
                    rows.push((read_u64(&key[prefix.len()..]), key.to_vec()));
                }
            }
            rows.sort_by_key(|row| row.0);
            if rows.len() > room_history_max {
                let excess = rows.len() - room_history_max;
                doomed.extend(rows.drain(..excess).map(|(_, key)| key));
            }
            Ok(doomed)
        })
        .await
        .context("store task panicked")??;
        Ok(keys)
    }

    async fn delete_room_rows(&self, keys: &[Vec<u8>]) -> anyhow::Result<usize> {
        let keys = keys.to_vec();
        let db = self.db.clone();
        let lock = self.writes.clone();
        let removed = tokio::task::spawn_blocking(move || -> anyhow::Result<usize> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let mut removed = 0;
            {
                let mut table = write.open_table(ROOM_MESSAGES)?;
                for key in keys {
                    if table.remove(key.as_slice())?.is_some() {
                        removed += 1;
                    }
                }
            }
            write.commit()?;
            Ok(removed)
        })
        .await
        .context("store task panicked")??;
        Ok(removed)
    }

    async fn expired_files(&self, now: i64, file_ttl_ms: i64) -> anyhow::Result<Vec<String>> {
        let db = self.db.clone();
        let ids = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<String>> {
            let read = db.begin_read()?;
            let table = read.open_table(FILES)?;
            let mut ids = Vec::new();
            for entry in table.iter()? {
                let (_, value) = entry?;
                let Ok(meta) = serde_json::from_slice::<FileMeta>(value.value()) else {
                    continue;
                };
                if meta.created_at.saturating_add(file_ttl_ms) < now {
                    ids.push(meta.file_id);
                }
            }
            Ok(ids)
        })
        .await
        .context("store task panicked")??;
        Ok(ids)
    }

    async fn delete_file_meta(&self, ids: &[String]) -> anyhow::Result<usize> {
        let ids = ids.to_vec();
        let db = self.db.clone();
        let lock = self.writes.clone();
        let removed = tokio::task::spawn_blocking(move || -> anyhow::Result<usize> {
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let write = db.begin_write()?;
            let mut removed = 0;
            {
                let mut table = write.open_table(FILES)?;
                for id in ids {
                    if table.remove(id.as_bytes())?.is_some() {
                        removed += 1;
                    }
                }
            }
            write.commit()?;
            Ok(removed)
        })
        .await
        .context("store task panicked")??;
        Ok(removed)
    }

    async fn all_file_ids(&self) -> anyhow::Result<HashSet<String>> {
        let db = self.db.clone();
        let ids = tokio::task::spawn_blocking(move || -> anyhow::Result<HashSet<String>> {
            let read = db.begin_read()?;
            let table = read.open_table(FILES)?;
            let mut ids = HashSet::new();
            for entry in table.iter()? {
                let (key, _) = entry?;
                if let Ok(id) = std::str::from_utf8(key.value()) {
                    ids.insert(id.to_string());
                }
            }
            Ok(ids)
        })
        .await
        .context("store task panicked")??;
        Ok(ids)
    }

    /// Append an audit record to `logs/audit-YYYYMMDD.jsonl`.
    pub async fn audit(&self, event: &str, fields: serde_json::Value) {
        let mut object = match fields {
            serde_json::Value::Object(map) => map,
            other => {
                let mut map = serde_json::Map::new();
                map.insert("detail".to_string(), other);
                map
            }
        };
        object.insert("ts".to_string(), now_ms().into());
        object.insert(
            "event".to_string(),
            serde_json::Value::String(event.to_string()),
        );
        let line = match serde_json::to_string(&serde_json::Value::Object(object)) {
            Ok(line) => line,
            Err(err) => {
                tracing::warn!(%err, "failed to encode audit record");
                return;
            }
        };
        let date = chrono::Utc::now().format("%Y%m%d").to_string();
        let path = jsonl::audit_log_path(&self.root, &date);
        match tokio::task::spawn_blocking(move || jsonl::append_line(&path, &line)).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => tracing::warn!(%err, "failed to append audit record"),
            Err(err) => tracing::warn!(%err, "audit task panicked"),
        }
    }
}

impl From<anyhow::Error> for HubError {
    fn from(value: anyhow::Error) -> Self {
        HubError::Internal(value.to_string())
    }
}
