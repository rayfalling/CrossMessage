//! Embedded persistence for delivery state, room history, and file metadata.

pub mod jsonl;
pub mod redb_store;

pub use redb_store::{AgentRecord, FileMeta, SendResultRecord, Store};
