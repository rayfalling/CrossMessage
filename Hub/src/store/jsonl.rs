//! Append-only JSONL helpers for audit logs and room history.

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use sha2::{Digest, Sha256};

/// Per-file append locks. JSONL appends are serialized in-process so a single
/// write cannot interleave with another writer on the same file.
static FILE_LOCKS: LazyLock<Mutex<HashMap<PathBuf, Arc<Mutex<()>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn lock_for(path: &Path) -> Arc<Mutex<()>> {
    let mut locks = FILE_LOCKS.lock().unwrap_or_else(|e| e.into_inner());
    locks
        .entry(path.to_path_buf())
        .or_insert_with(|| Arc::new(Mutex::new(())))
        .clone()
}

/// Append one JSON line with a single `write_all`. The parent directory is
/// created on demand.
pub fn append_line(path: &Path, line: &str) -> std::io::Result<()> {
    let lock = lock_for(path);
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());

    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;

    let mut buffer = Vec::with_capacity(line.len() + 1);
    buffer.extend_from_slice(line.as_bytes());
    buffer.push(b'\n');
    file.write_all(&buffer)?;
    Ok(())
}

pub fn room_log_path(root: &Path, room: &str) -> PathBuf {
    // Room names are case-sensitive in the protocol, but common filesystems
    // are not. Append a short hash of the exact name so `Build` and `build`
    // never share a log file.
    let digest = Sha256::digest(room.as_bytes());
    let suffix = hex::encode(&digest[..4]);
    root.join("logs")
        .join("rooms")
        .join(format!("{room}-{suffix}.jsonl"))
}

pub fn audit_log_path(root: &Path, date: &str) -> PathBuf {
    root.join("logs").join(format!("audit-{date}.jsonl"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_log_paths_are_case_distinct() {
        let root = Path::new("data");
        let lower = room_log_path(root, "build");
        let upper = room_log_path(root, "Build");
        assert_ne!(lower, upper);
        assert_eq!(lower, room_log_path(root, "build"));
        assert!(lower.to_string_lossy().contains("build-"));
        assert!(lower.to_string_lossy().ends_with(".jsonl"));
    }

    #[test]
    fn concurrent_appends_stay_line_atomic() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("logs").join("audit.jsonl");
        let mut handles = Vec::new();
        for writer in 0..8 {
            let path = path.clone();
            handles.push(std::thread::spawn(move || {
                for line in 0..50 {
                    append_line(&path, &format!("writer-{writer}-line-{line}")).expect("append");
                }
            }));
        }
        for handle in handles {
            handle.join().expect("writer thread");
        }

        let contents = std::fs::read_to_string(&path).expect("read log");
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 400);
        for line in lines {
            let parts: Vec<&str> = line.split('-').collect();
            assert_eq!(parts.len(), 4, "torn line: {line:?}");
            assert!(parts[0] == "writer" && parts[2] == "line");
        }
    }
}
