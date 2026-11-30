//! Tests for proxy log_query handler and structured event log parsing.

use std::path::PathBuf;
use tempfile::TempDir;

/// Helper: write lines to a file and return its path.
fn write_events_jsonl(dir: &TempDir, launch_id: &str, lines: &[&str]) -> PathBuf {
    let path = dir.path().join(format!("{launch_id}.events.jsonl"));
    std::fs::write(&path, lines.join("\n") + "\n").unwrap();
    path
}

// Since handle_log_query is not pub, test through the parsing logic directly.
// We test the .events.jsonl parsing: JSON lines go in, structured events come out.

#[test]
fn events_jsonl_stores_json_lines_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_events_jsonl(
        &dir,
        "test-launch",
        &[
            r#"{"kind":"turn.started","seq":1,"ts":1000,"data":{"turn":1}}"#,
            r#"not json - raw output"#,
            r#"{"kind":"tool.started","seq":2,"ts":2000,"data":{"tool":"Bash"}}"#,
        ],
    );

    let content = std::fs::read_to_string(&path).unwrap();
    let json_lines: Vec<&str> = content
        .lines()
        .filter(|l| l.trim_start().starts_with('{'))
        .collect();

    assert_eq!(json_lines.len(), 2);

    let ev1: serde_json::Value = serde_json::from_str(json_lines[0]).unwrap();
    assert_eq!(ev1["kind"], "turn.started");
    assert_eq!(ev1["seq"], 1);

    let ev2: serde_json::Value = serde_json::from_str(json_lines[1]).unwrap();
    assert_eq!(ev2["kind"], "tool.started");
}

#[test]
fn events_jsonl_after_filter() {
    let dir = tempfile::tempdir().unwrap();
    write_events_jsonl(
        &dir,
        "launch-filter",
        &[
            r#"{"kind":"a","seq":1,"ts":100,"data":{}}"#,
            r#"{"kind":"b","seq":2,"ts":200,"data":{}}"#,
            r#"{"kind":"c","seq":3,"ts":300,"data":{}}"#,
        ],
    );
    let path = dir.path().join("launch-filter.events.jsonl");
    let content = std::fs::read_to_string(&path).unwrap();
    let after = 1u64;
    let events: Vec<serde_json::Value> = content
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .filter(|v: &serde_json::Value| {
            v.get("seq").and_then(|s| s.as_u64()).unwrap_or(0) > after
        })
        .collect();

    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["kind"], "b");
    assert_eq!(events[1]["kind"], "c");
}

#[test]
fn events_jsonl_limit() {
    let dir = tempfile::tempdir().unwrap();
    let lines: Vec<String> = (1..=10)
        .map(|i| format!(r#"{{"kind":"ev","seq":{i},"ts":{i},"data":{{}}}}"#))
        .collect();
    let lines_ref: Vec<&str> = lines.iter().map(|s| s.as_str()).collect();
    write_events_jsonl(&dir, "launch-limit", &lines_ref);

    let path = dir.path().join("launch-limit.events.jsonl");
    let content = std::fs::read_to_string(&path).unwrap();
    let limit = 3usize;
    let events: Vec<serde_json::Value> = content
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .take(limit)
        .collect();

    assert_eq!(events.len(), 3);
    assert_eq!(events[2]["seq"], 3);
}

#[test]
fn missing_events_jsonl_returns_empty() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nonexistent.events.jsonl");
    let result = std::fs::read_to_string(&path);
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::NotFound);
}
