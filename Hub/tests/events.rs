mod common;

use common::{TOKEN, TestHub, wait_offline};
use crossmessage_hub::events::{EventStore, MAX_EVENTS};
use uuid::Uuid;

// ── EventStore unit tests ──────────────────────────────────────────────

#[test]
fn push_assigns_monotonic_seq() {
    let store = EventStore::new();
    let id = Uuid::now_v7();
    let e1 = store.push(id, "turn.started", "test", serde_json::json!({}));
    let e2 = store.push(id, "turn.completed", "test", serde_json::json!({}));
    assert_eq!(e1.seq, 1);
    assert_eq!(e2.seq, 2);
}

#[test]
fn since_returns_events_after_seq() {
    let store = EventStore::new();
    let id = Uuid::now_v7();
    for i in 0..5 {
        store.push(id, format!("event.{i}"), "test", serde_json::json!({}));
    }
    let events = store.since(id, 2);
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].seq, 3);
    assert_eq!(events[2].seq, 5);
}

#[test]
fn since_returns_all_on_zero() {
    let store = EventStore::new();
    let id = Uuid::now_v7();
    store.push(id, "a", "test", serde_json::json!({}));
    store.push(id, "b", "test", serde_json::json!({}));
    assert_eq!(store.since(id, 0).len(), 2);
}

#[test]
fn since_returns_empty_for_unknown_agent() {
    let store = EventStore::new();
    assert!(store.since(Uuid::now_v7(), 0).is_empty());
}

#[test]
fn ring_buffer_caps_at_max_events() {
    let store = EventStore::new();
    let id = Uuid::now_v7();
    for _ in 0..(MAX_EVENTS + 10) {
        store.push(id, "x", "test", serde_json::json!({}));
    }
    let events = store.since(id, 0);
    assert_eq!(events.len(), MAX_EVENTS);
    // Oldest events are dropped; min seq should be > 10.
    assert!(events[0].seq > 10);
}

#[test]
fn subscribe_receives_live_events() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let store = EventStore::new();
        let id = Uuid::now_v7();
        let mut rx = store.subscribe(id);
        store.push(id, "live.event", "test", serde_json::json!({"x": 1}));
        let ev = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            rx.recv(),
        )
        .await
        .expect("timeout")
        .expect("recv");
        assert_eq!(ev.kind, "live.event");
        assert_eq!(ev.data["x"], 1);
    });
}

#[test]
fn multiple_agents_are_independent() {
    let store = EventStore::new();
    let a = Uuid::now_v7();
    let b = Uuid::now_v7();
    store.push(a, "a.event", "test", serde_json::json!({}));
    store.push(a, "a.event", "test", serde_json::json!({}));
    store.push(b, "b.event", "test", serde_json::json!({}));
    assert_eq!(store.since(a, 0).len(), 2);
    assert_eq!(store.since(b, 0).len(), 1);
    // Seq is per-agent, starts at 1.
    assert_eq!(store.since(b, 0)[0].seq, 1);
}

// ── EventStore persistence tests ──────────────────────────────────────

#[tokio::test]
async fn events_persist_to_redb_and_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let agent_id = Uuid::now_v7();

    // Write events to store.
    {
        use crossmessage_hub::store::Store;
        let store = std::sync::Arc::new(Store::open(dir.path().to_path_buf()).await.unwrap());
        let events = EventStore::with_store(std::sync::Arc::clone(&store));
        events.push(agent_id, "turn.started", "test", serde_json::json!({"turn": 1}));
        events.push(agent_id, "tool.started", "test", serde_json::json!({"tool": "Bash"}));
        // Give async persist time to complete.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        // Verify persisted directly from store.
        let persisted = store.events_since(agent_id, 0, 100).await.unwrap();
        assert_eq!(persisted.len(), 2);
        assert_eq!(persisted[0].kind, "turn.started");
        assert_eq!(persisted[1].kind, "tool.started");
    }

    // Reopen store and warm up — events should be in ring buffer.
    {
        use crossmessage_hub::store::Store;
        let store = std::sync::Arc::new(Store::open(dir.path().to_path_buf()).await.unwrap());
        let events = EventStore::with_store_and_warmup(
            std::sync::Arc::clone(&store),
            &[agent_id],
        )
        .await;
        let ring = events.since(agent_id, 0);
        assert_eq!(ring.len(), 2);
        assert_eq!(ring[0].kind, "turn.started");
        assert_eq!(ring[1].kind, "tool.started");
    }
}

#[tokio::test]
async fn prune_events_removes_old_entries() {
    use crossmessage_hub::store::Store;
    let dir = tempfile::tempdir().unwrap();
    let agent_id = Uuid::now_v7();
    let store = std::sync::Arc::new(Store::open(dir.path().to_path_buf()).await.unwrap());
    let events = EventStore::with_store(std::sync::Arc::clone(&store));

    events.push(agent_id, "old", "test", serde_json::json!({}));
    events.push(agent_id, "new", "test", serde_json::json!({}));
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Prune with far-future cutoff — should remove all.
    let removed = store.prune_events(agent_id, i64::MAX).await.unwrap();
    assert_eq!(removed, 2);

    let remaining = store.events_since(agent_id, 0, 100).await.unwrap();
    assert!(remaining.is_empty());
}

// ── Telemetry HTTP endpoint tests ─────────────────────────────────────

#[tokio::test]
async fn telemetry_ingest_requires_auth() {
    let hub = TestHub::start().await;
    let client = reqwest::Client::new();

    // No auth.
    let res = client
        .post(hub.url("/api/agents/telemetry"))
        .json(&serde_json::json!({"events": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);
}

#[tokio::test]
async fn telemetry_ingest_rejects_non_child_token() {
    let hub = TestHub::start().await;
    let client = reqwest::Client::new();

    // Leader token (shared) has no agent_id → rejected.
    let res = client
        .post(hub.url("/api/agents/telemetry"))
        .bearer_auth(TOKEN)
        .json(&serde_json::json!({"events": [{"kind": "turn.started", "data": {}}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 400);
}

// ── UI snapshot tests ─────────────────────────────────────────────────

#[tokio::test]
async fn snapshot_requires_leader_token() {
    let hub = TestHub::start().await;
    let client = reqwest::Client::new();

    let res = client
        .get(hub.url("/api/ui/snapshot"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 401);
}

#[tokio::test]
async fn snapshot_returns_valid_json_for_leader() {
    let hub = TestHub::start().await;
    let client = reqwest::Client::new();

    let res = client
        .get(hub.url("/api/ui/snapshot"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    assert!(body["agents"].is_array());
    assert!(body["launches"].is_array());
    assert!(body["server_time"].is_number());
}

#[tokio::test]
async fn ui_console_served_at_slash_ui() {
    let hub = TestHub::start().await;
    let client = reqwest::Client::new();

    let res = client
        .get(hub.url("/ui"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let ct = res.headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(ct.contains("text/html"));
}

#[tokio::test]
async fn ui_modular_assets_served_with_correct_mime_and_404_unknown() {
    let hub = TestHub::start().await;
    let client = reqwest::Client::new();

    for (path, expected_mime) in [
        ("/ui/styles.css", "text/css"),
        ("/ui/js/main.js", "application/javascript"),
        ("/ui/js/store.js", "application/javascript"),
        ("/ui/js/views/tabs/messages.js", "application/javascript"),
        ("/ui/js/views/tabs/conversation.js", "application/javascript"),
        ("/ui/js/views/tabs/tools.js", "application/javascript"),
    ] {
        let res = client.get(hub.url(path)).send().await.unwrap();
        assert_eq!(res.status(), 200, "asset {path} should return 200");
        let ct = res
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(ct.contains(expected_mime), "asset {path} ct={ct}");
        assert!(res.headers().contains_key("content-security-policy"));
    }

    let missing = client.get(hub.url("/ui/js/does-not-exist.js")).send().await.unwrap();
    assert_eq!(missing.status(), 404);
}

#[tokio::test]
async fn telemetry_accepts_address_and_clear_purges_memory() {
    let hub = TestHub::start().await;
    let (agent, _welcome) = common::connect(&hub, "devbox", "claude-code", "alpha", &["json"])
        .await
        .unwrap();
    let client = reqwest::Client::new();

    let res = client
        .post(hub.url("/api/agents/telemetry"))
        .bearer_auth(TOKEN)
        .json(&serde_json::json!({
            "address": agent.address,
            "events": [
                {"kind": "turn.started", "data": {"turn": 1, "prompt": "hi"}},
                {"kind": "tool.started", "data": {"tool": "Read", "call_id": "c1", "args": "{}"}},
                {"kind": "tool.completed", "data": {"tool": "Read", "call_id": "c1", "ok": true, "result": "ok"}}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["count"], 3);

    // Snapshot reflects event counts and online status.
    let snap: serde_json::Value = client
        .get(hub.url("/api/ui/snapshot"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let found = snap["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == agent.id.to_string())
        .expect("agent in snapshot");
    assert_eq!(found["online"], true);
    assert!(found["event_count"].as_u64().unwrap() >= 4); // agent.connected + 3 telemetry

    // DELETE clears both redb and in-memory ring buffer.
    let del = client
        .delete(hub.url(&format!("/api/agents/{}/events", agent.id)))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), 200);

    let snap_after: serde_json::Value = client
        .get(hub.url("/api/ui/snapshot"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let found_after = snap_after["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == agent.id.to_string())
        .expect("agent in snapshot after clear");
    assert_eq!(found_after["event_count"], 0);
}

#[tokio::test]
async fn direct_message_emits_sent_and_received_events() {
    let hub = TestHub::start().await;
    let (mut alice, _) = common::connect(&hub, "m1", "claude-code", "alice", &["json"])
        .await
        .unwrap();
    let (bob, _) = common::connect(&hub, "m1", "claude-code", "bob", &["json"])
        .await
        .unwrap();

    alice
        .send_text_to(bob.id, "hello bob from alice")
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(80)).await;

    // Read SSE stream for bob and verify message.received arrives with full text.
    let client = reqwest::Client::new();
    let sse_url = hub.url(&format!("/api/agents/{}/events?after=0&token={TOKEN}", bob.id));
    let mut resp = client.get(&sse_url).send().await.unwrap();
    let mut collected = String::new();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Ok(Some(chunk))) =
            tokio::time::timeout(std::time::Duration::from_millis(300), resp.chunk()).await
        {
            collected.push_str(&String::from_utf8_lossy(&chunk));
            if collected.contains("message.received") && collected.contains("hello bob from alice") {
                break;
            }
        }
    }
    assert!(
        collected.contains("message.received") && collected.contains("hello bob from alice"),
        "expected message.received in SSE, got: {collected}"
    );

    // Verify alice also got message.sent.
    let sse_alice = hub.url(&format!("/api/agents/{}/events?after=0&token={TOKEN}", alice.id));
    let mut resp_a = client.get(&sse_alice).send().await.unwrap();
    let mut collected_a = String::new();
    let deadline_a = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline_a {
        if let Ok(Ok(Some(chunk))) =
            tokio::time::timeout(std::time::Duration::from_millis(300), resp_a.chunk()).await
        {
            collected_a.push_str(&String::from_utf8_lossy(&chunk));
            if collected_a.contains("message.sent") && collected_a.contains("hello bob from alice") {
                break;
            }
        }
    }
    assert!(
        collected_a.contains("message.sent") && collected_a.contains("hello bob from alice"),
        "expected message.sent in SSE, got: {collected_a}"
    );
}

#[tokio::test]
async fn activity_tracks_running_tool_and_ask_user_question() {
    let hub = TestHub::start().await;
    let (agent, _) = common::connect(&hub, "remote", "claude-code", "worker", &["json"])
        .await
        .unwrap();
    let client = reqwest::Client::new();

    // 1. turn.started -> activity = thinking
    client
        .post(hub.url("/api/agents/telemetry"))
        .bearer_auth(TOKEN)
        .json(&serde_json::json!({
            "agent_id": agent.id,
            "events": [{"kind": "turn.started", "data": {"turn": 1, "prompt": "deploy"}}]
        }))
        .send()
        .await
        .unwrap();
    let snap: serde_json::Value = client
        .get(hub.url("/api/ui/snapshot"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let a = snap["agents"].as_array().unwrap().iter().find(|x| x["id"] == agent.id.to_string()).unwrap();
    assert_eq!(a["activity"], "thinking");

    // 2. tool.started (Bash) -> activity = tool, current_tool = Bash
    client
        .post(hub.url("/api/agents/telemetry"))
        .bearer_auth(TOKEN)
        .json(&serde_json::json!({
            "agent_id": agent.id,
            "events": [{"kind": "tool.started", "data": {"tool": "Bash", "call_id": "t1"}}]
        }))
        .send()
        .await
        .unwrap();
    let snap: serde_json::Value = client
        .get(hub.url("/api/ui/snapshot"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let a = snap["agents"].as_array().unwrap().iter().find(|x| x["id"] == agent.id.to_string()).unwrap();
    assert_eq!(a["activity"], "tool");
    assert_eq!(a["current_tool"], "Bash");

    // 3. agent.question (AskUserQuestion) -> activity = waiting_input + pending_question
    client
        .post(hub.url("/api/agents/telemetry"))
        .bearer_auth(TOKEN)
        .json(&serde_json::json!({
            "agent_id": agent.id,
            "events": [
                {"kind": "tool.completed", "data": {"tool": "Bash", "call_id": "t1", "ok": true}},
                {"kind": "agent.question", "data": {
                    "call_id": "q1",
                    "questions": [{
                        "header": "Target",
                        "question": "Which env?",
                        "options": [{"label": "Staging", "description": "Safe"}, {"label": "Prod", "description": "Live"}]
                    }]
                }}
            ]
        }))
        .send()
        .await
        .unwrap();
    let snap: serde_json::Value = client
        .get(hub.url("/api/ui/snapshot"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let a = snap["agents"].as_array().unwrap().iter().find(|x| x["id"] == agent.id.to_string()).unwrap();
    assert_eq!(a["activity"], "waiting_input");
    assert_eq!(a["pending_question"]["questions"][0]["question"], "Which env?");

    // 4. agent.question_answered + turn.completed -> activity = idle, pending_question = null
    client
        .post(hub.url("/api/agents/telemetry"))
        .bearer_auth(TOKEN)
        .json(&serde_json::json!({
            "agent_id": agent.id,
            "events": [
                {"kind": "agent.question_answered", "data": {"call_id": "q1", "answer": "Staging"}},
                {"kind": "turn.completed", "data": {"turn": 1, "stop_reason": "end_turn"}}
            ]
        }))
        .send()
        .await
        .unwrap();
    let snap: serde_json::Value = client
        .get(hub.url("/api/ui/snapshot"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let a = snap["agents"].as_array().unwrap().iter().find(|x| x["id"] == agent.id.to_string()).unwrap();
    assert_eq!(a["activity"], "idle");
    assert!(a["pending_question"].is_null());
}

#[tokio::test]
async fn delete_agent_requires_leader_and_an_offline_session() {
    let hub = TestHub::start().await;
    let (agent, _) = common::connect(&hub, "box", "claude-code", "temp-1", &["json"])
        .await
        .unwrap();
    let agent_id = agent.id;
    let client = reqwest::Client::new();
    let url = hub.url(&format!("/api/agents/{agent_id}"));

    let anonymous = client.delete(&url).send().await.unwrap();
    assert_eq!(anonymous.status(), 401);

    let online = client.delete(&url).bearer_auth(TOKEN).send().await.unwrap();
    assert_eq!(online.status(), 409, "online sessions cannot be deleted");

    drop(agent);
    wait_offline(&hub, agent_id).await;

    let deleted = client.delete(&url).bearer_auth(TOKEN).send().await.unwrap();
    assert_eq!(deleted.status(), 200);
    let body: serde_json::Value = deleted.json().await.unwrap();
    assert_eq!(body["deleted"], true);
    assert_eq!(body["agent_id"], agent_id.to_string());

    let snap: serde_json::Value = client
        .get(hub.url("/api/ui/snapshot"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        snap["agents"]
            .as_array()
            .unwrap()
            .iter()
            .all(|a| a["id"] != agent_id.to_string()),
        "deleted session disappears from the snapshot"
    );

    // DELETE is idempotent: the released record still resolves, so a repeat
    // delete succeeds without resurrecting the session.
    let again = client.delete(&url).bearer_auth(TOKEN).send().await.unwrap();
    assert_eq!(again.status(), 200);
}

#[tokio::test]
async fn delete_agent_purges_telemetry_events() {
    let hub = TestHub::start().await;
    let (agent, _) = common::connect(&hub, "box", "claude-code", "temp-2", &["json"])
        .await
        .unwrap();
    let agent_id = agent.id;
    let client = reqwest::Client::new();

    let ingest = client
        .post(hub.url("/api/agents/telemetry"))
        .bearer_auth(TOKEN)
        .json(&serde_json::json!({
            "agent_id": agent_id,
            "events": [
                {"kind": "turn.started", "data": {"turn": 1, "prompt": "hi"}},
                {"kind": "tool.started", "data": {"tool": "Read", "call_id": "c1"}}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ingest.status(), 200);

    drop(agent);
    wait_offline(&hub, agent_id).await;

    let deleted = client
        .delete(hub.url(&format!("/api/agents/{agent_id}")))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 200);
    let body: serde_json::Value = deleted.json().await.unwrap();
    assert!(
        body["removed_events"].as_u64().unwrap_or(0) >= 3,
        "connect event plus telemetry should be purged, got {body}"
    );
}

// ── Clearing must be final ────────────────────────────────────────────

async fn post_failures(addr: std::net::SocketAddr, agent_id: Uuid, ids: &[Uuid]) -> u64 {
    let events: Vec<_> = ids
        .iter()
        .map(|id| {
            serde_json::json!({
                "event_id": id,
                "kind": "tool.failed",
                "data": {"tool": "Bash", "call_id": id, "ok": false, "error": "boom"}
            })
        })
        .collect();
    let body: serde_json::Value = reqwest::Client::new()
        .post(format!("http://{addr}/api/agents/telemetry"))
        .bearer_auth(TOKEN)
        .json(&serde_json::json!({"agent_id": agent_id, "events": events}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    body["count"].as_u64().unwrap()
}

async fn clear_events(addr: std::net::SocketAddr, agent_id: Uuid) {
    let res = reqwest::Client::new()
        .delete(format!("http://{addr}/api/agents/{agent_id}/events"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
}

async fn error_count(addr: std::net::SocketAddr, agent_id: Uuid) -> u64 {
    let snap: serde_json::Value = reqwest::Client::new()
        .get(format!("http://{addr}/api/ui/snapshot"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    snap["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == agent_id.to_string())
        .expect("agent in snapshot")["error_count"]
        .as_u64()
        .unwrap()
}

#[tokio::test]
async fn cleared_tool_failures_are_not_revived_by_replay() {
    let dir = tempfile::tempdir().unwrap();
    let hub = common::RestartableHub::start(dir.path()).await.unwrap();
    let (agent, _) = common::connect_to(hub.addr, TOKEN, "box", "claude-code", "replay", &["json"])
        .await
        .unwrap();
    let agent_id = agent.id;
    let first = [Uuid::now_v7(), Uuid::now_v7()];
    let second = [Uuid::now_v7()];

    assert_eq!(post_failures(hub.addr, agent_id, &first).await, 2);
    assert_eq!(error_count(hub.addr, agent_id).await, 2);
    clear_events(hub.addr, agent_id).await;
    assert_eq!(post_failures(hub.addr, agent_id, &first).await, 0);

    // A new failure is still reported, and a second clear keeps the first one.
    assert_eq!(post_failures(hub.addr, agent_id, &second).await, 1);
    clear_events(hub.addr, agent_id).await;
    clear_events(hub.addr, agent_id).await;
    assert_eq!(post_failures(hub.addr, agent_id, &first).await, 0);
    assert_eq!(post_failures(hub.addr, agent_id, &second).await, 0);
    assert_eq!(error_count(hub.addr, agent_id).await, 0);

    agent.close().await.unwrap();
    common::wait_offline_at(hub.addr, TOKEN, agent_id).await;
    hub.stop().await;

    // The adapter can also replay after a Hub restart.
    let hub = common::RestartableHub::start_with_retry(dir.path()).await.unwrap();
    assert_eq!(post_failures(hub.addr, agent_id, &first).await, 0);
    assert_eq!(post_failures(hub.addr, agent_id, &second).await, 0);
    assert_eq!(error_count(hub.addr, agent_id).await, 0);
    hub.stop().await;
}

#[tokio::test]
async fn event_write_finishing_after_clear_is_discarded() {
    use crossmessage_hub::store::Store;
    let dir = tempfile::tempdir().unwrap();
    let agent_id = Uuid::now_v7();
    let store = std::sync::Arc::new(Store::open(dir.path().to_path_buf()).await.unwrap());
    let events = EventStore::with_store(std::sync::Arc::clone(&store));

    let cleared = events.push(agent_id, "tool.failed", "test", serde_json::json!({}));
    events.clear(agent_id).await.unwrap();
    store.append_event(&cleared).await;
    assert!(store.events_since(agent_id, 0, 100).await.unwrap().is_empty());

    let fresh = events.push(agent_id, "tool.failed", "test", serde_json::json!({}));
    store.append_event(&fresh).await;
    assert_eq!(store.events_since(agent_id, 0, 100).await.unwrap().len(), 1);
}

#[tokio::test]
async fn warmup_loads_the_newest_events() {
    use crossmessage_hub::events::AgentEvent;
    use crossmessage_hub::store::Store;
    let dir = tempfile::tempdir().unwrap();
    let agent_id = Uuid::now_v7();
    let store = std::sync::Arc::new(Store::open(dir.path().to_path_buf()).await.unwrap());
    let total = MAX_EVENTS as u64 + 1;
    for seq in 1..=total {
        let model = if seq == total { "new-model" } else { "old-model" };
        store
            .append_event(&AgentEvent {
                event_id: Uuid::now_v7(),
                seq,
                ts: seq as i64,
                received_at: seq as i64,
                agent_id,
                kind: "usage.reported".to_string(),
                source: "test".to_string(),
                data: serde_json::json!({"model": model}),
            })
            .await;
    }

    let events = EventStore::with_store_and_warmup(store, &[agent_id]).await;
    let ring = events.since(agent_id, 0);
    assert_eq!(ring.len(), MAX_EVENTS);
    assert_eq!(ring[0].seq, 2);
    assert_eq!(ring.last().unwrap().data["model"], "new-model");
    // New events must not overwrite persisted ones.
    assert_eq!(events.push(agent_id, "x", "test", serde_json::json!({})).seq, total + 1);
}
