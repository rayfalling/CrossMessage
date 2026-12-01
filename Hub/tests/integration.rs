mod common;

use std::time::Duration;

use common::{TestHub, connect, raw_hello_exchange, wait_offline};
use crossmessage_hub::Hub;
use crossmessage_hub::config::Config;
use crossmessage_hub::error::ErrorCode;
use crossmessage_hub::files::sanitize_filename;
use crossmessage_hub::protocol::{
    AgentInfo, Body, ClientFrame, Codec, FileBody, IncomingMessage, MsgKind, RoomAck,
    RoomResponseAction, ServerFrame, TextBody, To,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

fn audit_log_contains(hub: &TestHub, needle: &str) -> bool {
    let logs = hub.dir.path().join("logs");
    let Ok(entries) = std::fs::read_dir(logs) else {
        return false;
    };
    for entry in entries.flatten() {
        if !entry.file_name().to_string_lossy().starts_with("audit-") {
            continue;
        }
        if let Ok(contents) = std::fs::read_to_string(entry.path())
            && contents.contains(needle)
        {
            return true;
        }
    }
    false
}

async fn wait_for_audit(hub: &TestHub, needle: &str) -> bool {
    for _ in 0..20 {
        if audit_log_contains(hub, needle) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    false
}

fn message(to: To, kind: MsgKind, body: Body) -> IncomingMessage {
    IncomingMessage {
        to,
        kind,
        thread_id: None,
        reply_to: None,
        expires_at: None,
        ack_required: true,
        body,
    }
}

#[tokio::test]
async fn direct_send_delivery_and_ack() -> anyhow::Result<()> {
    let hub = TestHub::start().await;

    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (mut bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;

    alice.send_text_to(bob.id, "hi bob").await?;
    let envelope = bob.next_message().await?;

    assert_eq!(
        envelope.body,
        Body::Text(TextBody {
            text: "hi bob".to_string()
        })
    );
    assert_eq!(envelope.kind, MsgKind::Text);
    assert_eq!(envelope.from, "m1/cc/alice");
    assert_eq!(envelope.from_id, alice.id);
    assert!(envelope.ack_required);

    match bob.ack_direct(envelope.id).await? {
        ServerFrame::Ack { ids, rooms } => {
            assert_eq!(ids, vec![envelope.id]);
            assert!(rooms.is_empty());
        }
        other => panic!("unexpected frame: {other:?}"),
    }
    assert!(
        wait_for_audit(&hub, "\"direct_ack\"").await,
        "direct_ack audit event missing"
    );

    // A direct message is never echoed to its sender.
    alice.expect_no_message(Duration::from_millis(300)).await?;

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn offline_recipient_replays_until_acked() -> anyhow::Result<()> {
    let hub = TestHub::start().await;

    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;
    let bob_id = bob.id;
    bob.close().await?;
    wait_offline(&hub, bob_id).await;

    alice.send_text_to(bob_id, "while you were out").await?;

    let (mut bob2, welcome) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;
    assert_eq!(bob2.id, bob_id, "reconnect must reuse the stable agent id");
    match welcome {
        ServerFrame::Welcome { pending, codec, .. } => {
            assert_eq!(pending, 1);
            assert_eq!(codec, Codec::Json);
        }
        other => panic!("unexpected frame: {other:?}"),
    }

    let replayed = bob2.next_message().await?;
    assert_eq!(
        replayed.body,
        Body::Text(TextBody {
            text: "while you were out".to_string()
        })
    );
    bob2.ack_direct(replayed.id).await?;
    bob2.close().await?;
    wait_offline(&hub, bob_id).await;

    let (mut bob3, welcome) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;
    assert_eq!(bob3.id, bob_id);
    match welcome {
        ServerFrame::Welcome { pending, .. } => assert_eq!(pending, 0),
        other => panic!("unexpected frame: {other:?}"),
    }
    bob3.expect_no_message(Duration::from_millis(300)).await?;

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn room_fanout_and_cursor_replay() -> anyhow::Result<()> {
    let hub = TestHub::start().await;

    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (mut bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;

    match alice.join("build").await? {
        ServerFrame::Room {
            action, members, ..
        } => {
            assert_eq!(action, RoomResponseAction::Joined);
            assert_eq!(members, vec!["m1/cc/alice".to_string()]);
        }
        other => panic!("unexpected frame: {other:?}"),
    }
    match bob.join("build").await? {
        ServerFrame::Room {
            action, members, ..
        } => {
            assert_eq!(action, RoomResponseAction::Joined);
            assert!(members.contains(&"m1/cc/alice".to_string()));
            assert!(members.contains(&"m1/cc/bob".to_string()));
        }
        other => panic!("unexpected frame: {other:?}"),
    }
    let bob_id = bob.id;

    // Room messages always require acknowledgement, even when the sender asks
    // for the opposite.
    let room_send = message(
        To::Room {
            name: "build".to_string(),
        },
        MsgKind::Text,
        Body::Text(TextBody {
            text: "build started".to_string(),
        }),
    );
    let mut room_send = room_send;
    room_send.ack_required = false;
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: room_send,
        })
        .await?;

    let room_message = bob.next_message().await?;
    assert_eq!(
        room_message.body,
        Body::Text(TextBody {
            text: "build started".to_string()
        })
    );
    assert_eq!(room_message.seq, 1);
    assert!(
        room_message.ack_required,
        "room messages are always ack-required"
    );
    assert_eq!(
        room_message.to,
        To::Room {
            name: "build".to_string()
        }
    );
    // The sender does not receive its own room message.
    alice.expect_no_message(Duration::from_millis(300)).await?;

    // Disconnect without acking; the message is replayed after the cursor.
    bob.close().await?;
    wait_offline(&hub, bob_id).await;

    let (mut bob2, welcome) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;
    assert_eq!(bob2.id, bob_id);
    match welcome {
        ServerFrame::Welcome { pending, .. } => assert_eq!(pending, 1),
        other => panic!("unexpected frame: {other:?}"),
    }
    let replayed = bob2.next_message().await?;
    assert_eq!(replayed.id, room_message.id);
    assert_eq!(replayed.seq, 1);

    match bob2.ack_room("build", replayed.seq).await? {
        ServerFrame::Ack { rooms, .. } => {
            assert_eq!(rooms.len(), 1);
            assert_eq!(rooms[0].seq, 1);
        }
        other => panic!("unexpected frame: {other:?}"),
    }
    assert!(
        wait_for_audit(&hub, "\"room_ack\"").await,
        "room_ack audit event missing"
    );

    bob2.close().await?;
    wait_offline(&hub, bob_id).await;

    let (mut bob3, welcome) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;
    match welcome {
        ServerFrame::Welcome { pending, .. } => assert_eq!(pending, 0),
        other => panic!("unexpected frame: {other:?}"),
    }
    bob3.expect_no_message(Duration::from_millis(300)).await?;

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn room_sender_does_not_skip_unacked_messages() -> anyhow::Result<()> {
    let hub = TestHub::start().await;

    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (mut bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;
    alice.join("build").await?;
    bob.join("build").await?;

    bob.send_to_room("build", "one").await?;
    let first = alice.next_message().await?;
    assert_eq!(first.seq, 1);

    bob.send_to_room("build", "two").await?;
    let second = alice.next_message().await?;
    assert_eq!(second.seq, 2);

    let alice_id = alice.id;
    alice.send_to_room("build", "three").await?;

    // Alice neither received nor acked 1 and 2. Sending her own seq 3 must not
    // advance her cursor past them.
    alice.close().await?;
    wait_offline(&hub, alice_id).await;

    let (mut alice2, welcome) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    assert_eq!(alice2.id, alice_id);
    match welcome {
        ServerFrame::Welcome { pending, .. } => assert_eq!(pending, 2),
        other => panic!("unexpected frame: {other:?}"),
    }

    let replayed_one = alice2.next_message().await?;
    assert_eq!(replayed_one.seq, 1);
    assert_eq!(
        replayed_one.body,
        Body::Text(TextBody {
            text: "one".to_string()
        })
    );
    let replayed_two = alice2.next_message().await?;
    assert_eq!(replayed_two.seq, 2);
    assert_eq!(
        replayed_two.body,
        Body::Text(TextBody {
            text: "two".to_string()
        })
    );
    // Her own seq 3 is filtered from replay and was never echoed.
    alice2.expect_no_message(Duration::from_millis(300)).await?;

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn broadcast_is_online_only_and_never_replayed() -> anyhow::Result<()> {
    let hub = TestHub::start().await;

    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (mut bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;
    let (carol, _) = connect(&hub, "m2", "cc", "carol", &["json"]).await?;
    let carol_id = carol.id;
    carol.close().await?;
    wait_offline(&hub, carol_id).await;

    let msg = IncomingMessage::text(To::Broadcast, "all hands");
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg,
        })
        .await?;

    let seen = bob.next_message().await?;
    assert_eq!(
        seen.body,
        Body::Text(TextBody {
            text: "all hands".to_string()
        })
    );
    assert_eq!(seen.seq, 0, "broadcast envelopes carry seq 0");
    assert_eq!(seen.to, To::Broadcast);
    assert!(!seen.ack_required, "broadcast is never acknowledged");

    alice.expect_no_message(Duration::from_millis(300)).await?;

    let (mut carol2, welcome) = connect(&hub, "m2", "cc", "carol", &["json"]).await?;
    assert_eq!(carol2.id, carol_id);
    match welcome {
        ServerFrame::Welcome { pending, .. } => assert_eq!(pending, 0),
        other => panic!("unexpected frame: {other:?}"),
    }
    carol2.expect_no_message(Duration::from_millis(300)).await?;

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn file_upload_download_and_first_metadata_wins() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let http = reqwest::Client::new();
    let payload = b"crossmessage file payload\n".to_vec();
    let expected = hex::encode(Sha256::digest(&payload));

    let response = http
        .post(hub.url("/files"))
        .query(&[("name", "first.txt")])
        .bearer_auth(&hub.token)
        .body(payload.clone())
        .send()
        .await?;
    assert_eq!(response.status(), 201);
    let meta: serde_json::Value = response.json().await?;
    assert_eq!(meta["file_id"], expected);
    assert_eq!(meta["sha256"], expected);
    assert_eq!(meta["name"], "first.txt");
    assert_eq!(meta["size"], payload.len() as u64);

    // The same bytes under another name keep the first upload's metadata.
    let second = http
        .post(hub.url("/files"))
        .query(&[("name", "second.txt")])
        .bearer_auth(&hub.token)
        .body(payload.clone())
        .send()
        .await?;
    assert_eq!(second.status(), 201);
    let second_meta: serde_json::Value = second.json().await?;
    assert_eq!(second_meta["file_id"], expected);
    assert_eq!(
        second_meta["name"], "first.txt",
        "metadata is insert-if-absent"
    );

    let download = http
        .get(hub.url(&format!("/files/{expected}")))
        .bearer_auth(&hub.token)
        .send()
        .await?;
    assert_eq!(download.status(), 200);
    let disposition = download
        .headers()
        .get(reqwest::header::CONTENT_DISPOSITION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(disposition.contains("first.txt"));
    let content_length = download
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    assert_eq!(content_length, Some(payload.len() as u64));
    let bytes = download.bytes().await?;
    assert_eq!(bytes.as_ref(), payload.as_slice());
    assert_eq!(hex::encode(Sha256::digest(&bytes)), expected);

    let unauthorized = http
        .get(hub.url(&format!("/files/{expected}")))
        .send()
        .await?;
    assert_eq!(unauthorized.status(), 401);

    let missing = http
        .get(hub.url(&format!("/files/{}", "0".repeat(64))))
        .bearer_auth(&hub.token)
        .send()
        .await?;
    assert_eq!(missing.status(), 404);
    let body: serde_json::Value = missing.json().await?;
    assert_eq!(body["error"]["code"], "not_found");

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn file_size_limit_returns_413() -> anyhow::Result<()> {
    let hub = TestHub::start_with(|cfg| cfg.max_file_bytes = 10).await;
    let response = reqwest::Client::new()
        .post(hub.url("/files"))
        .query(&[("name", "too-big.bin")])
        .bearer_auth(&hub.token)
        .body(vec![0u8; 32])
        .send()
        .await?;
    assert_eq!(response.status(), 413);
    let body: serde_json::Value = response.json().await?;
    assert_eq!(body["error"]["code"], "too_large");
    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn msgpack_roundtrip_and_cross_codec_delivery() -> anyhow::Result<()> {
    let hub = TestHub::start().await;

    let (mut alice, welcome) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    match welcome {
        ServerFrame::Welcome { codec, .. } => assert_eq!(codec, Codec::Json),
        other => panic!("unexpected frame: {other:?}"),
    }

    let (mut bob, welcome) = connect(&hub, "m1", "cc", "bob", &["msgpack"]).await?;
    match welcome {
        ServerFrame::Welcome { codec, .. } => assert_eq!(codec, Codec::MsgPack),
        other => panic!("unexpected frame: {other:?}"),
    }

    alice.send_text_to(bob.id, "hello over msgpack").await?;
    let envelope = bob.next_message().await?;
    assert_eq!(
        envelope.body,
        Body::Text(TextBody {
            text: "hello over msgpack".to_string()
        })
    );

    bob.ping(4242).await?;
    assert_eq!(bob.next_pong().await?, 4242);

    match bob.ack_direct(envelope.id).await? {
        ServerFrame::Ack { ids, .. } => assert_eq!(ids, vec![envelope.id]),
        other => panic!("unexpected frame: {other:?}"),
    }

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn bad_token_is_rejected() -> anyhow::Result<()> {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::connect_async;
    use tokio_tungstenite::tungstenite::Message as WsMessage;

    let hub = TestHub::start().await;
    let url = format!("ws://{}/ws", hub.addr);
    let (mut ws, _) = connect_async(&url).await?;

    let hello = crossmessage_hub::protocol::Hello {
        protocol: 1,
        token: "definitely-not-the-token".to_string(),
        credential: String::new(),
        requested_role: None,
        replace_session: false,
        previous_session: None,
        previous_session_secret: None,
        codecs: vec!["json".to_string()],
        agent: AgentInfo {
            machine: "m1".to_string(),
            harness: "cc".to_string(),
            name: "eve".to_string(),
            id: None,
            rooms: Vec::new(),
            session: None,
            session_secret: None,
            cwd: None,
            ip: None,
            port: None,
            caps: Vec::new(),
        },
    };
    ws.send(WsMessage::Text(
        serde_json::to_string(&ClientFrame::Hello(hello))?.into(),
    ))
    .await?;

    let first = tokio::time::timeout(Duration::from_secs(5), ws.next()).await?;
    let text = match first {
        Some(Ok(WsMessage::Text(text))) => text,
        other => panic!("expected an error text frame, got {other:?}"),
    };
    let frame: ServerFrame = serde_json::from_str(text.as_str())?;
    match frame {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::Unauthorized),
        other => panic!("unexpected frame: {other:?}"),
    }

    // The hub remains healthy.
    let health = reqwest::get(hub.url("/health")).await?;
    assert_eq!(health.status(), 200);

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn malformed_frames_do_not_kill_the_hub() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;

    alice.send_raw_text("this is not json").await?;
    assert_eq!(alice.next_error().await?, ErrorCode::InvalidFrame);

    alice
        .send_raw_text(r#"{"t":"send","msg":{"to":{"kind":"broadcast"},"kind":"text"}}"#)
        .await?;
    assert_eq!(alice.next_error().await?, ErrorCode::InvalidFrame);

    alice
        .send_raw_text(r#"{"t":"totally_unknown","x":1}"#)
        .await?;
    assert_eq!(alice.next_error().await?, ErrorCode::InvalidFrame);

    // Still usable after malformed input.
    alice.ping(7).await?;
    assert_eq!(alice.next_pong().await?, 7);

    let health = reqwest::get(hub.url("/health")).await?;
    assert_eq!(health.status(), 200);

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn oversized_frame_errors_before_close() -> anyhow::Result<()> {
    let hub = TestHub::start_with(|cfg| cfg.max_message_bytes = 1024).await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;

    // Exactly one byte over the limit: accepted by the WebSocket transport
    // (which is capped at max+1) and rejected by the protocol check.
    alice.send_raw_text(&"a".repeat(1025)).await?;
    assert_eq!(alice.next_error().await?, ErrorCode::TooLarge);
    alice.expect_closed(Duration::from_secs(3)).await?;

    let health = reqwest::get(hub.url("/health")).await?;
    assert_eq!(health.status(), 200);

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn auth_precedence_and_codec_array_rules() -> anyhow::Result<()> {
    fn hello() -> serde_json::Value {
        serde_json::json!({
            "t": "hello",
            "protocol": 1,
            "agent": {"machine": "m1", "harness": "cc", "name": "probe"},
            "codecs": ["json"]
        })
    }

    fn expect_error(frame: ServerFrame, expected: ErrorCode) {
        match frame {
            ServerFrame::Error { code, .. } => assert_eq!(code, expected),
            other => panic!("expected error {expected:?}, got {other:?}"),
        }
    }

    let hub = TestHub::start().await;

    // Missing token is unauthorized even when the protocol version is wrong.
    let mut frame = hello();
    frame["protocol"] = serde_json::json!(2);
    expect_error(
        raw_hello_exchange(&hub, frame).await?,
        ErrorCode::Unauthorized,
    );

    // Explicit null token behaves the same.
    let mut frame = hello();
    frame["protocol"] = serde_json::json!(2);
    frame["token"] = serde_json::Value::Null;
    expect_error(
        raw_hello_exchange(&hub, frame).await?,
        ErrorCode::Unauthorized,
    );

    // Empty token is unauthorized.
    let mut frame = hello();
    frame["token"] = serde_json::json!("");
    expect_error(
        raw_hello_exchange(&hub, frame).await?,
        ErrorCode::Unauthorized,
    );

    // A valid token with an unsupported protocol reaches protocol_mismatch.
    let mut frame = hello();
    frame["protocol"] = serde_json::json!(3);
    frame["token"] = serde_json::json!(hub.token);
    expect_error(
        raw_hello_exchange(&hub, frame).await?,
        ErrorCode::ProtocolMismatch,
    );

    // codecs must be an array or absent; null is invalid_frame.
    let mut frame = hello();
    frame["token"] = serde_json::json!(hub.token);
    frame["codecs"] = serde_json::Value::Null;
    expect_error(
        raw_hello_exchange(&hub, frame).await?,
        ErrorCode::InvalidFrame,
    );

    // Omitting codecs defaults to JSON.
    let mut frame = hello();
    frame["token"] = serde_json::json!(hub.token);
    frame.as_object_mut().expect("object").remove("codecs");
    match raw_hello_exchange(&hub, frame).await? {
        ServerFrame::Welcome { codec, .. } => assert_eq!(codec, Codec::Json),
        other => panic!("unexpected frame: {other:?}"),
    }

    // Unicode format characters (Cf) are rejected in agent components.
    let mut frame = hello();
    frame["token"] = serde_json::json!(hub.token);
    frame["agent"]["name"] = serde_json::json!("bo\u{200B}b");
    expect_error(
        raw_hello_exchange(&hub, frame).await?,
        ErrorCode::InvalidFrame,
    );

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn health_is_open_and_agents_require_auth() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;

    let health = reqwest::get(hub.url("/health")).await?;
    assert_eq!(health.status(), 200);
    let body: serde_json::Value = health.json().await?;
    assert_eq!(body["status"], "ok");
    assert_eq!(body["agents"], 1);
    assert_eq!(body["connections"], 1);

    // Credentials are compared verbatim: extra whitespace is not stripped.
    let strict = reqwest::Client::new()
        .get(hub.url("/api/agents"))
        .header(
            reqwest::header::AUTHORIZATION,
            format!("Bearer  {}", hub.token),
        )
        .send()
        .await?;
    assert_eq!(strict.status(), 401);

    let unauthorized = reqwest::get(hub.url("/api/agents")).await?;
    assert_eq!(unauthorized.status(), 401);
    let body: serde_json::Value = unauthorized.json().await?;
    assert_eq!(body["error"]["code"], "unauthorized");

    let authorized = reqwest::Client::new()
        .get(hub.url("/api/agents"))
        .bearer_auth(&hub.token)
        .send()
        .await?;
    assert_eq!(authorized.status(), 200);
    let body: serde_json::Value = authorized.json().await?;
    let agents = body["agents"].as_array().expect("agents array");
    let entry = agents
        .iter()
        .find(|agent| agent["id"] == bob.id.to_string())
        .expect("bob listed");
    assert_eq!(entry["address"], "m1/cc/bob");
    assert_eq!(entry["name"], "bob");
    assert_eq!(entry["machine"], "m1");
    assert_eq!(entry["harness"], "cc");
    assert_eq!(entry["ip"], "10.0.0.1");
    assert_eq!(entry["port"], 9000);

    let missing = reqwest::get(hub.url("/definitely-not-a-route")).await?;
    assert_eq!(missing.status(), 404);
    let body: serde_json::Value = missing.json().await?;
    assert_eq!(body["error"]["code"], "not_found");

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn reconnect_takes_over_and_preserves_inbox() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (mut bob, _) = connect(&hub, "m2", "cc", "bob", &["json"]).await?;

    // Name routing reaches the single online match.
    let by_name = IncomingMessage::text(
        To::Agent {
            id: None,
            name: Some("m2/cc/bob".to_string()),
        },
        "hello bob",
    );
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: by_name,
        })
        .await?;
    let delivered = bob.next_message().await?;
    assert_eq!(
        delivered.body,
        Body::Text(TextBody {
            text: "hello bob".to_string()
        })
    );

    let bob_id = bob.id;
    // A new hello for the same address takes over the live connection.
    let (mut bob2, welcome) = connect(&hub, "m2", "cc", "bob", &["json"]).await?;
    assert_eq!(bob2.id, bob_id, "takeover reuses the canonical id");
    match welcome {
        ServerFrame::Welcome { pending, .. } => assert_eq!(pending, 1),
        other => panic!("unexpected frame: {other:?}"),
    }
    bob.expect_closed(Duration::from_secs(3)).await?;
    let replayed = bob2.next_message().await?;
    assert_eq!(replayed.id, delivered.id);

    // Name routing is no longer ambiguous after the takeover.
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: IncomingMessage::text(
                To::Agent {
                    id: None,
                    name: Some("m2/cc/bob".to_string()),
                },
                "second",
            ),
        })
        .await?;
    let second = bob2.next_message().await?;
    assert_eq!(
        second.body,
        Body::Text(TextBody {
            text: "second".to_string()
        })
    );

    let unknown = IncomingMessage::text(
        To::Agent {
            id: Some(Uuid::now_v7()),
            name: None,
        },
        "nobody",
    );
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: unknown,
        })
        .await?;
    assert_eq!(alice.next_error().await?, ErrorCode::UnknownAgent);

    alice.send_to_room("not-joined", "hello").await?;
    assert_eq!(alice.next_error().await?, ErrorCode::NotJoined);

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn kind_and_body_must_agree() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;

    let malicious_name = "../../x\n\"y";
    let file_body = Body::File(FileBody {
        file_id: "a".repeat(64),
        name: malicious_name.to_string(),
        size: 12,
        sha256: "a".repeat(64),
    });

    let bad = message(
        To::Broadcast,
        MsgKind::File,
        Body::Text(TextBody {
            text: "not a file".to_string(),
        }),
    );
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: bad,
        })
        .await?;
    assert_eq!(alice.next_error().await?, ErrorCode::InvalidFrame);

    let bad = message(To::Broadcast, MsgKind::Text, file_body.clone());
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: bad,
        })
        .await?;
    assert_eq!(alice.next_error().await?, ErrorCode::InvalidFrame);

    // file_id and sha256 both identify the content and must match.
    let mismatched = Body::File(FileBody {
        file_id: "a".repeat(64),
        name: "patch.diff".to_string(),
        size: 12,
        sha256: "b".repeat(64),
    });
    let bad = message(To::Broadcast, MsgKind::File, mismatched);
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: bad,
        })
        .await?;
    assert_eq!(alice.next_error().await?, ErrorCode::InvalidFrame);

    // Matching kind and body is accepted; a direct-to-self message proves it.
    let good = message(
        To::Agent {
            id: Some(alice.id),
            name: None,
        },
        MsgKind::File,
        file_body,
    );
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: good,
        })
        .await?;
    let received = alice.next_message().await?;
    assert_eq!(received.kind, MsgKind::File);
    match received.body {
        Body::File(file) => {
            assert_eq!(file.name, sanitize_filename(malicious_name));
            assert!(!file.name.contains('/'));
            assert!(!file.name.contains('\\'));
            assert!(!file.name.contains('"'));
            assert!(!file.name.chars().any(|c| c.is_control()));
        }
        other => panic!("unexpected body: {other:?}"),
    }

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn agent_name_targets_require_full_address() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (mut bob, _) = connect(&hub, "m2", "cc", "bob", &["json"]).await?;

    let short = IncomingMessage::text(
        To::Agent {
            id: None,
            name: Some("bob".to_string()),
        },
        "short name",
    );
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: short,
        })
        .await?;
    assert_eq!(alice.next_error().await?, ErrorCode::InvalidFrame);

    let two_segments = IncomingMessage::text(
        To::Agent {
            id: None,
            name: Some("m2/cc".to_string()),
        },
        "two segments",
    );
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: two_segments,
        })
        .await?;
    assert_eq!(alice.next_error().await?, ErrorCode::InvalidFrame);

    // Address matching is exact and case-sensitive.
    let wrong_case = IncomingMessage::text(
        To::Agent {
            id: None,
            name: Some("M2/CC/BOB".to_string()),
        },
        "wrong case",
    );
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: wrong_case,
        })
        .await?;
    assert_eq!(alice.next_error().await?, ErrorCode::UnknownAgent);

    let unknown = IncomingMessage::text(
        To::Agent {
            id: None,
            name: Some("m9/cc/nobody".to_string()),
        },
        "unknown",
    );
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: unknown,
        })
        .await?;
    assert_eq!(alice.next_error().await?, ErrorCode::UnknownAgent);

    let exact = IncomingMessage::text(
        To::Agent {
            id: None,
            name: Some("m2/cc/bob".to_string()),
        },
        "full address",
    );
    alice
        .send(&ClientFrame::Send {
            request_id: None,
            msg: exact,
        })
        .await?;
    let delivered = bob.next_message().await?;
    assert_eq!(
        delivered.body,
        Body::Text(TextBody {
            text: "full address".to_string()
        })
    );

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn ack_defaults_and_non_member_rooms() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;

    alice.send_raw_text(r#"{"t":"ack"}"#).await?;
    match alice.next_ack().await? {
        ServerFrame::Ack { ids, rooms } => {
            assert!(ids.is_empty());
            assert!(rooms.is_empty());
        }
        other => panic!("unexpected frame: {other:?}"),
    }

    alice
        .send_ack(
            Vec::new(),
            vec![RoomAck {
                name: "ghost".to_string(),
                seq: 1,
            }],
        )
        .await?;
    assert_eq!(alice.next_error().await?, ErrorCode::NotJoined);
    match alice.next_ack().await? {
        ServerFrame::Ack { rooms, .. } => assert!(rooms.is_empty()),
        other => panic!("unexpected frame: {other:?}"),
    }

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn presence_tracks_status_and_disconnect() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (mut bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;

    // Alice receives: her own connect snapshot, then bob's connect snapshot,
    // then the status change.
    let _own = alice.next_presence().await?;
    let with_bob = alice.next_presence().await?;
    let bob_summary = with_bob
        .iter()
        .find(|agent| agent.id == bob.id)
        .expect("bob in presence");
    assert_eq!(bob_summary.address, "m1/cc/bob");
    assert_eq!(bob_summary.name, "bob");
    assert_eq!(bob_summary.ip.as_deref(), Some("10.0.0.1"));
    assert_eq!(bob_summary.port, Some(9000));

    bob.status(crossmessage_hub::protocol::AgentStatus::Busy)
        .await?;
    let presence = alice.next_presence().await?;
    let bob_summary = presence
        .iter()
        .find(|agent| agent.id == bob.id)
        .expect("bob in presence");
    assert_eq!(
        bob_summary.status,
        crossmessage_hub::protocol::AgentStatus::Busy
    );

    let bob_id = bob.id;
    bob.close().await?;
    wait_offline(&hub, bob_id).await;

    // The disconnect snapshot no longer lists bob.
    let presence = alice.next_presence().await?;
    assert!(!presence.iter().any(|agent| agent.id == bob_id));

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn connection_limit_returns_503() -> anyhow::Result<()> {
    use tokio_tungstenite::connect_async;
    use tokio_tungstenite::tungstenite::Error as WsError;

    let hub = TestHub::start_with(|cfg| cfg.max_connections = 1).await;
    let (first, _) = connect(&hub, "m1", "cc", "first", &["json"]).await?;

    let url = format!("ws://{}/ws", hub.addr);
    let err = connect_async(&url)
        .await
        .expect_err("second upgrade rejected");
    match err {
        WsError::Http(response) => assert_eq!(response.status(), 503),
        other => panic!("unexpected error: {other:?}"),
    }

    first.close().await?;
    // The permit is released when the connection task finishes.
    let mut connected = None;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Ok(client) = connect(&hub, "m1", "cc", "second", &["json"]).await {
            connected = Some(client);
            break;
        }
    }
    assert!(connected.is_some(), "connection slot was not released");

    hub.stop().await;
    Ok(())
}

#[tokio::test]
async fn hub_open_rejects_invalid_config() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let cfg = Config::for_embedding(dir.path().to_path_buf(), "");
    let err = match Hub::open(cfg).await {
        Ok(_) => panic!("empty token must be rejected"),
        Err(err) => err,
    };
    assert!(format!("{err:#}").contains("token"), "{err:#}");

    let mut cfg = Config::for_embedding(dir.path().to_path_buf(), "valid-token-1234");
    cfg.hello_timeout = Duration::ZERO;
    assert!(Hub::open(cfg).await.is_err());
    Ok(())
}
