mod common;

use std::time::Duration;

use common::{Client, TestHub, connect};
use crossmessage_hub::error::ErrorCode;
use crossmessage_hub::protocol::{ClientFrame, IncomingMessage, SendStatus, ServerFrame, To};
use uuid::Uuid;

async fn next_reply(client: &mut Client) -> anyhow::Result<ServerFrame> {
    loop {
        match client.next_frame().await? {
            ServerFrame::Presence { .. } | ServerFrame::Pong { .. } => continue,
            frame => return Ok(frame),
        }
    }
}

async fn send_with_id(
    client: &mut Client,
    request_id: &str,
    msg: IncomingMessage,
) -> anyhow::Result<ServerFrame> {
    client
        .send(&ClientFrame::Send {
            request_id: Some(request_id.to_string()),
            msg,
        })
        .await?;
    next_reply(client).await
}

#[tokio::test]
async fn direct_send_reports_accepted_and_envelope_id() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (mut bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;

    let frame = send_with_id(
        &mut alice,
        "s-1",
        IncomingMessage::text(
            To::Agent {
                id: Some(bob.id),
                name: None,
            },
            "hello",
        ),
    )
    .await?;
    match frame {
        ServerFrame::SendResult {
            request_id,
            status,
            envelope_id,
            seq,
            ..
        } => {
            assert_eq!(request_id.as_deref(), Some("s-1"));
            assert_eq!(status, SendStatus::Accepted);
            assert!(envelope_id.is_some());
            assert!(seq.is_some());
        }
        other => panic!("expected send result, got {other:?}"),
    }
    let delivered = bob.next_message().await?;
    assert_eq!(
        delivered.body,
        crossmessage_hub::protocol::Body::Text(crossmessage_hub::protocol::TextBody {
            text: "hello".to_string()
        })
    );
    Ok(())
}

#[tokio::test]
async fn offline_direct_send_is_accepted_and_replayed() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;
    let bob_id = bob.id;
    drop(bob);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let frame = send_with_id(
        &mut alice,
        "s-offline",
        IncomingMessage::text(
            To::Agent {
                id: Some(bob_id),
                name: None,
            },
            "while away",
        ),
    )
    .await?;
    match frame {
        ServerFrame::SendResult { status, .. } => assert_eq!(status, SendStatus::Accepted),
        other => panic!("expected send result, got {other:?}"),
    }

    let (mut bob, welcome) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;
    match welcome {
        ServerFrame::Welcome { pending, .. } => assert_eq!(pending, 1),
        other => panic!("expected welcome, got {other:?}"),
    }
    let replayed = bob.next_message().await?;
    assert_eq!(
        replayed.body,
        crossmessage_hub::protocol::Body::Text(crossmessage_hub::protocol::TextBody {
            text: "while away".to_string()
        })
    );
    Ok(())
}

#[tokio::test]
async fn room_send_reports_seq() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (mut bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;
    alice.join("build").await?;
    bob.join("build").await?;

    let frame = send_with_id(
        &mut alice,
        "r-1",
        IncomingMessage::text(
            To::Room {
                name: "build".to_string(),
            },
            "room hello",
        ),
    )
    .await?;
    match frame {
        ServerFrame::SendResult {
            status, seq, to, ..
        } => {
            assert_eq!(status, SendStatus::Accepted);
            assert!(seq.unwrap_or(0) > 0);
            assert!(matches!(to, Some(To::Room { .. })));
        }
        other => panic!("expected send result, got {other:?}"),
    }
    let delivered = bob.next_message().await?;
    assert_eq!(delivered.seq, 1);
    Ok(())
}

#[tokio::test]
async fn unknown_target_is_a_rejected_send_result() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;

    let frame = send_with_id(
        &mut alice,
        "bad-1",
        IncomingMessage::text(
            To::Agent {
                id: Some(Uuid::now_v7()),
                name: None,
            },
            "nobody",
        ),
    )
    .await?;
    match frame {
        ServerFrame::SendResult { status, code, .. } => {
            assert_eq!(status, SendStatus::Rejected);
            assert_eq!(code, Some(ErrorCode::UnknownAgent));
        }
        other => panic!("expected send result, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn duplicate_request_id_returns_the_cached_result() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;

    let msg = IncomingMessage::text(
        To::Agent {
            id: Some(bob.id),
            name: None,
        },
        "once",
    );
    let first = send_with_id(&mut alice, "dup-1", msg.clone()).await?;
    let second = send_with_id(&mut alice, "dup-1", msg).await?;
    let first_id = match first {
        ServerFrame::SendResult { envelope_id, .. } => envelope_id,
        other => panic!("expected send result, got {other:?}"),
    };
    match second {
        ServerFrame::SendResult {
            status,
            envelope_id,
            ..
        } => {
            assert_eq!(status, SendStatus::Accepted);
            assert_eq!(envelope_id, first_id);
        }
        other => panic!("expected send result, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn reusing_request_id_with_another_payload_is_rejected() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;

    let to = To::Agent {
        id: Some(bob.id),
        name: None,
    };
    send_with_id(
        &mut alice,
        "reuse-1",
        IncomingMessage::text(to.clone(), "one"),
    )
    .await?;
    let frame = send_with_id(&mut alice, "reuse-1", IncomingMessage::text(to, "two")).await?;
    match frame {
        ServerFrame::SendResult { status, code, .. } => {
            assert_eq!(status, SendStatus::Rejected);
            assert_eq!(code, Some(ErrorCode::RequestIdReused));
        }
        other => panic!("expected send result, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn expired_dedupe_window_allows_a_new_envelope() -> anyhow::Result<()> {
    let hub = TestHub::start_with(|cfg| {
        cfg.send_result_ttl = Duration::from_millis(50);
    })
    .await;
    let (mut alice, _) = connect(&hub, "m1", "cc", "alice", &["json"]).await?;
    let (bob, _) = connect(&hub, "m1", "cc", "bob", &["json"]).await?;

    let msg = IncomingMessage::text(
        To::Agent {
            id: Some(bob.id),
            name: None,
        },
        "again",
    );
    let first = send_with_id(&mut alice, "ttl-1", msg.clone()).await?;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let second = send_with_id(&mut alice, "ttl-1", msg).await?;
    let first_id = match first {
        ServerFrame::SendResult { envelope_id, .. } => envelope_id,
        other => panic!("expected send result, got {other:?}"),
    };
    match second {
        ServerFrame::SendResult { envelope_id, .. } => assert_ne!(envelope_id, first_id),
        other => panic!("expected send result, got {other:?}"),
    }
    Ok(())
}
