mod common;

use std::path::Path;
use std::time::Duration;

use common::{RestartableHub, connect_to, wait_offline_at};
use crossmessage_hub::protocol::{Body, ServerFrame, TextBody};
use uuid::Uuid;

/// Read the msg id the hub recorded for the offline direct send.
fn persisted_message_id(data_dir: &Path) -> anyhow::Result<Uuid> {
    for entry in std::fs::read_dir(data_dir.join("logs"))? {
        let entry = entry?;
        if !entry.file_name().to_string_lossy().starts_with("audit-") {
            continue;
        }
        let contents = std::fs::read_to_string(entry.path())?;
        for line in contents.lines() {
            let value: serde_json::Value = serde_json::from_str(line)?;
            if value["event"] == "send_direct_offline"
                && let Some(id) = value["msg_id"].as_str()
            {
                return Ok(Uuid::parse_str(id)?);
            }
        }
    }
    anyhow::bail!("send_direct_offline audit record not found")
}

/// A core promise: a persisted direct message survives a full hub restart,
/// replays to the same agent id, and stops replaying after it is acked.
#[tokio::test]
async fn direct_message_survives_hub_restart() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let data_dir = dir.path().to_path_buf();

    // --- first hub: register B, let it go offline, send from A ---------------
    let hub1 = RestartableHub::start(&data_dir).await?;
    let (mut alice, _) = connect_to(hub1.addr, &hub1.token, "m1", "cc", "alice", &["json"]).await?;
    let (bob, _) = connect_to(hub1.addr, &hub1.token, "m2", "cc", "bob", &["json"]).await?;
    let bob_id = bob.id;
    let alice_id = alice.id;
    bob.close().await?;
    wait_offline_at(hub1.addr, &hub1.token, bob_id).await;

    alice.send_text_to(bob_id, "survives restart").await?;
    // The hub processes frames sequentially, so receiving this pong proves the
    // direct message (stored and audited before the pong) is durable.
    alice.ping(1).await?;
    assert_eq!(alice.next_pong().await?, 1);
    let persisted_id = persisted_message_id(&data_dir)?;

    alice.close().await?;
    wait_offline_at(hub1.addr, &hub1.token, alice_id).await;
    hub1.stop().await;

    // --- second hub: same data dir, B reconnects with its old identity -------
    let hub2 = RestartableHub::start_with_retry(&data_dir).await?;
    let (mut bob2, welcome) =
        connect_to(hub2.addr, &hub2.token, "m2", "cc", "bob", &["json"]).await?;
    assert_eq!(bob2.id, bob_id, "agent id must survive a hub restart");
    match welcome {
        ServerFrame::Welcome { pending, .. } => assert_eq!(pending, 1),
        other => panic!("unexpected frame: {other:?}"),
    }

    let replayed = bob2.next_message().await?;
    assert_eq!(
        replayed.id, persisted_id,
        "the replayed envelope must be the persisted message"
    );
    assert_eq!(
        replayed.body,
        Body::Text(TextBody {
            text: "survives restart".to_string()
        })
    );
    assert_eq!(replayed.from, "m1/cc/alice");
    assert_eq!(replayed.seq, 1);
    bob2.ack_direct(replayed.id).await?;

    bob2.close().await?;
    wait_offline_at(hub2.addr, &hub2.token, bob_id).await;
    hub2.stop().await;

    // --- third hub: the ack persisted, so nothing is replayed ---------------
    let hub3 = RestartableHub::start_with_retry(&data_dir).await?;
    let (mut bob3, welcome) =
        connect_to(hub3.addr, &hub3.token, "m2", "cc", "bob", &["json"]).await?;
    assert_eq!(bob3.id, bob_id);
    match welcome {
        ServerFrame::Welcome { pending, .. } => assert_eq!(pending, 0),
        other => panic!("unexpected frame: {other:?}"),
    }
    bob3.expect_no_message(Duration::from_millis(300)).await?;
    hub3.stop().await;

    Ok(())
}
