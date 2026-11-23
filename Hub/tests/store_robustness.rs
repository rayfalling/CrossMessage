//! Robustness against bad stored rows and legacy agent records.

mod common;

use common::{RestartableHub, connect_to};
use crossmessage_hub::protocol::{Body, Envelope, MsgKind, ServerFrame, TextBody, To};
use crossmessage_hub::store::Store;
use crossmessage_hub::util::now_ms;
use uuid::Uuid;

const AGENTS: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("agents");
const INBOX: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("inbox");
const ROOM_MESSAGES: redb::TableDefinition<&[u8], &[u8]> =
    redb::TableDefinition::new("room_messages");

fn envelope(from_id: Uuid, seq: u64, to: To, text: &str) -> Envelope {
    Envelope {
        id: Uuid::now_v7(),
        seq,
        from: "m1/cc/sender".to_string(),
        from_id,
        to,
        kind: MsgKind::Text,
        thread_id: None,
        reply_to: None,
        sent_at: now_ms(),
        expires_at: None,
        ack_required: true,
        body: Body::Text(TextBody {
            text: text.to_string(),
        }),
    }
}

fn inbox_key(agent: Uuid, seq: u64) -> Vec<u8> {
    let mut key = agent.as_bytes().to_vec();
    key.extend_from_slice(&seq.to_be_bytes());
    key
}

fn room_key(room: &str, seq: u64) -> Vec<u8> {
    let mut key = room.as_bytes().to_vec();
    key.push(0);
    key.extend_from_slice(&seq.to_be_bytes());
    key
}

#[tokio::test]
async fn undecodable_rows_do_not_abort_replay() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let agent = Uuid::now_v7();
    let sender = Uuid::now_v7();

    {
        let store = Store::open(dir.path().to_path_buf()).await?;
        for index in 0..2 {
            store
                .put_direct(
                    agent,
                    envelope(
                        sender,
                        0,
                        To::Agent {
                            id: Some(agent),
                            name: None,
                        },
                        &format!("direct-{index}"),
                    ),
                )
                .await?;
        }
        for index in 0..2 {
            store
                .put_room(
                    "build",
                    envelope(
                        sender,
                        0,
                        To::Room {
                            name: "build".to_string(),
                        },
                        &format!("room-{index}"),
                    ),
                )
                .await?;
        }
    }

    {
        let db = redb::Database::create(dir.path().join("hub.redb"))?;
        let write = db.begin_write()?;
        {
            let mut inbox = write.open_table(INBOX)?;
            inbox.insert(inbox_key(agent, 3).as_slice(), b"not json".as_slice())?;
            let survivor = envelope(
                sender,
                4,
                To::Agent {
                    id: Some(agent),
                    name: None,
                },
                "direct-survivor",
            );
            inbox.insert(
                inbox_key(agent, 4).as_slice(),
                serde_json::to_vec(&survivor)?.as_slice(),
            )?;

            let mut rooms = write.open_table(ROOM_MESSAGES)?;
            rooms.insert(room_key("build", 3).as_slice(), b"not json".as_slice())?;
            let survivor = envelope(
                sender,
                4,
                To::Room {
                    name: "build".to_string(),
                },
                "room-survivor",
            );
            rooms.insert(
                room_key("build", 4).as_slice(),
                serde_json::to_vec(&survivor)?.as_slice(),
            )?;
        }
        write.commit()?;
        drop(db);
    }

    let store = Store::open(dir.path().to_path_buf()).await?;
    let (direct, _) = store.replay_for(agent, now_ms(), 10_000_000_000).await?;
    assert_eq!(
        direct
            .iter()
            .map(|envelope| envelope.seq)
            .collect::<Vec<_>>(),
        vec![1, 2, 4]
    );
    let backlog = store.room_backlog("build", 0, None, now_ms()).await?;
    assert_eq!(
        backlog
            .iter()
            .map(|envelope| envelope.seq)
            .collect::<Vec<_>>(),
        vec![1, 2, 4]
    );
    Ok(())
}

#[tokio::test]
async fn legacy_agent_records_load_and_promote() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let legacy_id = Uuid::now_v7();
    let older_id = Uuid::now_v7();
    let newer_id = Uuid::now_v7();

    {
        let store = Store::open(dir.path().to_path_buf()).await?;
        drop(store);
    }

    {
        let db = redb::Database::create(dir.path().join("hub.redb"))?;
        let write = db.begin_write()?;
        {
            let mut agents = write.open_table(AGENTS)?;
            // Old format: no `canonical` field at all; defaults to true.
            let legacy = serde_json::json!({
                "id": legacy_id,
                "address": "m1/cc/legacy",
                "machine": "m1",
                "harness": "cc",
                "name": "legacy",
                "cwd": null,
                "ip": null,
                "port": null,
                "caps": [],
                "last_seen": 50
            });
            agents.insert(
                legacy_id.as_bytes().as_slice(),
                serde_json::to_vec(&legacy)?.as_slice(),
            )?;

            for (id, last_seen) in [(older_id, 100), (newer_id, 200)] {
                let record = serde_json::json!({
                    "id": id,
                    "address": "m2/cc/promote",
                    "machine": "m2",
                    "harness": "cc",
                    "name": "promote",
                    "cwd": null,
                    "ip": null,
                    "port": null,
                    "caps": [],
                    "last_seen": last_seen,
                    "canonical": false
                });
                agents.insert(
                    id.as_bytes().as_slice(),
                    serde_json::to_vec(&record)?.as_slice(),
                )?;
            }

            // A corrupt row must be skipped, not fail startup.
            let corrupt_id = Uuid::now_v7();
            agents.insert(
                corrupt_id.as_bytes().as_slice(),
                b"not an agent record".as_slice(),
            )?;
        }
        write.commit()?;
        drop(db);
    }

    let hub = RestartableHub::start(dir.path()).await?;

    let (_legacy, legacy_welcome) =
        connect_to(hub.addr, &hub.token, "m1", "cc", "legacy", &["json"]).await?;
    match legacy_welcome {
        ServerFrame::Welcome { agent_id, .. } => assert_eq!(agent_id, legacy_id),
        other => panic!("unexpected frame: {other:?}"),
    }

    let (_promoted, promoted_welcome) =
        connect_to(hub.addr, &hub.token, "m2", "cc", "promote", &["json"]).await?;
    match promoted_welcome {
        ServerFrame::Welcome { agent_id, .. } => {
            assert_eq!(
                agent_id, newer_id,
                "newest non-canonical record is promoted"
            );
        }
        other => panic!("unexpected frame: {other:?}"),
    }

    hub.stop().await;
    Ok(())
}
