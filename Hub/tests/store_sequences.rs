//! Sequence counter durability and the one-time startup repair.

use std::collections::HashSet;
use std::sync::Arc;

use crossmessage_hub::protocol::{Body, Envelope, MsgKind, TextBody, To};
use crossmessage_hub::store::Store;
use crossmessage_hub::util::now_ms;
use tokio::task::JoinSet;
use uuid::Uuid;

fn envelope(from_id: Uuid, text: &str) -> Envelope {
    Envelope {
        id: Uuid::now_v7(),
        seq: 0,
        from: "m1/cc/sender".to_string(),
        from_id,
        to: To::Agent {
            id: None,
            name: Some("m1/cc/recipient".to_string()),
        },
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

#[tokio::test]
async fn direct_sequences_survive_restart() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(Store::open(dir.path().to_path_buf()).await?);
    let agent = Uuid::now_v7();
    let sender = Uuid::now_v7();

    let mut seqs = Vec::new();
    for round in 0..3 {
        let mut set = JoinSet::new();
        for index in 0..32 {
            let store = Arc::clone(&store);
            set.spawn(async move {
                store
                    .put_direct(agent, envelope(sender, &format!("r{round}-{index}")))
                    .await
            });
        }
        while let Some(result) = set.join_next().await {
            let envelope = result??;
            seqs.push(envelope.seq);
        }
    }
    assert_eq!(seqs.len(), 96);
    let max_old = *seqs.iter().max().expect("sequence numbers");
    drop(store);

    let store = Store::open(dir.path().to_path_buf()).await?;
    let next = store
        .put_direct(agent, envelope(sender, "after restart"))
        .await?;
    assert_eq!(next.seq, max_old + 1);
    assert_eq!(store.inbox_len(agent).await?, 97);

    let (replayed, _) = store.replay_for(agent, now_ms(), 10_000_000_000).await?;
    assert_eq!(replayed.len(), 97, "no unacked row may be overwritten");
    let unique: HashSet<_> = replayed.iter().map(|envelope| envelope.id).collect();
    assert_eq!(unique.len(), 97);
    Ok(())
}

#[tokio::test]
async fn room_sequences_survive_restart() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(Store::open(dir.path().to_path_buf()).await?);
    let sender = Uuid::now_v7();

    let mut seqs = Vec::new();
    for round in 0..3 {
        let mut set = JoinSet::new();
        for index in 0..32 {
            let store = Arc::clone(&store);
            set.spawn(async move {
                store
                    .put_room("build", envelope(sender, &format!("r{round}-{index}")))
                    .await
            });
        }
        while let Some(result) = set.join_next().await {
            let envelope = result??;
            seqs.push(envelope.seq);
        }
    }
    assert_eq!(seqs.len(), 96);
    let max_old = *seqs.iter().max().expect("sequence numbers");
    drop(store);

    let store = Store::open(dir.path().to_path_buf()).await?;
    let next = store
        .put_room("build", envelope(sender, "after restart"))
        .await?;
    assert_eq!(next.seq, max_old + 1);

    let backlog = store.room_backlog("build", 0, None, now_ms()).await?;
    assert_eq!(backlog.len(), 97);
    let unique: HashSet<_> = backlog.iter().map(|envelope| envelope.seq).collect();
    assert_eq!(unique.len(), 97);
    Ok(())
}

#[tokio::test]
async fn startup_repair_raises_regressed_counters() -> anyhow::Result<()> {
    const META: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("meta");

    let dir = tempfile::tempdir()?;
    let agent = Uuid::now_v7();
    let sender = Uuid::now_v7();

    {
        let store = Store::open(dir.path().to_path_buf()).await?;
        for index in 0..3 {
            store
                .put_direct(agent, envelope(sender, &format!("m{index}")))
                .await?;
            store
                .put_room("build", envelope(sender, &format!("r{index}")))
                .await?;
        }
    }

    // Simulate the old bug: counters below the actual stored maximum, with the
    // one-time repair marker absent.
    {
        let db = redb::Database::create(dir.path().join("hub.redb"))?;
        let write = db.begin_write()?;
        {
            let mut meta = write.open_table(META)?;
            let agent_key = format!("a:{}", hex::encode(agent.as_bytes()));
            meta.insert(agent_key.as_bytes(), 1u64.to_be_bytes().as_slice())?;
            meta.insert(b"r:build".as_slice(), 1u64.to_be_bytes().as_slice())?;
            meta.remove(b"repaired:seq_counters:v1".as_slice())?;
        }
        write.commit()?;
        drop(db);
    }

    let store = Store::open(dir.path().to_path_buf()).await?;
    let direct = store
        .put_direct(agent, envelope(sender, "after repair"))
        .await?;
    assert_eq!(direct.seq, 4, "repair must raise the direct counter");
    let room = store
        .put_room("build", envelope(sender, "after repair"))
        .await?;
    assert_eq!(room.seq, 4, "repair must raise the room counter");
    assert_eq!(store.inbox_len(agent).await?, 4);
    let backlog = store.room_backlog("build", 0, None, now_ms()).await?;
    assert_eq!(backlog.len(), 4);
    Ok(())
}
