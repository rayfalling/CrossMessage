//! Retention and persistence semantics exercised directly against the store.

use std::time::{Duration, SystemTime};

use crossmessage_hub::protocol::{Body, Envelope, MsgKind, TextBody, To};
use crossmessage_hub::store::{AgentRecord, FileMeta, Store};
use crossmessage_hub::util::now_ms;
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
async fn retention_sweep_trims_inboxes_rooms_and_files() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Store::open(dir.path().to_path_buf()).await?;
    let now = now_ms();
    let agent = Uuid::now_v7();
    let sender = Uuid::now_v7();

    let mut expired = envelope(sender, "expired");
    expired.expires_at = Some(now - 1_000);
    store.put_direct(agent, envelope(sender, "m1")).await?;
    store.put_direct(agent, expired).await?;
    store.put_direct(agent, envelope(sender, "m2")).await?;
    store.put_direct(agent, envelope(sender, "m3")).await?;

    // Replay already skips absolute-expired messages before the sweep runs.
    let (direct_before, _) = store.replay_for(agent, now, 10_000_000).await?;
    assert_eq!(direct_before.len(), 3);

    for index in 0..3 {
        store
            .put_room("build", envelope(sender, &format!("r{index}")))
            .await?;
    }

    let file_id = "a".repeat(64);
    std::fs::write(store.file_path(&file_id), b"data")?;
    store
        .put_file(FileMeta {
            file_id: file_id.clone(),
            name: "old.bin".to_string(),
            size: 4,
            sha256: file_id.clone(),
            content_type: None,
            created_at: now - 10_000,
        })
        .await?;

    let live_tmp = store.tmp_dir().join("live.part");
    std::fs::write(&live_tmp, b"x")?;

    let stats = store.sweep(now, 10_000_000, 2, 2, 5_000).await?;
    assert_eq!(
        stats.inbox_removed, 2,
        "one absolute-expired plus one over the cap"
    );
    assert_eq!(stats.rooms_trimmed, 1);
    assert_eq!(stats.files_removed, 1);
    assert_eq!(stats.tmp_removed, 0);
    assert!(live_tmp.exists(), "fresh upload staging is preserved");
    assert!(!store.file_path(&file_id).exists());
    assert!(store.get_file(&file_id).await?.is_none());

    let (direct_after, _) = store.replay_for(agent, now, 10_000_000).await?;
    assert_eq!(direct_after.len(), 2);
    assert_eq!(direct_after[0].seq, 3);
    assert_eq!(direct_after[1].seq, 4);

    let backlog = store.room_backlog("build", 0, None, now).await?;
    assert_eq!(backlog.len(), 2);
    assert_eq!(backlog[0].seq, 2);
    assert_eq!(backlog[1].seq, 3);

    // Far-future replay with a short inbox TTL returns nothing.
    let (ttl_expired, _) = store.replay_for(agent, now + 10_000_000, 1_000).await?;
    assert!(ttl_expired.is_empty());

    // A blob without metadata is removed only after the one-hour grace period.
    let old_orphan = store.file_path(&"d".repeat(64));
    let fresh_orphan = store.file_path(&"e".repeat(64));
    std::fs::write(&old_orphan, b"orphan")?;
    std::fs::write(&fresh_orphan, b"fresh")?;
    let handle = std::fs::OpenOptions::new().write(true).open(&old_orphan)?;
    handle.set_times(
        std::fs::FileTimes::new().set_modified(SystemTime::now() - Duration::from_secs(7200)),
    )?;
    drop(handle);

    let orphan_stats = store
        .sweep(now_ms(), 10_000_000, 100, 100, 1_000_000_000)
        .await?;
    assert_eq!(orphan_stats.orphan_blobs_removed, 1);
    assert!(!old_orphan.exists());
    assert!(fresh_orphan.exists());

    Ok(())
}

#[tokio::test]
async fn room_expiry_is_swept() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Store::open(dir.path().to_path_buf()).await?;
    let now = now_ms();
    let sender = Uuid::now_v7();

    let mut expired = envelope(sender, "expired-room");
    expired.to = To::Room {
        name: "build".to_string(),
    };
    expired.expires_at = Some(now - 1_000);
    let mut live_one = envelope(sender, "live-1");
    live_one.to = To::Room {
        name: "build".to_string(),
    };
    let mut live_two = envelope(sender, "live-2");
    live_two.to = To::Room {
        name: "build".to_string(),
    };

    store.put_room("build", expired).await?;
    store.put_room("build", live_one).await?;
    store.put_room("build", live_two).await?;

    // Replay already hides the expired row.
    let before = store.room_backlog("build", 0, None, now).await?;
    assert_eq!(before.len(), 2);

    let stats = store
        .sweep(now, 10_000_000, 100, 100, 10_000_000_000)
        .await?;
    assert_eq!(stats.rooms_trimmed, 1, "expired room row is removed");

    let after = store.room_backlog("build", 0, None, now).await?;
    assert_eq!(after.len(), 2);
    assert_eq!(after[0].seq, 2);
    assert_eq!(after[1].seq, 3);
    Ok(())
}

#[tokio::test]
async fn file_metadata_is_first_write_wins() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Store::open(dir.path().to_path_buf()).await?;
    let file_id = "b".repeat(64);
    let base = FileMeta {
        file_id: file_id.clone(),
        name: "first.bin".to_string(),
        size: 3,
        sha256: file_id,
        content_type: None,
        created_at: now_ms(),
    };

    let first = store.put_file(base.clone()).await?;
    assert_eq!(first.name, "first.bin");

    let mut second = base;
    second.name = "second.bin".to_string();
    let effective = store.put_file(second).await?;
    assert_eq!(effective.name, "first.bin", "first metadata is retained");

    Ok(())
}

#[tokio::test]
async fn startup_removes_stale_upload_parts() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let store = Store::open(dir.path().to_path_buf()).await?;
        drop(store);
    }
    let stale = dir.path().join("tmp").join("stale.part");
    std::fs::write(&stale, b"partial upload")?;

    let _store = Store::open(dir.path().to_path_buf()).await?;
    assert!(!stale.exists(), "startup must discard *.part staging files");
    Ok(())
}

#[tokio::test]
async fn non_canonical_agent_records_are_not_routable() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Store::open(dir.path().to_path_buf()).await?;
    let id = Uuid::now_v7();
    let mut record = AgentRecord {
        id,
        address: "m1/cc/old".to_string(),
        machine: "m1".to_string(),
        harness: "cc".to_string(),
        name: "old".to_string(),
        cwd: None,
        ip: None,
        port: None,
        caps: Vec::new(),
        session: None,
        session_hash: None,
        session_secret_hash: None,
        role: crossmessage_hub::auth::Role::Member,
        token_role: crossmessage_hub::auth::Role::Member,
        last_seen: 0,
        canonical: false,
        released: false,
    };

    store.remember_agent(record.clone()).await?;
    assert!(!store.agent_exists(id).await?);

    record.canonical = true;
    store.remember_agent(record).await?;
    assert!(store.agent_exists(id).await?);

    Ok(())
}
