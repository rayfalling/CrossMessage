mod common;

use common::{TestHub, connect_v2_session};
use crossmessage_hub::auth::{Role, TokenRecord, Trust, credential_hash};
use crossmessage_hub::config::Config;
use crossmessage_hub::protocol::RenameStatus;
use crossmessage_hub::protocol::{ClientFrame, ServerFrame};
use uuid::Uuid;

const PEPPER: &str = "test-pepper-0123456789";
const TOKEN: &str = "member-token-0123456789";

async fn start_hub() -> TestHub {
    TestHub::start_with(|cfg: &mut Config| {
        cfg.trust = Trust::Credential;
        cfg.pepper = PEPPER.to_string();
        cfg.token.clear();
        cfg.tokens = vec![TokenRecord {
            id: Uuid::now_v7(),
            role: Role::Member,
            hmac_sha256: credential_hash(PEPPER, TOKEN),
            revoked: false,
        }];
    })
    .await
}

async fn lookup(hub: &TestHub, query: &str) -> anyhow::Result<serde_json::Value> {
    let response = reqwest::Client::new()
        .get(hub.url(&format!("/api/lookup?{query}")))
        .bearer_auth(TOKEN)
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    Ok(response.json().await?)
}

async fn next_rename(client: &mut common::Client) -> anyhow::Result<ServerFrame> {
    loop {
        match client.next_frame().await? {
            frame @ ServerFrame::RenameResult { .. } => return Ok(frame),
            ServerFrame::Presence { .. } | ServerFrame::Pong { .. } => continue,
            other => panic!("expected rename_result, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn rename_preserves_id_and_frees_the_old_address() -> anyhow::Result<()> {
    let hub = start_hub().await;
    let (mut client, _) = connect_v2_session(
        &hub,
        TOKEN,
        "m1",
        "cc",
        "builder",
        None,
        Some("s1"),
        None,
        None,
        &["json"],
    )
    .await?;
    let id = client.id;

    client
        .send(&ClientFrame::Rename {
            request_id: Some("r-1".to_string()),
            name: "builder-2".to_string(),
        })
        .await?;
    match next_rename(&mut client).await? {
        ServerFrame::RenameResult {
            status,
            agent_id,
            address,
            previous_address,
            ..
        } => {
            assert_eq!(status, RenameStatus::Renamed);
            assert_eq!(agent_id, id);
            assert_eq!(address, "m1/cc/builder-2");
            assert_eq!(previous_address, "m1/cc/builder");
        }
        other => panic!("expected rename_result, got {other:?}"),
    }

    let old = lookup(&hub, "name=builder").await?;
    assert_eq!(old["matches"].as_array().map(Vec::len), Some(0));
    let new = lookup(&hub, "name=builder-2").await?;
    assert_eq!(new["matches"][0]["id"], id.to_string());
    assert_eq!(new["matches"][0]["role"], "member");
    Ok(())
}

#[tokio::test]
async fn rename_collision_is_rejected() -> anyhow::Result<()> {
    let hub = start_hub().await;
    let (_a, _) = connect_v2_session(
        &hub,
        TOKEN,
        "m1",
        "cc",
        "a",
        None,
        Some("sa"),
        None,
        None,
        &["json"],
    )
    .await?;
    let (mut b, _) = connect_v2_session(
        &hub,
        TOKEN,
        "m1",
        "cc",
        "b",
        None,
        Some("sb"),
        None,
        None,
        &["json"],
    )
    .await?;
    b.send(&ClientFrame::Rename {
        request_id: None,
        name: "a".to_string(),
    })
    .await?;
    match next_rename(&mut b).await? {
        ServerFrame::RenameResult { status, code, .. } => {
            assert_eq!(status, RenameStatus::Rejected);
            assert_eq!(code, Some(crossmessage_hub::error::ErrorCode::NameTaken));
        }
        other => panic!("expected rename_result, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn lookup_returns_newest_three_and_includes_offline_agents() -> anyhow::Result<()> {
    let hub = start_hub().await;
    let mut clients = Vec::new();
    for (index, machine) in ["m1", "m2", "m3", "m4"].iter().enumerate() {
        let (client, _) = connect_v2_session(
            &hub,
            TOKEN,
            machine,
            "cc",
            "worker",
            None,
            Some(&format!("s-{index}")),
            None,
            None,
            &["json"],
        )
        .await?;
        clients.push(client);
    }
    for client in clients {
        client.close().await?;
    }

    let result = lookup(&hub, "name=worker").await?;
    let matches = result["matches"].as_array().expect("matches");
    assert_eq!(matches.len(), 3);
    assert_eq!(result["truncated"], true);
    for entry in matches {
        assert_eq!(entry["role"], "member");
        assert_eq!(entry["online"], false);
    }

    let filtered = lookup(&hub, "name=worker&machine=m2&limit=10").await?;
    let matches = filtered["matches"].as_array().expect("matches");
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0]["machine"], "m2");
    assert_eq!(filtered["truncated"], false);
    Ok(())
}

#[tokio::test]
async fn lookup_with_an_unknown_name_is_empty_not_an_error() -> anyhow::Result<()> {
    let hub = start_hub().await;
    let result = lookup(&hub, "name=nobody").await?;
    assert_eq!(result["matches"].as_array().map(Vec::len), Some(0));
    Ok(())
}
