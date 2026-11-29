mod common;

use std::time::Duration;

use common::{Client, TestHub, connect_v2};
use crossmessage_hub::auth::{AuthMode, Role, credential_hash, new_credential};
use crossmessage_hub::config::StaticCredential;
use crossmessage_hub::error::ErrorCode;
use crossmessage_hub::protocol::{AgentInfo, ClientFrame, RenameStatus, ServerFrame};
use serde_json::Value;
use uuid::Uuid;

const PEPPER: &str = "test-pepper-0123456789";

fn agent(machine: &str, harness: &str, name: &str) -> AgentInfo {
    AgentInfo {
        machine: machine.to_string(),
        harness: harness.to_string(),
        name: name.to_string(),
        id: None,
        rooms: Vec::new(),
        session: None,
        cwd: None,
        ip: None,
        port: None,
        caps: Vec::new(),
    }
}

async fn admin_hub() -> (TestHub, String) {
    let admin = new_credential();
    let hub = TestHub::start_with(|cfg| {
        cfg.auth_mode = AuthMode::PerAgent;
        cfg.pepper = PEPPER.to_string();
        cfg.enrollment = true;
        cfg.static_credentials.push(StaticCredential {
            address: "ops/admin/hub".to_string(),
            role: Role::Admin,
            hmac_sha256: credential_hash(PEPPER, &admin),
            expires_at: None,
        });
    })
    .await;
    (hub, admin)
}

async fn enroll(
    hub: &TestHub,
    admin: &str,
    machine: &str,
    harness: &str,
    name: &str,
) -> anyhow::Result<(Uuid, String)> {
    let response = reqwest::Client::new()
        .post(hub.url("/api/enroll"))
        .bearer_auth(admin)
        .json(&serde_json::json!({
            "agent": agent(machine, harness, name),
            "role": "agent",
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::CREATED);
    let body: Value = response.json().await?;
    Ok((
        body["agent_id"].as_str().expect("agent_id").parse()?,
        body["credential"].as_str().expect("credential").to_string(),
    ))
}

async fn http_lookup(hub: &TestHub, token: &str, query: &str) -> anyhow::Result<Value> {
    let response = reqwest::Client::new()
        .get(hub.url(&format!("/api/lookup?{query}")))
        .bearer_auth(token)
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    Ok(response.json().await?)
}

/// Skip the presence snapshot broadcast on connect; dispatch by frame type.
async fn next_reply(client: &mut Client) -> anyhow::Result<ServerFrame> {
    loop {
        match client.next_frame().await? {
            ServerFrame::Presence { .. } | ServerFrame::Pong { .. } => continue,
            frame => return Ok(frame),
        }
    }
}

#[tokio::test]
async fn rename_preserves_id_and_reconnect() -> anyhow::Result<()> {
    let (hub, admin) = admin_hub().await;
    let (id, credential) = enroll(&hub, &admin, "m1", "cc", "bob").await?;
    let (mut client, _) =
        connect_v2(&hub, &credential, "m1", "cc", "bob", Some(id), &["json"]).await?;

    client
        .send(&ClientFrame::Rename {
            request_id: Some("r-1".to_string()),
            name: "builder".to_string(),
        })
        .await?;
    match next_reply(&mut client).await? {
        ServerFrame::RenameResult {
            status,
            changed,
            address,
            previous_address,
            ..
        } => {
            assert_eq!(status, RenameStatus::Renamed);
            assert!(changed);
            assert_eq!(address, "m1/cc/builder");
            assert_eq!(previous_address, "m1/cc/bob");
        }
        other => panic!("expected rename result, got {other:?}"),
    }
    drop(client);
    tokio::time::sleep(Duration::from_millis(50)).await;

    // The stable id claim plus the same credential allows the reconnect with
    // the new address.
    let (reconnected, _) = connect_v2(
        &hub,
        &credential,
        "m1",
        "cc",
        "builder",
        Some(id),
        &["json"],
    )
    .await?;
    assert_eq!(reconnected.id, id);

    let body = http_lookup(&hub, &admin, "name=builder").await?;
    let matches = body["matches"].as_array().expect("matches");
    assert!(matches.iter().any(|m| m["id"] == id.to_string()));
    Ok(())
}

#[tokio::test]
async fn rename_collision_is_rejected() -> anyhow::Result<()> {
    let (hub, admin) = admin_hub().await;
    let (bob_id, bob) = enroll(&hub, &admin, "m1", "cc", "bob").await?;
    enroll(&hub, &admin, "m1", "cc", "alice").await?;
    let (mut client, _) =
        connect_v2(&hub, &bob, "m1", "cc", "bob", Some(bob_id), &["json"]).await?;

    client
        .send(&ClientFrame::Rename {
            request_id: None,
            name: "alice".to_string(),
        })
        .await?;
    match next_reply(&mut client).await? {
        ServerFrame::RenameResult { status, code, .. } => {
            assert_eq!(status, RenameStatus::Rejected);
            assert_eq!(code, Some(ErrorCode::NameTaken));
        }
        other => panic!("expected rename result, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn lookup_returns_newest_three_and_filters() -> anyhow::Result<()> {
    let (hub, admin) = admin_hub().await;
    let mut ids = Vec::new();
    for (index, machine) in ["m1", "m2", "m3", "m4"].iter().enumerate() {
        let (id, _) = enroll(&hub, &admin, machine, "cc", "builder").await?;
        ids.push(id);
        // Enrollment timestamps must be distinct for deterministic ordering.
        tokio::time::sleep(Duration::from_millis(2 * (index as u64 + 1))).await;
    }

    let body = http_lookup(&hub, &admin, "name=builder").await?;
    assert_eq!(body["truncated"], true);
    let matches = body["matches"].as_array().expect("matches");
    assert_eq!(matches.len(), 3);
    assert_eq!(matches[0]["id"], ids[3].to_string());
    assert_eq!(matches[1]["id"], ids[2].to_string());
    assert_eq!(matches[2]["id"], ids[1].to_string());

    let body = http_lookup(&hub, &admin, "name=builder&machine=m2").await?;
    let matches = body["matches"].as_array().expect("matches");
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0]["id"], ids[1].to_string());

    let now = chrono::Utc::now().timestamp_millis();
    let body = http_lookup(
        &hub,
        &admin,
        &format!(
            "name=builder&since={}&until={}",
            now + 60_000,
            now + 120_000
        ),
    )
    .await?;
    assert!(body["matches"].as_array().expect("matches").is_empty());
    Ok(())
}

#[tokio::test]
async fn lookup_requires_explicit_authorization() -> anyhow::Result<()> {
    let raw = new_credential();
    let admin = new_credential();
    let hub = TestHub::start_with(|cfg| {
        cfg.auth_mode = AuthMode::PerAgent;
        cfg.pepper = PEPPER.to_string();
        cfg.static_credentials.push(StaticCredential {
            address: "m1/cc/bob".to_string(),
            role: Role::Agent,
            hmac_sha256: credential_hash(PEPPER, &raw),
            expires_at: None,
        });
        cfg.static_credentials.push(StaticCredential {
            address: "ops/admin/hub".to_string(),
            role: Role::Admin,
            hmac_sha256: credential_hash(PEPPER, &admin),
            expires_at: None,
        });
    })
    .await;

    let (mut client, _) = connect_v2(&hub, &raw, "m1", "cc", "bob", None, &["json"]).await?;
    let id = client.id;
    client
        .send(&ClientFrame::Lookup {
            request_id: None,
            name: "bob".to_string(),
            machine: None,
            harness: None,
            limit: None,
            since: None,
            until: None,
        })
        .await?;
    match next_reply(&mut client).await? {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::NotAuthorized),
        other => panic!("expected not_authorized, got {other:?}"),
    }

    let response = reqwest::Client::new()
        .post(hub.url(&format!("/api/authorize/{id}")))
        .bearer_auth(&admin)
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    client
        .send(&ClientFrame::Lookup {
            request_id: None,
            name: "bob".to_string(),
            machine: None,
            harness: None,
            limit: None,
            since: None,
            until: None,
        })
        .await?;
    match next_reply(&mut client).await? {
        ServerFrame::LookupResult { matches, .. } => {
            assert_eq!(matches.len(), 1);
            assert_eq!(matches[0].id, id);
        }
        other => panic!("expected lookup result, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn admin_move_preserves_identity() -> anyhow::Result<()> {
    let (hub, admin) = admin_hub().await;
    let (id, credential) = enroll(&hub, &admin, "m1", "cc", "bob").await?;
    let (client, _) = connect_v2(&hub, &credential, "m1", "cc", "bob", Some(id), &["json"]).await?;
    drop(client);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let response = reqwest::Client::new()
        .post(hub.url(&format!("/api/agents/{id}/move")))
        .bearer_auth(&admin)
        .json(&serde_json::json!({
            "address": {"machine": "m2", "harness": "cc", "name": "bob"},
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    let (moved, _) = connect_v2(&hub, &credential, "m2", "cc", "bob", Some(id), &["json"]).await?;
    assert_eq!(moved.id, id);

    let body = http_lookup(&hub, &admin, "name=bob&machine=m2").await?;
    let matches = body["matches"].as_array().expect("matches");
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0]["id"], id.to_string());
    Ok(())
}

#[tokio::test]
async fn move_requires_admin_and_an_offline_target() -> anyhow::Result<()> {
    let (hub, admin) = admin_hub().await;
    let (id, credential) = enroll(&hub, &admin, "m1", "cc", "bob").await?;
    let (client, _) = connect_v2(&hub, &credential, "m1", "cc", "bob", Some(id), &["json"]).await?;

    let response = reqwest::Client::new()
        .post(hub.url(&format!("/api/agents/{id}/move")))
        .bearer_auth(&credential)
        .json(&serde_json::json!({
            "address": {"machine": "m2", "harness": "cc", "name": "bob"},
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN);

    let response = reqwest::Client::new()
        .post(hub.url(&format!("/api/agents/{id}/move")))
        .bearer_auth(&admin)
        .json(&serde_json::json!({
            "address": {"machine": "m2", "harness": "cc", "name": "bob"},
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
    drop(client);
    Ok(())
}
