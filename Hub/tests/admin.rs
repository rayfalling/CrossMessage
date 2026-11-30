mod common;

use common::{TestHub, connect, raw_hello_exchange, wait_offline};
use crossmessage_hub::config::{Config, Overrides};
use uuid::Uuid;

fn config_text(data_dir: &str, state_dir: &str, token: &str) -> String {
    format!(
        "[server]\nbind = \"127.0.0.1:0\"\ndata_dir = {data_dir:?}\nstate_dir = {state_dir:?}\n\n[auth]\ntrust = \"shared\"\ntoken = {token:?}\n"
    )
}

async fn start_with_file() -> anyhow::Result<(TestHub, std::path::PathBuf, std::path::PathBuf)> {
    let dir = tempfile::tempdir()?;
    let data_dir = dir.path().join("data");
    let state_dir = dir.path().join("config");
    let data_dir_text = data_dir.display().to_string().replace('\\', "/");
    let state_dir_text = state_dir.display().to_string().replace('\\', "/");
    let config_path = dir.path().join("hub.toml");
    let token = "admin-test-token-0123456789";
    std::fs::write(
        &config_path,
        config_text(&data_dir_text, &state_dir_text, token),
    )?;
    let cfg = Config::load(Some(&config_path), Overrides::default())?;
    let hub = TestHub::start_config(cfg, dir).await;
    Ok((hub, config_path, state_dir))
}

fn checksum(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(bytes))
}

#[tokio::test]
async fn admin_agents_lists_offline_bound_agents() -> anyhow::Result<()> {
    let (hub, _config, state_dir) = start_with_file().await?;
    let admin = std::fs::read_to_string(state_dir.join("admin.secret"))?;
    let (client, _) = connect(&hub, "m1", "cc", "offline", &["json"]).await?;
    let id = client.id;
    client.close().await?;
    wait_offline(&hub, id).await;

    let body: serde_json::Value = reqwest::Client::new()
        .get(hub.url("/_admin/agents"))
        .bearer_auth(admin.trim())
        .send()
        .await?
        .json()
        .await?;
    let agents = body["agents"].as_array().expect("agents");
    assert!(agents.iter().any(|agent| {
        agent["address"] == "m1/cc/offline" && agent["online"] == false && agent["role"] == "leader"
    }));
    Ok(())
}

#[tokio::test]
async fn reload_requires_the_matching_checksum() -> anyhow::Result<()> {
    let (hub, config_path, state_dir) = start_with_file().await?;
    let admin = std::fs::read_to_string(state_dir.join("admin.secret"))?;
    let client = reqwest::Client::new();
    let bytes = std::fs::read(&config_path)?;

    let wrong = client
        .post(hub.url("/_admin/reload"))
        .bearer_auth(admin.trim())
        .json(&serde_json::json!({"checksum": "0".repeat(64)}))
        .send()
        .await?;
    assert_eq!(wrong.status(), reqwest::StatusCode::BAD_REQUEST);

    let right = client
        .post(hub.url("/_admin/reload"))
        .bearer_auth(admin.trim())
        .json(&serde_json::json!({"checksum": checksum(&bytes)}))
        .send()
        .await?;
    assert_eq!(right.status(), reqwest::StatusCode::OK);
    Ok(())
}

#[tokio::test]
async fn kick_disconnects_and_blocks_reconnect() -> anyhow::Result<()> {
    let (hub, _config, state_dir) = start_with_file().await?;
    let admin = std::fs::read_to_string(state_dir.join("admin.secret"))?;
    let (mut client, _) = connect(&hub, "m1", "cc", "kicked", &["json"]).await?;

    let response = reqwest::Client::new()
        .post(hub.url("/_admin/kick"))
        .bearer_auth(admin.trim())
        .json(&serde_json::json!({"target": "m1/cc/kicked"}))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    client
        .expect_closed(std::time::Duration::from_secs(3))
        .await?;

    let hello = serde_json::json!({
        "t": "hello",
        "protocol": 1,
        "token": hub.token,
        "agent": {"machine": "m1", "harness": "cc", "name": "kicked"},
    });
    match raw_hello_exchange(&hub, hello).await? {
        crossmessage_hub::protocol::ServerFrame::Error { code, .. } => {
            assert_eq!(code, crossmessage_hub::error::ErrorCode::Kicked);
        }
        other => panic!("expected kicked, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn revoking_a_role_token_disconnects_and_rejects_reconnect() -> anyhow::Result<()> {
    use crossmessage_hub::auth::credential_hash;

    let pepper = "test-pepper-0123456789";
    let member = "member-token-0123456789";
    let token_id = Uuid::now_v7();
    let token_id_text = token_id.to_string();
    let dir = tempfile::tempdir()?;
    let data_dir = dir.path().join("data");
    let state_dir = dir.path().join("config");
    let data_dir_text = data_dir.display().to_string().replace('\\', "/");
    let state_dir_text = state_dir.display().to_string().replace('\\', "/");
    let config_path = dir.path().join("hub.toml");
    let text = format!(
        "[server]\nbind = \"127.0.0.1:0\"\ndata_dir = {data_dir_text:?}\nstate_dir = {state_dir_text:?}\n\n\
         [auth]\ntrust = \"credential\"\npepper = {pepper:?}\n\n\
         [[auth.tokens]]\nid = {token_id_text:?}\nrole = \"member\"\nhmac_sha256 = {hash:?}\nrevoked = false\n",
        hash = credential_hash(pepper, member)
    );
    std::fs::write(&config_path, &text)?;
    let cfg = Config::load(Some(&config_path), Overrides::default())?;
    let hub = TestHub::start_config(cfg, dir).await;
    let admin = std::fs::read_to_string(state_dir.join("admin.secret"))?;

    let (mut client, _) = common::connect_v2_session(
        &hub,
        member,
        "m1",
        "cc",
        "member",
        None,
        Some("session-1"),
        None,
        None,
        &["json"],
    )
    .await?;
    assert!(!client.id.is_nil());

    let revoked = text.replace("revoked = false", "revoked = true");
    std::fs::write(&config_path, &revoked)?;
    let response = reqwest::Client::new()
        .post(hub.url("/_admin/reload"))
        .bearer_auth(admin.trim())
        .json(&serde_json::json!({"checksum": checksum(revoked.as_bytes())}))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    client
        .expect_closed(std::time::Duration::from_secs(3))
        .await?;

    let hello = serde_json::json!({
        "t": "hello",
        "protocol": 2,
        "token": member,
        "agent": {"machine": "m1", "harness": "cc", "name": "member", "session": "session-1"},
    });
    match raw_hello_exchange(&hub, hello).await? {
        crossmessage_hub::protocol::ServerFrame::Error { code, .. } => {
            assert_eq!(code, crossmessage_hub::error::ErrorCode::TokenRevoked);
        }
        other => panic!("expected token_revoked, got {other:?}"),
    }
    Ok(())
}
