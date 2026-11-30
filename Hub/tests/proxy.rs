mod common;

use std::time::Duration;

use common::{TestHub, connect_v2_session, wait_offline};
use crossmessage_hub::auth::{ProxyRecord, Role, TokenRecord, Trust, credential_hash};
use crossmessage_hub::config::Config;
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use uuid::Uuid;

const PEPPER: &str = "test-pepper-0123456789";

async fn proxy_ws(
    hub: &TestHub,
) -> anyhow::Result<WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>> {
    let (ws, _) = connect_async(format!("ws://{}/ws/proxy", hub.addr)).await?;
    Ok(ws)
}

async fn send_json(
    ws: &mut WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
    value: serde_json::Value,
) -> anyhow::Result<()> {
    ws.send(WsMessage::Text(value.to_string().into())).await?;
    Ok(())
}

async fn recv_json(
    ws: &mut WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
) -> anyhow::Result<serde_json::Value> {
    let message = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await?
        .ok_or_else(|| anyhow::anyhow!("proxy channel closed"))??;
    match message {
        WsMessage::Text(text) => Ok(serde_json::from_str(&text)?),
        other => anyhow::bail!("expected text frame, got {other:?}"),
    }
}

async fn hello_proxy(
    ws: &mut WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
    machine: &str,
    token: &str,
) -> anyhow::Result<serde_json::Value> {
    hello_proxy_code(ws, machine, token, "machine-code-1").await
}

async fn hello_proxy_code(
    ws: &mut WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
    machine: &str,
    token: &str,
    machine_code: &str,
) -> anyhow::Result<serde_json::Value> {
    send_json(
        ws,
        serde_json::json!({
            "t": "proxy_hello",
            "protocol": 2,
            "machine": machine,
            "name": "runner-1",
            "machine_code": machine_code,
            "token": token,
            "harnesses": [{"name": "claude-code", "headless": true}],
        }),
    )
    .await?;
    recv_json(ws).await
}

#[tokio::test]
async fn shared_proxy_creates_a_member_child_and_wakes_it() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let mut proxy = proxy_ws(&hub).await?;
    let welcome = hello_proxy(&mut proxy, "lin", "").await?;
    assert_eq!(welcome["t"], "proxy_welcome");

    let response = reqwest::Client::new()
        .post(hub.url("/api/create"))
        .bearer_auth(&hub.token)
        .json(&serde_json::json!({
            "machine": "lin",
            "harness": "claude-code",
            "cwd": "/tmp/job",
            "prompt": "review the patch",
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    let accepted: serde_json::Value = response.json().await?;
    let launch_id = accepted["launch_id"]
        .as_str()
        .expect("launch id")
        .to_string();

    let command = recv_json(&mut proxy).await?;
    assert_eq!(command["t"], "proxy_cmd");
    assert_eq!(command["command"], "create");
    assert_eq!(command["launch_id"], launch_id);
    let child_token = command["token"].as_str().expect("child token");
    let session_secret = command["session_secret"].as_str().expect("session secret");
    let name = command["agent"]["name"].as_str().expect("child name");

    let (child, child_welcome) = connect_v2_session(
        &hub,
        child_token,
        "lin",
        "claude-code",
        name,
        None,
        Some("child-session"),
        Some(session_secret),
        None,
        &["json"],
    )
    .await?;
    match child_welcome {
        crossmessage_hub::protocol::ServerFrame::Welcome { role, .. } => {
            assert_eq!(role, Role::Member);
        }
        other => panic!("expected welcome, got {other:?}"),
    }
    let child_id = child.id;
    let upload = reqwest::Client::new()
        .post(hub.url("/files"))
        .bearer_auth(child_token)
        .header("x-filename", "smoke.txt")
        .body("hello")
        .send()
        .await?;
    assert!(
        upload.status().is_success(),
        "child token must use the file plane"
    );
    let file: serde_json::Value = upload.json().await?;
    let file_id = file["file_id"].as_str().expect("file id");
    let download = reqwest::Client::new()
        .get(hub.url(&format!("/files/{file_id}")))
        .bearer_auth(child_token)
        .send()
        .await?;
    assert!(download.status().is_success());
    assert_eq!(download.text().await?, "hello");
    child.close().await?;
    wait_offline(&hub, child_id).await;

    let response = reqwest::Client::new()
        .post(hub.url(&format!("/api/agents/{child_id}/wake")))
        .bearer_auth(&hub.token)
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let wake = recv_json(&mut proxy).await?;
    assert_eq!(wake["command"], "wake");
    assert_eq!(wake["launch_id"], launch_id);
    assert_eq!(wake["session"], "child-session");

    let admin_secret = std::fs::read_to_string(hub.dir.path().join("config").join("admin.secret"))?;
    let agents: serde_json::Value = reqwest::Client::new()
        .get(hub.url("/_admin/agents"))
        .bearer_auth(admin_secret.trim())
        .send()
        .await?
        .json()
        .await?;
    assert!(agents["launches"].is_array());
    Ok(())
}

#[tokio::test]
async fn credential_proxy_requires_a_bound_proxy_token() -> anyhow::Result<()> {
    let raw = "proxy-token-0123456789";
    let hub = TestHub::start_with(|cfg: &mut Config| {
        cfg.trust = Trust::Credential;
        cfg.pepper = PEPPER.to_string();
        cfg.token.clear();
        cfg.proxies = vec![ProxyRecord {
            id: Uuid::now_v7(),
            machine: "lin".to_string(),
            machine_code: "machine-code-1".to_string(),
            hmac_sha256: credential_hash(PEPPER, raw),
            revoked: false,
        }];
    })
    .await;

    let mut proxy = proxy_ws(&hub).await?;
    let error = hello_proxy(&mut proxy, "lin", "").await?;
    assert_eq!(error["t"], "error");
    assert_eq!(error["code"], "unauthorized");

    let mut proxy = proxy_ws(&hub).await?;
    let welcome = hello_proxy(&mut proxy, "lin", raw).await?;
    assert_eq!(welcome["t"], "proxy_welcome");

    // The token is bound to the machine code, not the machine name.
    let mut proxy = proxy_ws(&hub).await?;
    let welcome = hello_proxy_code(&mut proxy, "another-name", raw, "machine-code-1").await?;
    assert_eq!(welcome["t"], "proxy_welcome");

    // A token bound to another machine code is rejected.
    let mut proxy = proxy_ws(&hub).await?;
    let error = hello_proxy_code(&mut proxy, "lin", raw, "other-code").await?;
    assert_eq!(error["code"], "proxy_machine_mismatch");
    Ok(())
}

#[tokio::test]
async fn create_rejects_a_workspace_with_a_different_token_role() -> anyhow::Result<()> {
    let leader = "leader-token-0123456789";
    let member = "member-token-0123456789";
    let proxy_token = "proxy-token-0123456789";
    let hub = TestHub::start_with(|cfg: &mut Config| {
        cfg.trust = Trust::Credential;
        cfg.pepper = PEPPER.to_string();
        cfg.token.clear();
        cfg.proxies = vec![ProxyRecord {
            id: Uuid::now_v7(),
            machine: "lin".to_string(),
            machine_code: "machine-code-1".to_string(),
            hmac_sha256: credential_hash(PEPPER, proxy_token),
            revoked: false,
        }];
        cfg.tokens = vec![
            TokenRecord {
                id: Uuid::now_v7(),
                role: Role::Leader,
                hmac_sha256: credential_hash(PEPPER, leader),
                revoked: false,
            },
            TokenRecord {
                id: Uuid::now_v7(),
                role: Role::Member,
                hmac_sha256: credential_hash(PEPPER, member),
                revoked: false,
            },
        ];
    })
    .await;
    let mut proxy = proxy_ws(&hub).await?;
    assert_eq!(
        hello_proxy(&mut proxy, "lin", proxy_token).await?["t"],
        "proxy_welcome"
    );

    // A leader session occupies /tmp/job; an automatic member create there
    // must be rejected.
    let _leader = connect_v2_session(
        &hub,
        leader,
        "lin",
        "cc",
        "job",
        None,
        Some("leader-session"),
        None,
        None,
        &["json"],
    )
    .await?;
    let response = reqwest::Client::new()
        .post(hub.url("/api/create"))
        .bearer_auth(leader)
        .json(&serde_json::json!({
            "machine": "lin",
            "harness": "claude-code",
            "cwd": "/tmp/job",
            "prompt": "review",
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);

    // A member token in the same workspace is allowed.
    let _member = connect_v2_session(
        &hub,
        member,
        "lin",
        "cc",
        "peer",
        None,
        Some("member-session"),
        None,
        None,
        &["json"],
    )
    .await?;
    let response = reqwest::Client::new()
        .post(hub.url("/api/create"))
        .bearer_auth(leader)
        .json(&serde_json::json!({
            "machine": "lin",
            "harness": "claude-code",
            "cwd": "/tmp/job",
            "prompt": "review",
        }))
        .send()
        .await?;
    // The leader session is still in the workspace, so this remains a conflict.
    assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);

    // After the leader is released it no longer owns the workspace.
    drop(_leader);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let admin = std::fs::read_to_string(hub.dir.path().join("config").join("admin.secret"))?;
    let released = reqwest::Client::new()
        .post(hub.url("/_admin/release"))
        .bearer_auth(admin.trim())
        .json(&serde_json::json!({"target": "lin/cc/job"}))
        .send()
        .await?;
    assert_eq!(released.status(), reqwest::StatusCode::OK);
    let response = reqwest::Client::new()
        .post(hub.url("/api/create"))
        .bearer_auth(leader)
        .json(&serde_json::json!({
            "machine": "lin",
            "harness": "claude-code",
            "cwd": "/tmp/job",
            "prompt": "review",
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    Ok(())
}

#[tokio::test]
async fn create_allows_a_member_workspace() -> anyhow::Result<()> {
    let leader = "leader-token-0123456789";
    let member = "member-token-0123456789";
    let proxy_token = "proxy-token-0123456789";
    let hub = TestHub::start_with(|cfg: &mut Config| {
        cfg.trust = Trust::Credential;
        cfg.pepper = PEPPER.to_string();
        cfg.token.clear();
        cfg.proxies = vec![ProxyRecord {
            id: Uuid::now_v7(),
            machine: "lin".to_string(),
            machine_code: "machine-code-1".to_string(),
            hmac_sha256: credential_hash(PEPPER, proxy_token),
            revoked: false,
        }];
        cfg.tokens = vec![
            TokenRecord {
                id: Uuid::now_v7(),
                role: Role::Leader,
                hmac_sha256: credential_hash(PEPPER, leader),
                revoked: false,
            },
            TokenRecord {
                id: Uuid::now_v7(),
                role: Role::Member,
                hmac_sha256: credential_hash(PEPPER, member),
                revoked: false,
            },
        ];
    })
    .await;
    let mut proxy = proxy_ws(&hub).await?;
    assert_eq!(
        hello_proxy(&mut proxy, "lin", proxy_token).await?["t"],
        "proxy_welcome"
    );
    // A member session owns /tmp/job; an automatic member create is allowed.
    let _member = connect_v2_session(
        &hub,
        member,
        "lin",
        "cc",
        "job",
        None,
        Some("member-session"),
        None,
        None,
        &["json"],
    )
    .await?;
    let response = reqwest::Client::new()
        .post(hub.url("/api/create"))
        .bearer_auth(leader)
        .json(&serde_json::json!({
            "machine": "lin",
            "harness": "claude-code",
            "cwd": "/tmp/job",
            "prompt": "review",
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    let command = recv_json(&mut proxy).await?;
    assert_eq!(command["command"], "create");
    Ok(())
}

#[tokio::test]
async fn shared_proxy_reconnect_keeps_launches_wakeable() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let mut proxy = proxy_ws(&hub).await?;
    assert_eq!(
        hello_proxy(&mut proxy, "lin", "").await?["t"],
        "proxy_welcome"
    );

    let response = reqwest::Client::new()
        .post(hub.url("/api/create"))
        .bearer_auth(&hub.token)
        .json(&serde_json::json!({
            "machine": "lin",
            "harness": "claude-code",
            "cwd": "/tmp/reconnect-job",
            "prompt": "work",
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    let command = recv_json(&mut proxy).await?;
    let child_token = command["token"].as_str().expect("child token");
    let secret = command["session_secret"].as_str().expect("secret");
    let name = command["agent"]["name"].as_str().expect("name");

    let (child, _) = connect_v2_session(
        &hub,
        child_token,
        "lin",
        "claude-code",
        name,
        None,
        Some("child-session"),
        Some(secret),
        None,
        &["json"],
    )
    .await?;
    let child_id = child.id;
    child.close().await?;
    wait_offline(&hub, child_id).await;

    // The proxy reconnects under a new proxy id in shared mode.
    proxy.close(None).await.ok();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut proxy = proxy_ws(&hub).await?;
    assert_eq!(
        hello_proxy(&mut proxy, "lin", "").await?["t"],
        "proxy_welcome"
    );

    let response = reqwest::Client::new()
        .post(hub.url(&format!("/api/agents/{child_id}/wake")))
        .bearer_auth(&hub.token)
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let wake = recv_json(&mut proxy).await?;
    assert_eq!(wake["command"], "wake");
    assert_eq!(wake["session"], "child-session");
    Ok(())
}

#[tokio::test]
async fn create_is_rate_limited_per_token_identity() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let mut proxy = proxy_ws(&hub).await?;
    assert_eq!(
        hello_proxy(&mut proxy, "lin", "").await?["t"],
        "proxy_welcome"
    );
    let client = reqwest::Client::new();
    let body = serde_json::json!({
        "machine": "lin",
        "harness": "claude-code",
        "cwd": "/tmp/limit-1",
        "prompt": "work",
    });
    let first = client
        .post(hub.url("/api/create"))
        .bearer_auth(&hub.token)
        .json(&body)
        .send()
        .await?;
    assert_eq!(first.status(), reqwest::StatusCode::ACCEPTED);

    let second = client
        .post(hub.url("/api/create"))
        .bearer_auth(&hub.token)
        .json(&serde_json::json!({
            "machine": "lin",
            "harness": "claude-code",
            "cwd": "/tmp/limit-2",
            "prompt": "work",
        }))
        .send()
        .await?;
    assert_eq!(second.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    Ok(())
}

#[tokio::test]
async fn delete_unbound_launch_requires_a_terminal_state() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let mut proxy = proxy_ws(&hub).await?;
    let welcome = hello_proxy(&mut proxy, "lin", "").await?;
    assert_eq!(welcome["t"], "proxy_welcome");

    let response = reqwest::Client::new()
        .post(hub.url("/api/create"))
        .bearer_auth(&hub.token)
        .json(&serde_json::json!({
            "machine": "lin",
            "harness": "claude-code",
            "cwd": "/tmp/job",
            "prompt": "review",
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    let accepted: serde_json::Value = response.json().await?;
    let launch_id = accepted["launch_id"].as_str().unwrap().to_string();
    let _command = recv_json(&mut proxy).await?;

    // Accepted/starting/running launches must be stopped first.
    let active = reqwest::Client::new()
        .delete(hub.url(&format!("/api/launches/{launch_id}")))
        .bearer_auth(&hub.token)
        .send()
        .await?;
    assert_eq!(active.status(), reqwest::StatusCode::BAD_REQUEST);

    // A failed create that never connected stays unbound; it can be cleaned up.
    send_json(
        &mut proxy,
        serde_json::json!({
            "t": "proxy_event",
            "launch_id": launch_id,
            "state": "failed",
            "message": "child never started",
        }),
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let deleted = reqwest::Client::new()
        .delete(hub.url(&format!("/api/launches/{launch_id}")))
        .bearer_auth(&hub.token)
        .send()
        .await?;
    assert_eq!(deleted.status(), reqwest::StatusCode::OK);

    let snap: serde_json::Value = reqwest::Client::new()
        .get(hub.url("/api/ui/snapshot"))
        .bearer_auth(&hub.token)
        .send()
        .await?
        .json()
        .await?;
    assert!(
        snap["launches"]
            .as_array()
            .unwrap()
            .iter()
            .all(|l| l["launch_id"] != launch_id),
        "deleted launch disappears from the snapshot"
    );
    Ok(())
}

#[tokio::test]
async fn delete_launch_rejects_a_launch_bound_to_an_agent() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let mut proxy = proxy_ws(&hub).await?;
    hello_proxy(&mut proxy, "lin", "").await?;

    let response = reqwest::Client::new()
        .post(hub.url("/api/create"))
        .bearer_auth(&hub.token)
        .json(&serde_json::json!({
            "machine": "lin",
            "harness": "claude-code",
            "cwd": "/tmp/job",
            "prompt": "review",
        }))
        .send()
        .await?;
    let accepted: serde_json::Value = response.json().await?;
    let launch_id = accepted["launch_id"].as_str().unwrap().to_string();
    let command = recv_json(&mut proxy).await?;
    let child_token = command["token"].as_str().expect("child token");
    let session_secret = command["session_secret"].as_str().expect("session secret");
    let name = command["agent"]["name"].as_str().expect("child name");

    let (_child, _welcome) = connect_v2_session(
        &hub,
        child_token,
        "lin",
        "claude-code",
        name,
        None,
        Some("child-session"),
        Some(session_secret),
        None,
        &["json"],
    )
    .await?;

    let rejected = reqwest::Client::new()
        .delete(hub.url(&format!("/api/launches/{launch_id}")))
        .bearer_auth(&hub.token)
        .send()
        .await?;
    assert_eq!(rejected.status(), reqwest::StatusCode::BAD_REQUEST);
    let body: serde_json::Value = rejected.json().await?;
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("delete the agent session"),
        "unexpected error: {body}"
    );
    Ok(())
}
