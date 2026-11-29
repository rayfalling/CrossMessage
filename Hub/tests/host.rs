mod common;

use common::{Client, TestHub, connect_v2_host};
use crossmessage_hub::auth::{AuthMode, Role, credential_hash, new_credential};
use crossmessage_hub::config::StaticCredential;
use crossmessage_hub::protocol::{
    ClientFrame, HostCommand, HostRegistration, HostResultStatus, HostTemplate, LaunchState,
    ServerFrame,
};
use serde_json::Value;
use uuid::Uuid;

const PEPPER: &str = "test-pepper-0123456789";

async fn next_host_frame(client: &mut Client) -> anyhow::Result<ServerFrame> {
    loop {
        match client.next_frame().await? {
            ServerFrame::Presence { .. } | ServerFrame::Pong { .. } => continue,
            frame => return Ok(frame),
        }
    }
}

async fn host_hub() -> (TestHub, String, String) {
    let admin = new_credential();
    let host = new_credential();
    let hub = TestHub::start_with(|cfg| {
        cfg.auth_mode = AuthMode::PerAgent;
        cfg.pepper = PEPPER.to_string();
        cfg.static_credentials.push(StaticCredential {
            address: "ops/admin/hub".to_string(),
            role: Role::Admin,
            hmac_sha256: credential_hash(PEPPER, &admin),
            expires_at: None,
        });
        cfg.static_credentials.push(StaticCredential {
            address: "linux-01/host/runner-1".to_string(),
            role: Role::Host,
            hmac_sha256: credential_hash(PEPPER, &host),
            expires_at: None,
        });
    })
    .await;
    (hub, admin, host)
}

fn template() -> HostTemplate {
    HostTemplate {
        name: "claude".to_string(),
        description: Some("Claude Code headless".to_string()),
        headless: true,
        rooms: vec!["build".to_string()],
        machine: "linux-01".to_string(),
        harness: "claude-code".to_string(),
        agent_name: None,
    }
}

#[tokio::test]
async fn host_launch_and_stop_roundtrip() -> anyhow::Result<()> {
    let (hub, admin, host_credential) = host_hub().await;
    let (mut host, _) = connect_v2_host(
        &hub,
        &host_credential,
        "linux-01",
        "host",
        "runner-1",
        None,
        Some(HostRegistration {
            templates: vec![template()],
        }),
        &["json"],
    )
    .await?;
    let host_id = host.id;

    let hosts: Value = reqwest::Client::new()
        .get(hub.url("/api/hosts"))
        .bearer_auth(&admin)
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(hosts["hosts"].as_array().expect("hosts").len(), 1);

    let response = reqwest::Client::new()
        .post(hub.url(&format!("/api/hosts/{host_id}/launches")))
        .bearer_auth(&admin)
        .json(&serde_json::json!({
            "template": "claude",
            "params": {"prompt": "review the patch"},
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    let launched: Value = response.json().await?;
    let launch_id: Uuid = launched["launch_id"].as_str().expect("launch id").parse()?;
    let agent_id: Uuid = launched["agent_id"].as_str().expect("agent id").parse()?;

    let command = next_host_frame(&mut host).await?;
    let (request_id, credential, agent) = match command {
        ServerFrame::HostCmd {
            request_id,
            command: HostCommand::Launch,
            launch_id: id,
            template,
            room,
            params,
            agent,
            credential,
            ..
        } => {
            assert_eq!(id, launch_id);
            assert_eq!(template.as_deref(), Some("claude"));
            assert_eq!(room.as_deref(), Some("build"));
            assert_eq!(
                params.get("prompt").map(String::as_str),
                Some("review the patch")
            );
            assert_eq!(agent.as_ref().and_then(|a| a.id), Some(agent_id));
            (
                request_id,
                credential.expect("child credential"),
                agent.expect("agent"),
            )
        }
        other => panic!("expected host launch command, got {other:?}"),
    };
    assert!(credential.starts_with("cm2_"));
    assert_eq!(agent.machine, "linux-01");
    assert_eq!(agent.harness, "claude-code");

    host.send(&ClientFrame::HostResult {
        request_id,
        status: HostResultStatus::Accepted,
        launch_id: Some(launch_id),
        code: None,
        message: None,
    })
    .await?;
    host.send(&ClientFrame::HostEvent {
        launch_id,
        state: LaunchState::Running,
        pid: Some(4242),
        exit_code: None,
        message: None,
        started_at: Some(1),
    })
    .await?;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let launches: Value = reqwest::Client::new()
        .get(hub.url(&format!("/api/hosts/{host_id}/launches")))
        .bearer_auth(&admin)
        .send()
        .await?
        .json()
        .await?;
    let record = &launches["launches"].as_array().expect("launches")[0];
    assert_eq!(record["state"], "running");
    assert_eq!(record["agent_id"], agent_id.to_string());

    let response = reqwest::Client::new()
        .post(hub.url(&format!("/api/hosts/{host_id}/launches/{launch_id}/stop")))
        .bearer_auth(&admin)
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    match next_host_frame(&mut host).await? {
        ServerFrame::HostCmd {
            command: HostCommand::Stop,
            launch_id: id,
            ..
        } => assert_eq!(id, launch_id),
        other => panic!("expected stop command, got {other:?}"),
    }

    host.send(&ClientFrame::HostEvent {
        launch_id,
        state: LaunchState::Stopped,
        pid: None,
        exit_code: None,
        message: None,
        started_at: None,
    })
    .await?;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let launches: Value = reqwest::Client::new()
        .get(hub.url(&format!("/api/hosts/{host_id}/launches")))
        .bearer_auth(&admin)
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(
        launches["launches"].as_array().expect("launches")[0]["state"],
        "stopped"
    );
    Ok(())
}

#[tokio::test]
async fn host_offline_launch_is_rejected() -> anyhow::Result<()> {
    let (hub, admin, host_credential) = host_hub().await;
    let (host, _) = connect_v2_host(
        &hub,
        &host_credential,
        "linux-01",
        "host",
        "runner-1",
        None,
        Some(HostRegistration {
            templates: vec![template()],
        }),
        &["json"],
    )
    .await?;
    let host_id = host.id;
    drop(host);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let response = reqwest::Client::new()
        .post(hub.url(&format!("/api/hosts/{host_id}/launches")))
        .bearer_auth(&admin)
        .json(&serde_json::json!({"template": "claude"}))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
    Ok(())
}
