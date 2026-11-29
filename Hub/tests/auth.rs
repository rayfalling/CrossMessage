mod common;

use common::{TestHub, connect, connect_v2, raw_hello_exchange};
use crossmessage_hub::auth::{AuthMode, Role, credential_hash, new_credential};
use crossmessage_hub::config::{Config, StaticCredential};
use crossmessage_hub::error::ErrorCode;
use crossmessage_hub::protocol::{
    AgentInfo, ClientFrame, Hello, PROTOCOL_VERSION, PROTOCOL_VERSION_V2, ServerFrame,
};
use uuid::Uuid;

const PEPPER: &str = "test-pepper-0123456789";

fn agent(machine: &str, harness: &str, name: &str, id: Option<Uuid>) -> AgentInfo {
    AgentInfo {
        machine: machine.to_string(),
        harness: harness.to_string(),
        name: name.to_string(),
        id,
        rooms: Vec::new(),
        session: None,
        cwd: None,
        ip: None,
        port: None,
        caps: Vec::new(),
    }
}

fn hello_v2(
    credential: &str,
    machine: &str,
    harness: &str,
    name: &str,
    id: Option<Uuid>,
) -> serde_json::Value {
    serde_json::to_value(ClientFrame::Hello(Hello {
        protocol: PROTOCOL_VERSION_V2,
        token: String::new(),
        credential: credential.to_string(),
        host: None,
        codecs: vec!["json".to_string()],
        agent: agent(machine, harness, name, id),
    }))
    .expect("hello json")
}

fn per_agent_config() -> impl FnOnce(&mut Config) {
    |cfg: &mut Config| {
        cfg.auth_mode = AuthMode::PerAgent;
        cfg.pepper = PEPPER.to_string();
    }
}

fn static_credential(cfg: &mut Config, address: &str, role: Role, raw: &str) {
    cfg.static_credentials.push(StaticCredential {
        address: address.to_string(),
        role,
        hmac_sha256: credential_hash(PEPPER, raw),
        expires_at: None,
    });
}

#[tokio::test]
async fn per_agent_requires_a_credential() -> anyhow::Result<()> {
    let hub = TestHub::start_with(per_agent_config()).await;

    let frame = raw_hello_exchange(&hub, hello_v2("", "m1", "cc", "bob", None)).await?;
    match frame {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::Unauthorized),
        other => panic!("expected unauthorized, got {other:?}"),
    }

    let frame = raw_hello_exchange(
        &hub,
        hello_v2("cm2_this-is-not-a-real-credential", "m1", "cc", "bob", None),
    )
    .await?;
    match frame {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::Unauthorized),
        other => panic!("expected unauthorized, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn per_agent_rejects_protocol_one() -> anyhow::Result<()> {
    let hub = TestHub::start_with(per_agent_config()).await;
    let hello = serde_json::to_value(ClientFrame::Hello(Hello {
        protocol: PROTOCOL_VERSION,
        token: hub.token.clone(),
        credential: String::new(),
        host: None,
        codecs: vec!["json".to_string()],
        agent: agent("m1", "cc", "bob", None),
    }))?;
    match raw_hello_exchange(&hub, hello).await? {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::ProtocolMismatch),
        other => panic!("expected protocol mismatch, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn static_credential_binds_to_id_and_address() -> anyhow::Result<()> {
    let raw = new_credential();
    let hub = TestHub::start_with(|cfg| {
        cfg.auth_mode = AuthMode::PerAgent;
        cfg.pepper = PEPPER.to_string();
        static_credential(cfg, "m1/cc/bob", Role::Agent, &raw);
    })
    .await;

    let (client, welcome) = connect_v2(&hub, &raw, "m1", "cc", "bob", None, &["json"]).await?;
    let bound_id = client.id;
    assert!(matches!(welcome, ServerFrame::Welcome { .. }));

    // Reconnect with the stable id claim reuses the same identity.
    let (reconnected, _) =
        connect_v2(&hub, &raw, "m1", "cc", "bob", Some(bound_id), &["json"]).await?;
    assert_eq!(reconnected.id, bound_id);

    // The same credential with the stable id claim may rename by reconnecting
    // under a new address (implicit rename).
    let frame = raw_hello_exchange(&hub, hello_v2(&raw, "m1", "cc", "eve", Some(bound_id))).await?;
    match frame {
        ServerFrame::Welcome { agent_id, .. } => assert_eq!(agent_id, bound_id),
        other => panic!("expected implicit rename welcome, got {other:?}"),
    }

    // A different stable id claim is rejected.
    let other = Uuid::now_v7();
    let frame = raw_hello_exchange(&hub, hello_v2(&raw, "m1", "cc", "bob", Some(other))).await?;
    match frame {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::CredentialMismatch),
        other => panic!("expected credential mismatch, got {other:?}"),
    }
    Ok(())
}

async fn admin_hub() -> (TestHub, String) {
    let admin = new_credential();
    let hub = TestHub::start_with(|cfg| {
        cfg.auth_mode = AuthMode::PerAgent;
        cfg.pepper = PEPPER.to_string();
        cfg.enrollment = true;
        static_credential(cfg, "ops/admin/hub", Role::Admin, &admin);
    })
    .await;
    (hub, admin)
}

async fn enroll(hub: &TestHub, admin: &str, name: &str) -> anyhow::Result<(Uuid, String)> {
    let response = reqwest::Client::new()
        .post(hub.url("/api/enroll"))
        .bearer_auth(admin)
        .json(&serde_json::json!({
            "agent": agent("m1", "cc", name, None),
            "role": "agent",
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::CREATED);
    let body: serde_json::Value = response.json().await?;
    let id = body["agent_id"]
        .as_str()
        .expect("agent_id")
        .parse::<Uuid>()?;
    let credential = body["credential"].as_str().expect("credential").to_string();
    Ok((id, credential))
}

#[tokio::test]
async fn enrollment_issues_a_working_credential() -> anyhow::Result<()> {
    let (hub, admin) = admin_hub().await;
    let (id, credential) = enroll(&hub, &admin, "bob").await?;

    let (client, _) = connect_v2(&hub, &credential, "m1", "cc", "bob", Some(id), &["json"]).await?;
    assert_eq!(client.id, id);

    // An agent credential can read the agent list.
    let response = reqwest::Client::new()
        .get(hub.url("/api/agents"))
        .bearer_auth(&credential)
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    // It cannot enroll another agent.
    let response = reqwest::Client::new()
        .post(hub.url("/api/enroll"))
        .bearer_auth(&credential)
        .json(&serde_json::json!({
            "agent": agent("m1", "cc", "mallory", None),
            "role": "agent",
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN);
    Ok(())
}

#[tokio::test]
async fn enrollment_is_off_by_default() -> anyhow::Result<()> {
    let admin = new_credential();
    let hub = TestHub::start_with(|cfg| {
        cfg.auth_mode = AuthMode::PerAgent;
        cfg.pepper = PEPPER.to_string();
        static_credential(cfg, "ops/admin/hub", Role::Admin, &admin);
    })
    .await;
    let response = reqwest::Client::new()
        .post(hub.url("/api/enroll"))
        .bearer_auth(&admin)
        .json(&serde_json::json!({
            "agent": agent("m1", "cc", "bob", None),
            "role": "agent",
        }))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN);
    Ok(())
}

#[tokio::test]
async fn revocation_invalidates_and_disconnects() -> anyhow::Result<()> {
    let (hub, admin) = admin_hub().await;
    let (id, credential) = enroll(&hub, &admin, "bob").await?;
    let (_client, _) =
        connect_v2(&hub, &credential, "m1", "cc", "bob", Some(id), &["json"]).await?;

    let response = reqwest::Client::new()
        .delete(hub.url(&format!("/api/credentials/{id}")))
        .bearer_auth(&admin)
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    let frame =
        raw_hello_exchange(&hub, hello_v2(&credential, "m1", "cc", "bob", Some(id))).await?;
    match frame {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::CredentialRevoked),
        other => panic!("expected credential revoked, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn rotation_invalidates_the_old_credential() -> anyhow::Result<()> {
    let (hub, admin) = admin_hub().await;
    let (id, old) = enroll(&hub, &admin, "bob").await?;

    let response = reqwest::Client::new()
        .post(hub.url(&format!("/api/credentials/{id}/rotate")))
        .bearer_auth(&admin)
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = response.json().await?;
    let new_credential = body["credential"].as_str().expect("credential").to_string();
    assert_ne!(old, new_credential);

    let frame = raw_hello_exchange(&hub, hello_v2(&old, "m1", "cc", "bob", Some(id))).await?;
    match frame {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::CredentialRevoked),
        other => panic!("expected old credential revoked, got {other:?}"),
    }

    let (_client, _) = connect_v2(
        &hub,
        &new_credential,
        "m1",
        "cc",
        "bob",
        Some(id),
        &["json"],
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn dual_mode_still_accepts_v1_clients() -> anyhow::Result<()> {
    let hub = TestHub::start_with(|cfg| {
        cfg.auth_mode = AuthMode::Dual;
        cfg.pepper = PEPPER.to_string();
    })
    .await;
    let (client, _) = connect(&hub, "m1", "cc", "legacy", &["json"]).await?;
    assert_eq!(client.address, "m1/cc/legacy");
    Ok(())
}
