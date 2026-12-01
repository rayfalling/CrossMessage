mod common;

use common::{TestHub, connect, connect_v2, connect_v2_session, raw_hello_exchange};
use crossmessage_hub::auth::{Role, TokenRecord, Trust, credential_hash};
use crossmessage_hub::config::Config;
use crossmessage_hub::error::ErrorCode;
use crossmessage_hub::protocol::{
    AgentInfo, ClientFrame, Hello, PROTOCOL_VERSION, PROTOCOL_VERSION_V2, ServerFrame,
};
use uuid::Uuid;

const PEPPER: &str = "test-pepper-0123456789";

fn token(role: Role, raw: &str) -> TokenRecord {
    TokenRecord {
        id: Uuid::now_v7(),
        role,
        hmac_sha256: credential_hash(PEPPER, raw),
        revoked: false,
    }
}

async fn start_credential(tokens: Vec<TokenRecord>) -> TestHub {
    TestHub::start_with(move |cfg: &mut Config| {
        cfg.trust = Trust::Credential;
        cfg.pepper = PEPPER.to_string();
        cfg.token.clear();
        cfg.tokens = tokens;
    })
    .await
}

fn agent(
    machine: &str,
    harness: &str,
    name: &str,
    id: Option<Uuid>,
    session: Option<&str>,
) -> AgentInfo {
    AgentInfo {
        machine: machine.to_string(),
        harness: harness.to_string(),
        name: name.to_string(),
        id,
        rooms: Vec::new(),
        session: session.map(str::to_string),
        session_secret: None,
        cwd: None,
        ip: None,
        port: None,
        caps: Vec::new(),
    }
}

fn hello_v2(
    token: &str,
    machine: &str,
    harness: &str,
    name: &str,
    id: Option<Uuid>,
    session: Option<&str>,
    requested_role: Option<Role>,
) -> serde_json::Value {
    serde_json::to_value(ClientFrame::Hello(Hello {
        protocol: PROTOCOL_VERSION_V2,
        token: token.to_string(),
        credential: String::new(),
        requested_role,
        replace_session: false,
        previous_session: None,
        previous_session_secret: None,
        codecs: vec!["json".to_string()],
        agent: agent(machine, harness, name, id, session),
    }))
    .expect("hello json")
}

#[tokio::test]
async fn credential_mode_rejects_v1_clients() -> anyhow::Result<()> {
    let hub = start_credential(vec![token(Role::Leader, "lead-token-0123456789")]).await;
    let hello = serde_json::to_value(ClientFrame::Hello(Hello {
        protocol: PROTOCOL_VERSION,
        token: hub.token.clone(),
        credential: String::new(),
        requested_role: None,
        replace_session: false,
        previous_session: None,
        previous_session_secret: None,
        codecs: vec!["json".to_string()],
        agent: agent("m1", "cc", "legacy", None, None),
    }))?;
    match raw_hello_exchange(&hub, hello).await? {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::ProtocolMismatch),
        other => panic!("expected protocol mismatch, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn credential_mode_requires_a_valid_role_token() -> anyhow::Result<()> {
    let hub = start_credential(vec![token(Role::Leader, "lead-token-0123456789")]).await;
    for raw in ["", "cm2_not-a-real-token"] {
        let frame =
            raw_hello_exchange(&hub, hello_v2(raw, "m1", "cc", "bob", None, None, None)).await?;
        match frame {
            ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::Unauthorized),
            other => panic!("expected unauthorized, got {other:?}"),
        }
    }
    Ok(())
}

#[tokio::test]
async fn revoked_token_is_rejected() -> anyhow::Result<()> {
    let mut record = token(Role::Member, "member-token-0123456789");
    record.revoked = true;
    let hub = start_credential(vec![record]).await;
    let frame = raw_hello_exchange(
        &hub,
        hello_v2(
            "member-token-0123456789",
            "m1",
            "cc",
            "bob",
            None,
            None,
            None,
        ),
    )
    .await?;
    match frame {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::TokenRevoked),
        other => panic!("expected token_revoked, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn session_binding_rejects_another_session() -> anyhow::Result<()> {
    let raw = "member-token-0123456789";
    let hub = start_credential(vec![token(Role::Member, raw)]).await;
    let (first, welcome) = connect_v2_session(
        &hub,
        raw,
        "m1",
        "cc",
        "bob",
        None,
        Some("s1"),
        None,
        None,
        &["json"],
    )
    .await?;
    let id = first.id;
    assert!(matches!(welcome, ServerFrame::Welcome { .. }));

    // The same session reclaims the same id.
    let (again, _) = connect_v2_session(
        &hub,
        raw,
        "m1",
        "cc",
        "bob",
        Some(id),
        Some("s1"),
        None,
        None,
        &["json"],
    )
    .await?;
    assert_eq!(again.id, id);

    // A different session cannot claim the bound address.
    let frame = raw_hello_exchange(
        &hub,
        hello_v2(raw, "m1", "cc", "bob", Some(id), Some("s2"), None),
    )
    .await?;
    match frame {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::AddressInUse),
        other => panic!("expected address_in_use, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn headless_session_secret_binds_and_rejects_a_wrong_secret() -> anyhow::Result<()> {
    let raw = "member-token-0123456789";
    let hub = start_credential(vec![token(Role::Member, raw)]).await;
    let (first, welcome) = connect_v2_session(
        &hub,
        raw,
        "m1",
        "cc",
        "job",
        None,
        None,
        None,
        None,
        &["json"],
    )
    .await?;
    let secret = match welcome {
        ServerFrame::Welcome { session_secret, .. } => session_secret.expect("issued secret"),
        other => panic!("expected welcome, got {other:?}"),
    };
    let id = first.id;

    let (again, _) = connect_v2_session(
        &hub,
        raw,
        "m1",
        "cc",
        "job",
        Some(id),
        None,
        Some(&secret),
        None,
        &["json"],
    )
    .await?;
    assert_eq!(again.id, id);

    let frame = raw_hello_exchange(
        &hub,
        serde_json::to_value(ClientFrame::Hello(Hello {
            protocol: PROTOCOL_VERSION_V2,
            token: raw.to_string(),
            credential: String::new(),
            requested_role: None,
            replace_session: false,
            previous_session: None,
            previous_session_secret: None,
            codecs: vec!["json".to_string()],
            agent: AgentInfo {
                machine: "m1".to_string(),
                harness: "cc".to_string(),
                name: "job".to_string(),
                id: Some(id),
                rooms: Vec::new(),
                session: None,
                session_secret: Some("wrong-secret".to_string()),
                cwd: None,
                ip: None,
                port: None,
                caps: Vec::new(),
            },
        }))?,
    )
    .await?;
    match frame {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::SessionMismatch),
        other => panic!("expected session_mismatch, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn requested_role_can_only_downgrade() -> anyhow::Result<()> {
    let leader = "leader-token-0123456789";
    let member = "member-token-0123456789";
    let hub = start_credential(vec![
        token(Role::Leader, leader),
        token(Role::Member, member),
    ])
    .await;

    let (_, welcome) = connect_v2_session(
        &hub,
        leader,
        "m1",
        "cc",
        "lead",
        None,
        Some("s-lead"),
        None,
        Some(Role::Member),
        &["json"],
    )
    .await?;
    match welcome {
        ServerFrame::Welcome { role, .. } => assert_eq!(role, Role::Member),
        other => panic!("expected welcome, got {other:?}"),
    }

    let (_, welcome) = connect_v2_session(
        &hub,
        member,
        "m1",
        "cc",
        "member",
        None,
        Some("s-member"),
        None,
        Some(Role::Leader),
        &["json"],
    )
    .await?;
    match welcome {
        ServerFrame::Welcome { role, .. } => assert_eq!(role, Role::Member),
        other => panic!("expected welcome, got {other:?}"),
    }

    let (_, welcome) = connect_v2_session(
        &hub,
        leader,
        "m1",
        "cc",
        "lead2",
        None,
        Some("s-lead2"),
        None,
        None,
        &["json"],
    )
    .await?;
    match welcome {
        ServerFrame::Welcome { role, .. } => assert_eq!(role, Role::Leader),
        other => panic!("expected welcome, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn shared_mode_accepts_v1_and_v2_as_leader() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (legacy, _) = connect(&hub, "m1", "cc", "legacy", &["json"]).await?;
    assert_eq!(legacy.address, "m1/cc/legacy");

    let (client, welcome) =
        connect_v2(&hub, &hub.token, "m1", "cc", "modern", None, &["json"]).await?;
    assert_eq!(client.address, "m1/cc/modern");
    match welcome {
        ServerFrame::Welcome { role, protocol, .. } => {
            assert_eq!(role, Role::Leader);
            assert_eq!(protocol, PROTOCOL_VERSION_V2);
        }
        other => panic!("expected welcome, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn a_claimed_id_must_match_the_bound_address() -> anyhow::Result<()> {
    let raw = "member-token-0123456789";
    let hub = start_credential(vec![token(Role::Member, raw)]).await;
    let (client, _) = connect_v2_session(
        &hub,
        raw,
        "m1",
        "cc",
        "bob",
        None,
        Some("s1"),
        None,
        None,
        &["json"],
    )
    .await?;
    let other = Uuid::now_v7();
    let frame = raw_hello_exchange(
        &hub,
        hello_v2(raw, "m1", "cc", "bob", Some(other), Some("s1"), None),
    )
    .await?;
    match frame {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::AddressInUse),
        other => panic!("expected address_in_use, got {other:?}"),
    }
    let _ = client.id;
    Ok(())
}

#[tokio::test]
async fn replace_session_registers_fresh_agent_inheriting_name() -> anyhow::Result<()> {
    let hub = TestHub::start().await;
    let (old_client, _) = connect_v2_session(
        &hub,
        &hub.token,
        "m1",
        "cc",
        "MessiahMain",
        None,
        Some("sess-old"),
        None,
        None,
        &["json"],
    )
    .await?;
    let old_id = old_client.id;
    drop(old_client);

    let (new_client, welcome) = common::connect_hello(
        hub.addr,
        Hello {
            protocol: PROTOCOL_VERSION_V2,
            token: hub.token.clone(),
            credential: String::new(),
            requested_role: None,
            replace_session: true,
            previous_session: Some("sess-old".to_string()),
            previous_session_secret: None,
            codecs: vec!["json".to_string()],
            agent: agent("m1", "cc", "MessiahMain", None, Some("sess-new")),
        },
    )
    .await?;
    let new_id = match welcome {
        ServerFrame::Welcome { agent_id, .. } => agent_id,
        other => panic!("expected welcome, got {other:?}"),
    };
    assert_ne!(new_id, old_id);
    assert_eq!(new_client.id, new_id);

    // Snapshot shows both old (offline) and new (online) inheriting the same name.
    let http = reqwest::Client::new();
    let snap: serde_json::Value = http
        .get(format!("http://{}/api/ui/snapshot", hub.addr))
        .bearer_auth(&hub.token)
        .send()
        .await?
        .json()
        .await?;
    let agents = snap["agents"].as_array().expect("agents array");
    let old_entry = agents
        .iter()
        .find(|a| a["id"].as_str() == Some(&old_id.to_string()))
        .expect("old offline agent present");
    let new_entry = agents
        .iter()
        .find(|a| a["id"].as_str() == Some(&new_id.to_string()))
        .expect("new online agent present");
    assert_eq!(old_entry["online"].as_bool(), Some(false));
    assert_eq!(new_entry["online"].as_bool(), Some(true));
    assert_eq!(new_entry["name"].as_str(), Some("MessiahMain"));

    // Deleting the old offline agent must not erase the new online agent's address binding.
    let del_resp = http
        .delete(format!("http://{}/api/agents/{}", hub.addr, old_id))
        .bearer_auth(&hub.token)
        .send()
        .await?;
    assert!(del_resp.status().is_success());

    let lookup: serde_json::Value = http
        .get(format!("http://{}/api/lookup?name=MessiahMain", hub.addr))
        .bearer_auth(&hub.token)
        .send()
        .await?
        .json()
        .await?;
    let matches = lookup["matches"].as_array().expect("matches array");
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0]["id"].as_str(), Some(new_id.to_string().as_str()));
    assert_eq!(matches[0]["online"].as_bool(), Some(true));

    let _ = new_client;
    Ok(())
}

#[tokio::test]
async fn credential_mode_replace_session_requires_previous_session_proof() -> anyhow::Result<()> {
    let raw = "leader-token-0123456789";
    let hub = start_credential(vec![token(Role::Leader, raw)]).await;
    let (old_client, _) = connect_v2_session(
        &hub,
        raw,
        "m1",
        "cc",
        "MessiahMain",
        None,
        Some("sess-old"),
        None,
        None,
        &["json"],
    )
    .await?;
    let old_id = old_client.id;
    drop(old_client);

    // Wrong proof is rejected.
    let rejected = raw_hello_exchange(
        &hub,
        serde_json::to_value(ClientFrame::Hello(Hello {
            protocol: PROTOCOL_VERSION_V2,
            token: raw.to_string(),
            credential: String::new(),
            requested_role: None,
            replace_session: true,
            previous_session: Some("wrong-sess".to_string()),
            previous_session_secret: None,
            codecs: vec!["json".to_string()],
            agent: agent("m1", "cc", "MessiahMain", None, Some("sess-new")),
        }))?,
    )
    .await?;
    match rejected {
        ServerFrame::Error { code, .. } => assert_eq!(code, ErrorCode::AddressInUse),
        other => panic!("expected address_in_use, got {other:?}"),
    }

    // Correct previous_session proof registers a new agent id.
    let (new_client, welcome) = common::connect_hello(
        hub.addr,
        Hello {
            protocol: PROTOCOL_VERSION_V2,
            token: raw.to_string(),
            credential: String::new(),
            requested_role: None,
            replace_session: true,
            previous_session: Some("sess-old".to_string()),
            previous_session_secret: None,
            codecs: vec!["json".to_string()],
            agent: agent("m1", "cc", "MessiahMain", None, Some("sess-new")),
        },
    )
    .await?;
    let new_id = match welcome {
        ServerFrame::Welcome { agent_id, .. } => agent_id,
        other => panic!("expected welcome, got {other:?}"),
    };
    assert_ne!(new_id, old_id);
    let _ = new_client;
    Ok(())
}
