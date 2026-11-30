#![allow(dead_code)]

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, bail};
use crossmessage_hub::Hub;
use crossmessage_hub::config::Config;
use crossmessage_hub::error::ErrorCode;
use crossmessage_hub::protocol::{
    AgentInfo, AgentStatus, AgentSummary, ClientFrame, Codec, Envelope, Hello, HostRegistration,
    IncomingMessage, PROTOCOL_VERSION, PROTOCOL_VERSION_V2, RoomAck, ServerFrame, To,
};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use uuid::Uuid;

pub const TOKEN: &str = "integration-test-token-0123456789";

pub struct TestHub {
    pub addr: SocketAddr,
    pub token: String,
    hub: Hub,
    server: tokio::task::JoinHandle<()>,
    shutdown: Option<oneshot::Sender<()>>,
    // Declared last so the DB directory is dropped as late as possible.
    pub dir: tempfile::TempDir,
}

impl TestHub {
    pub async fn start() -> Self {
        Self::start_with(|_| {}).await
    }

    pub async fn start_with(configure: impl FnOnce(&mut Config)) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let mut cfg = Config::for_embedding(dir.path().to_path_buf(), TOKEN);
        configure(&mut cfg);
        Self::start_config(cfg, dir).await
    }

    /// Start a Hub from a fully prepared configuration (for tests that need a
    /// real config file path, such as reload/checksum and admin endpoints).
    pub async fn start_config(mut cfg: Config, dir: tempfile::TempDir) -> Self {
        cfg.bind = "127.0.0.1:0".parse().expect("addr");
        let token = cfg.token.clone();
        let hub = Hub::open(cfg).await.expect("hub open");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let app = hub.app();
        let (tx, rx) = oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
        });

        Self {
            addr,
            token,
            hub,
            server,
            shutdown: Some(tx),
            dir,
        }
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    pub async fn stop(mut self) {
        self.hub.shutdown();
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        self.server.abort();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub async fn wait_offline(hub: &TestHub, id: Uuid) {
    wait_offline_at(hub.addr, &hub.token, id).await;
}

pub async fn wait_offline_at(addr: SocketAddr, token: &str, id: Uuid) {
    let client = reqwest::Client::new();
    let url = format!("http://{addr}/api/agents");
    for _ in 0..100 {
        let response = client
            .get(&url)
            .bearer_auth(token)
            .send()
            .await
            .expect("agents request");
        let value: serde_json::Value = response.json().await.expect("agents json");
        let online = value["agents"]
            .as_array()
            .map(|agents| {
                agents
                    .iter()
                    .any(|agent| agent["id"].as_str() == Some(id.to_string().as_str()))
            })
            .unwrap_or(false);
        if !online {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("agent {id} stayed online");
}

/// A hub that can be stopped and restarted against the same data directory.
/// Unlike [`TestHub`], it does not own the temporary directory.
pub struct RestartableHub {
    pub addr: SocketAddr,
    pub token: String,
    hub: Option<Hub>,
    server: Option<tokio::task::JoinHandle<()>>,
    shutdown: Option<oneshot::Sender<()>>,
}

impl RestartableHub {
    pub async fn start(data_dir: &std::path::Path) -> anyhow::Result<Self> {
        let cfg = Config::for_embedding(data_dir.to_path_buf(), TOKEN);
        let hub = Hub::open(cfg).await?;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let app = hub.app();
        let (tx, rx) = oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await;
        });

        Ok(Self {
            addr,
            token: TOKEN.to_string(),
            hub: Some(hub),
            server: Some(server),
            shutdown: Some(tx),
        })
    }

    /// Retry while the previous hub's background tasks release the redb file
    /// lock (`DatabaseAlreadyOpen`).
    pub async fn start_with_retry(data_dir: &std::path::Path) -> anyhow::Result<Self> {
        let mut last_error = None;
        for _ in 0..100 {
            match Self::start(data_dir).await {
                Ok(hub) => return Ok(hub),
                Err(err) => {
                    last_error = Some(err);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
        Err(last_error.unwrap_or_else(|| anyhow::anyhow!("hub did not restart")))
    }

    pub async fn stop(mut self) {
        if let Some(hub) = self.hub.take() {
            hub.shutdown();
            drop(hub);
        }
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(server) = self.server.take() {
            server.abort();
            let _ = server.await;
        }
        // Background tasks observe the cancellation token asynchronously.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Send an arbitrary JSON hello and return the first JSON frame from the hub.
/// Used to test handshake error precedence without a full Client.
pub async fn raw_hello_exchange(
    hub: &TestHub,
    hello: serde_json::Value,
) -> anyhow::Result<ServerFrame> {
    let (mut ws, _) = connect_async(format!("ws://{}/ws", hub.addr)).await?;
    ws.send(WsMessage::Text(serde_json::to_string(&hello)?.into()))
        .await?;
    read_json_frame(&mut ws).await
}

pub struct Client {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    pub id: Uuid,
    pub address: String,
    pub codec: Codec,
}

pub async fn connect(
    hub: &TestHub,
    machine: &str,
    harness: &str,
    name: &str,
    codecs: &[&str],
) -> anyhow::Result<(Client, ServerFrame)> {
    connect_with_token(hub, &hub.token, machine, harness, name, codecs).await
}

pub async fn connect_with_token(
    hub: &TestHub,
    token: &str,
    machine: &str,
    harness: &str,
    name: &str,
    codecs: &[&str],
) -> anyhow::Result<(Client, ServerFrame)> {
    connect_to(hub.addr, token, machine, harness, name, codecs).await
}

pub async fn connect_to(
    addr: SocketAddr,
    token: &str,
    machine: &str,
    harness: &str,
    name: &str,
    codecs: &[&str],
) -> anyhow::Result<(Client, ServerFrame)> {
    connect_hello(
        addr,
        Hello {
            protocol: PROTOCOL_VERSION,
            token: token.to_string(),
            credential: String::new(),
            requested_role: None,
            host: None,
            codecs: codecs.iter().map(|codec| codec.to_string()).collect(),
            agent: AgentInfo {
                machine: machine.to_string(),
                harness: harness.to_string(),
                name: name.to_string(),
                id: None,
                rooms: Vec::new(),
                session: None,
                session_secret: None,
                cwd: Some(format!("/tmp/{name}")),
                ip: Some("10.0.0.1".to_string()),
                port: Some(9000),
                caps: vec!["file".to_string()],
            },
        },
    )
    .await
}

/// Connect with a v2 role token. `agent_id` is the stable-id claim.
pub async fn connect_v2(
    hub: &TestHub,
    token: &str,
    machine: &str,
    harness: &str,
    name: &str,
    agent_id: Option<Uuid>,
    codecs: &[&str],
) -> anyhow::Result<(Client, ServerFrame)> {
    connect_v2_session(
        hub, token, machine, harness, name, agent_id, None, None, None, codecs,
    )
    .await
}

/// Connect with a v2 role token and an explicit session binding/request.
#[allow(clippy::too_many_arguments)]
pub async fn connect_v2_session(
    hub: &TestHub,
    token: &str,
    machine: &str,
    harness: &str,
    name: &str,
    agent_id: Option<Uuid>,
    session: Option<&str>,
    session_secret: Option<&str>,
    requested_role: Option<crossmessage_hub::auth::Role>,
    codecs: &[&str],
) -> anyhow::Result<(Client, ServerFrame)> {
    connect_hello(
        hub.addr,
        Hello {
            protocol: PROTOCOL_VERSION_V2,
            token: token.to_string(),
            credential: String::new(),
            requested_role,
            host: None,
            codecs: codecs.iter().map(|codec| codec.to_string()).collect(),
            agent: AgentInfo {
                machine: machine.to_string(),
                harness: harness.to_string(),
                name: name.to_string(),
                id: agent_id,
                rooms: Vec::new(),
                session: session.map(str::to_string),
                session_secret: session_secret.map(str::to_string),
                cwd: Some(format!("/tmp/{name}")),
                ip: Some("10.0.0.1".to_string()),
                port: Some(9000),
                caps: vec!["file".to_string()],
            },
        },
    )
    .await
}

/// Connect as a legacy v2 host, registering launch templates.
#[allow(clippy::too_many_arguments)]
pub async fn connect_v2_host(
    hub: &TestHub,
    token: &str,
    machine: &str,
    harness: &str,
    name: &str,
    agent_id: Option<Uuid>,
    host: Option<HostRegistration>,
    codecs: &[&str],
) -> anyhow::Result<(Client, ServerFrame)> {
    connect_hello(
        hub.addr,
        Hello {
            protocol: PROTOCOL_VERSION_V2,
            token: token.to_string(),
            credential: String::new(),
            requested_role: None,
            host,
            codecs: codecs.iter().map(|codec| codec.to_string()).collect(),
            agent: AgentInfo {
                machine: machine.to_string(),
                harness: harness.to_string(),
                name: name.to_string(),
                id: agent_id,
                rooms: Vec::new(),
                session: None,
                session_secret: None,
                cwd: Some(format!("/tmp/{name}")),
                ip: Some("10.0.0.1".to_string()),
                port: Some(9000),
                caps: vec!["file".to_string()],
            },
        },
    )
    .await
}

async fn connect_hello(addr: SocketAddr, hello: Hello) -> anyhow::Result<(Client, ServerFrame)> {
    let url = format!("ws://{addr}/ws");
    let (mut ws, _) = connect_async(&url)
        .await
        .with_context(|| format!("connecting to {url}"))?;

    ws.send(WsMessage::Text(
        serde_json::to_string(&ClientFrame::Hello(hello.clone()))?.into(),
    ))
    .await?;

    let welcome = read_json_frame(&mut ws).await?;
    let (agent_id, codec) = match &welcome {
        ServerFrame::Welcome {
            agent_id, codec, ..
        } => (*agent_id, *codec),
        other => bail!("expected welcome, got {other:?}"),
    };

    Ok((
        Client {
            ws,
            id: agent_id,
            address: format!(
                "{}/{}/{}",
                hello.agent.machine, hello.agent.harness, hello.agent.name
            ),
            codec,
        },
        welcome,
    ))
}

async fn read_json_frame(
    ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
) -> anyhow::Result<ServerFrame> {
    let read = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await {
                Some(Ok(WsMessage::Text(text))) => {
                    let frame = serde_json::from_str::<ServerFrame>(text.as_str())?;
                    return Ok(frame);
                }
                Some(Ok(WsMessage::Ping(payload))) => {
                    ws.send(WsMessage::Pong(payload)).await?;
                }
                Some(Ok(WsMessage::Close(_))) | None => bail!("connection closed during hello"),
                Some(Ok(_)) => {}
                Some(Err(err)) => bail!("websocket error: {err}"),
            }
        }
    })
    .await;
    match read {
        Ok(result) => result,
        Err(_) => bail!("timed out waiting for welcome"),
    }
}

impl Client {
    pub async fn send(&mut self, frame: &ClientFrame) -> anyhow::Result<()> {
        let message = match self.codec {
            Codec::Json => WsMessage::Text(serde_json::to_string(frame)?.into()),
            Codec::MsgPack => WsMessage::Binary(rmp_serde::to_vec_named(frame)?.into()),
        };
        self.ws.send(message).await?;
        Ok(())
    }

    pub async fn send_raw_text(&mut self, text: &str) -> anyhow::Result<()> {
        self.ws
            .send(WsMessage::Text(text.to_string().into()))
            .await?;
        Ok(())
    }

    pub async fn send_text_to(&mut self, target: Uuid, text: &str) -> anyhow::Result<()> {
        let msg = IncomingMessage::text(
            To::Agent {
                id: Some(target),
                name: None,
            },
            text,
        );
        self.send(&ClientFrame::Send {
            request_id: None,
            msg,
        })
        .await
    }

    pub async fn send_to_room(&mut self, room: &str, text: &str) -> anyhow::Result<()> {
        let msg = IncomingMessage::text(
            To::Room {
                name: room.to_string(),
            },
            text,
        );
        self.send(&ClientFrame::Send {
            request_id: None,
            msg,
        })
        .await
    }

    pub async fn ping(&mut self, ts: i64) -> anyhow::Result<()> {
        self.send(&ClientFrame::Ping { ts }).await
    }

    pub async fn status(&mut self, status: AgentStatus) -> anyhow::Result<()> {
        self.send(&ClientFrame::Status { status }).await
    }

    pub async fn join(&mut self, room: &str) -> anyhow::Result<ServerFrame> {
        self.send(&ClientFrame::Room {
            action: crossmessage_hub::protocol::RoomAction::Join,
            name: room.to_string(),
        })
        .await?;
        self.next_room().await
    }

    pub async fn ack_direct(&mut self, id: Uuid) -> anyhow::Result<ServerFrame> {
        self.send_ack(vec![id], Vec::new()).await?;
        self.next_ack().await
    }

    pub async fn send_ack(&mut self, ids: Vec<Uuid>, rooms: Vec<RoomAck>) -> anyhow::Result<()> {
        self.send(&ClientFrame::Ack { ids, rooms }).await
    }

    pub async fn ack_room(&mut self, room: &str, seq: u64) -> anyhow::Result<ServerFrame> {
        self.send_ack(
            Vec::new(),
            vec![RoomAck {
                name: room.to_string(),
                seq,
            }],
        )
        .await?;
        self.next_ack().await
    }

    async fn read_frame(&mut self) -> anyhow::Result<ServerFrame> {
        let read = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match self.ws.next().await {
                    Some(Ok(WsMessage::Text(text))) => {
                        if self.codec != Codec::Json {
                            bail!("unexpected text frame after msgpack negotiation");
                        }
                        return Ok(serde_json::from_str::<ServerFrame>(text.as_str())?);
                    }
                    Some(Ok(WsMessage::Binary(data))) => {
                        if self.codec != Codec::MsgPack {
                            bail!("unexpected binary frame after json negotiation");
                        }
                        return Ok(rmp_serde::from_slice(&data)?);
                    }
                    Some(Ok(WsMessage::Ping(payload))) => {
                        self.ws.send(WsMessage::Pong(payload)).await?;
                    }
                    Some(Ok(WsMessage::Pong(_))) => {}
                    Some(Ok(WsMessage::Close(frame))) => {
                        bail!("connection closed: {frame:?}")
                    }
                    Some(Ok(_)) => {}
                    Some(Err(err)) => bail!("websocket error: {err}"),
                    None => bail!("websocket stream ended"),
                }
            }
        })
        .await;
        match read {
            Ok(result) => result,
            Err(_) => bail!("timed out waiting for a frame"),
        }
    }

    pub async fn next_frame(&mut self) -> anyhow::Result<ServerFrame> {
        self.read_frame().await
    }

    pub async fn next_message(&mut self) -> anyhow::Result<Envelope> {
        loop {
            match self.read_frame().await? {
                ServerFrame::Msg { msg } => return Ok(msg),
                ServerFrame::Presence { .. } | ServerFrame::Pong { .. } => continue,
                other => bail!("expected msg, got {other:?}"),
            }
        }
    }

    pub async fn next_ack(&mut self) -> anyhow::Result<ServerFrame> {
        loop {
            match self.read_frame().await? {
                frame @ ServerFrame::Ack { .. } => return Ok(frame),
                ServerFrame::Presence { .. } | ServerFrame::Pong { .. } => continue,
                other => bail!("expected ack, got {other:?}"),
            }
        }
    }

    pub async fn next_room(&mut self) -> anyhow::Result<ServerFrame> {
        loop {
            match self.read_frame().await? {
                frame @ ServerFrame::Room { .. } => return Ok(frame),
                ServerFrame::Presence { .. } | ServerFrame::Pong { .. } => continue,
                other => bail!("expected room response, got {other:?}"),
            }
        }
    }

    pub async fn next_pong(&mut self) -> anyhow::Result<i64> {
        loop {
            match self.read_frame().await? {
                ServerFrame::Pong { ts } => return Ok(ts),
                ServerFrame::Presence { .. } => continue,
                other => bail!("expected pong, got {other:?}"),
            }
        }
    }

    pub async fn next_error(&mut self) -> anyhow::Result<ErrorCode> {
        loop {
            match self.read_frame().await? {
                ServerFrame::Error { code, .. } => return Ok(code),
                ServerFrame::Presence { .. } | ServerFrame::Pong { .. } => continue,
                other => bail!("expected error, got {other:?}"),
            }
        }
    }

    pub async fn next_presence(&mut self) -> anyhow::Result<Vec<AgentSummary>> {
        loop {
            match self.read_frame().await? {
                ServerFrame::Presence { agents } => return Ok(agents),
                ServerFrame::Msg { .. } => continue,
                other => bail!("expected presence, got {other:?}"),
            }
        }
    }

    /// Read (and ignore) presence frames for `wait`; fail if a message appears.
    pub async fn expect_no_message(&mut self, wait: Duration) -> anyhow::Result<()> {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Ok(());
            }
            let next = tokio::time::timeout(remaining, self.read_frame()).await;
            match next {
                Err(_) => return Ok(()),
                Ok(Ok(ServerFrame::Msg { msg })) => {
                    bail!("unexpected message: {msg:?}");
                }
                Ok(Ok(ServerFrame::Presence { .. })) | Ok(Ok(ServerFrame::Pong { .. })) => {}
                Ok(Ok(other)) => bail!("unexpected frame while idle: {other:?}"),
                Ok(Err(_)) => return Ok(()),
            }
        }
    }

    pub async fn close(mut self) -> anyhow::Result<()> {
        let _ = self.ws.close(None).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(item) = self.ws.next().await {
                if item.is_err() {
                    break;
                }
            }
        })
        .await;
        Ok(())
    }

    /// Wait for the server to close this connection (used by takeover tests).
    pub async fn expect_closed(&mut self, wait: Duration) -> anyhow::Result<()> {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                bail!("connection stayed open for {wait:?}");
            }
            match tokio::time::timeout(remaining, self.ws.next()).await {
                Err(_) => bail!("connection stayed open for {wait:?}"),
                Ok(None) | Ok(Some(Ok(WsMessage::Close(_)))) => return Ok(()),
                Ok(Some(Err(_))) => return Ok(()),
                Ok(Some(Ok(_))) => {}
            }
        }
    }
}
