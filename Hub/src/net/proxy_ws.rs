//! `/ws/proxy` control channel for `cm-proxy` daemons.
//!
//! The channel is deliberately separate from `/ws`: a proxy has no member or
//! leader role, never appears in presence/lookup, and only receives Hub-
//! generated create/wake/stop commands.

use std::sync::Arc;

use axum::extract::State;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::response::Response;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::AppState;
use crate::auth::Trust;
use crate::proxy::{
    HarnessInfo, HubProxyFrame, Lifecycle, PROXY_FEATURES, ProxyClientFrame, ProxyConnection,
    ProxyResultStatus,
};

pub async fn proxy_ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
) -> Response {
    let permit = match state.connections.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => return crate::http::service_unavailable("connection limit reached"),
    };
    let limit = state.cfg.max_message_bytes.saturating_add(1);
    ws.max_message_size(limit)
        .max_frame_size(limit)
        .on_upgrade(move |socket| run(socket, state, permit))
}

struct ProxyHello {
    machine: String,
    name: String,
    machine_code: String,
    token: String,
    harnesses: Vec<HarnessInfo>,
}

async fn run(socket: WebSocket, state: Arc<AppState>, _permit: OwnedSemaphorePermit) {
    let (mut sink, mut stream) = socket.split();
    let hello =
        match tokio::time::timeout(state.cfg.hello_timeout, read_hello(&mut sink, &mut stream))
            .await
        {
            Ok(Ok(hello)) => hello,
            Ok(Err(())) => return,
            Err(_) => {
                send_error_and_close(&mut sink, "invalid_frame", "proxy hello timeout").await;
                return;
            }
        };

    let proxy_id = match authorize(&state, &hello) {
        Ok(proxy_id) => proxy_id,
        Err((code, message)) => {
            send_error_and_close(&mut sink, code, &message).await;
            return;
        }
    };

    let (tx, rx) = tokio::sync::mpsc::channel(64);
    let conn_id = Uuid::now_v7();
    let cancel = CancellationToken::new();
    let welcome = HubProxyFrame::ProxyWelcome {
        proxy_id,
        features: PROXY_FEATURES
            .iter()
            .map(|value| value.to_string())
            .collect(),
    };
    let Ok(welcome) = serde_json::to_string(&welcome) else {
        return;
    };
    if sink.send(Message::Text(welcome.into())).await.is_err() {
        return;
    }

    let harnesses = hello
        .harnesses
        .iter()
        .map(|harness| harness.name.clone())
        .collect();
    let control_tx = tx.clone();
    state.proxies.insert_proxy(ProxyConnection {
        conn_id,
        proxy_id,
        machine: hello.machine,
        name: hello.name,
        machine_code: hello.machine_code,
        harnesses,
        tx,
        cancel: cancel.clone(),
    });

    let writer = tokio::spawn(write_loop(sink, rx));

    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            incoming = stream.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        match serde_json::from_str::<ProxyClientFrame>(&text) {
                            Ok(ProxyClientFrame::ProxyResult { launch_id, status, .. }) => {
                                if let Some(launch_id) = launch_id
                                    && let Some(launch) = state.proxies.get_launch(launch_id)
                                    && launch.proxy_id == proxy_id
                                {
                                    let lifecycle = match status {
                                        ProxyResultStatus::Accepted => match launch.state {
                                            // A create or wake starts a process; an
                                            // accepted stop keeps the old state
                                            // until the proxy reports stopped.
                                            Lifecycle::Accepted
                                            | Lifecycle::Stopped
                                            | Lifecycle::Exited
                                            | Lifecycle::Failed
                                            | Lifecycle::Unreachable => Lifecycle::Starting,
                                            other => other,
                                        },
                                        ProxyResultStatus::Rejected => Lifecycle::Failed,
                                    };
                                    state.proxies.update_launch_state(launch_id, lifecycle);
                                }
                            }
                            Ok(ProxyClientFrame::ProxyEvent {
                                launch_id,
                                state: lifecycle,
                                pid,
                                exit_code,
                                message,
                                started_at,
                            }) => {
                                if let Some(launch) = state.proxies.get_launch(launch_id)
                                    && launch.proxy_id == proxy_id
                                {
                                    state.proxies.update_launch_state(launch_id, lifecycle);
                                    if let Some(agent_id) = launch.agent_id {
                                        let state_str = serde_json::to_value(lifecycle)
                                            .ok()
                                            .and_then(|v| v.as_str().map(str::to_string))
                                            .unwrap_or_else(|| format!("{lifecycle:?}").to_lowercase());
                                        state.events.push(
                                            agent_id,
                                            format!("launch.{state_str}"),
                                            "proxy",
                                            serde_json::json!({
                                                "launch_id": launch_id,
                                                "state": state_str,
                                                "pid": pid,
                                                "exit_code": exit_code,
                                                "message": message,
                                                "started_at": started_at,
                                            }),
                                        );
                                    }
                                }
                            }
                            Ok(ProxyClientFrame::ProxyHello { .. }) => {
                                let frame = serde_json::json!({
                                    "t": "error",
                                    "code": "invalid_frame",
                                    "message": "duplicate proxy_hello",
                                });
                                let _ = control_tx.try_send(Message::Text(frame.to_string().into()));
                            }
                            Err(_) => {
                                tracing::debug!(%proxy_id, "proxy sent an undecodable frame");
                            }
                        }
                    }
                    Some(Ok(Message::Binary(_))) => {
                        tracing::debug!(%proxy_id, "proxy channel is JSON-only");
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        let _ = control_tx.try_send(Message::Pong(payload));
                    }
                    Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(err)) => {
                        tracing::debug!(%proxy_id, %err, "proxy websocket error");
                        break;
                    }
                }
            }
        }
    }

    state.proxies.remove_proxy(proxy_id, conn_id);
    cancel.cancel();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), writer).await;
}

fn valid_component(value: &str) -> bool {
    let count = value.chars().count();
    (1..=64).contains(&count)
        && !matches!(value, "." | "..")
        && !value
            .chars()
            .any(|c| c == '/' || c == '\\' || c.is_whitespace() || c.is_control())
}

async fn read_hello(
    sink: &mut SplitSink<WebSocket, Message>,
    stream: &mut SplitStream<WebSocket>,
) -> Result<ProxyHello, ()> {
    loop {
        match stream.next().await {
            Some(Ok(Message::Text(text))) => {
                let frame: ProxyClientFrame = match serde_json::from_str(&text) {
                    Ok(frame) => frame,
                    Err(err) => {
                        send_error_and_close(
                            sink,
                            "invalid_frame",
                            &format!("malformed proxy_hello: {err}"),
                        )
                        .await;
                        return Err(());
                    }
                };
                return match frame {
                    ProxyClientFrame::ProxyHello {
                        protocol,
                        machine,
                        name,
                        machine_code,
                        token,
                        harnesses,
                    } => {
                        if protocol != 2 {
                            send_error_and_close(
                                sink,
                                "protocol_mismatch",
                                "proxy channel requires protocol 2",
                            )
                            .await;
                            return Err(());
                        }
                        if machine.trim().is_empty()
                            || name.trim().is_empty()
                            || machine_code.trim().is_empty()
                        {
                            send_error_and_close(
                                sink,
                                "invalid_frame",
                                "machine, name, and machine_code are required",
                            )
                            .await;
                            return Err(());
                        }
                        if !valid_component(&machine)
                            || !valid_component(&name)
                            || machine_code.chars().count() > 256
                            || machine_code.chars().any(char::is_control)
                        {
                            send_error_and_close(
                                sink,
                                "invalid_frame",
                                "machine, name, or machine_code is not valid",
                            )
                            .await;
                            return Err(());
                        }
                        if harnesses
                            .iter()
                            .any(|harness| !valid_component(&harness.name))
                        {
                            send_error_and_close(
                                sink,
                                "invalid_frame",
                                "harness names must be valid components",
                            )
                            .await;
                            return Err(());
                        }
                        Ok(ProxyHello {
                            machine,
                            name,
                            machine_code,
                            token,
                            harnesses,
                        })
                    }
                    _ => {
                        send_error_and_close(
                            sink,
                            "invalid_frame",
                            "the first frame must be proxy_hello",
                        )
                        .await;
                        Err(())
                    }
                };
            }
            Some(Ok(Message::Binary(_))) => {
                send_error_and_close(sink, "invalid_frame", "proxy_hello must be JSON text").await;
                return Err(());
            }
            Some(Ok(Message::Ping(payload))) => {
                let _ = sink.send(Message::Pong(payload)).await;
            }
            Some(Ok(Message::Pong(_))) => {}
            Some(Ok(Message::Close(_))) | None => return Err(()),
            Some(Err(_)) => return Err(()),
        }
    }
}

fn authorize(state: &AppState, hello: &ProxyHello) -> Result<Uuid, (&'static str, String)> {
    let auth = state
        .auth
        .read()
        .map_err(|_| ("internal", "auth state poisoned".to_string()))?;
    match auth.trust {
        Trust::Shared => Ok(Uuid::now_v7()),
        Trust::Credential => {
            if hello.token.is_empty() {
                return Err(("unauthorized", "proxy token required".to_string()));
            }
            let Some(record) = auth.find_proxy(&hello.token) else {
                return Err(("unauthorized", "invalid proxy token".to_string()));
            };
            if record.revoked {
                return Err(("token_revoked", "proxy token revoked".to_string()));
            }
            if record.machine_code != hello.machine_code {
                return Err((
                    "proxy_machine_mismatch",
                    "proxy token is bound to another machine code".to_string(),
                ));
            }
            Ok(record.id)
        }
    }
}

async fn write_loop(
    mut sink: SplitSink<WebSocket, Message>,
    mut rx: tokio::sync::mpsc::Receiver<Message>,
) {
    while let Some(message) = rx.recv().await {
        let sent =
            tokio::time::timeout(std::time::Duration::from_secs(10), sink.send(message)).await;
        if !matches!(sent, Ok(Ok(()))) {
            break;
        }
    }
    let _ = sink
        .send(Message::Close(Some(CloseFrame {
            code: 1000,
            reason: "hub closing proxy channel".into(),
        })))
        .await;
}

async fn send_error_and_close(sink: &mut SplitSink<WebSocket, Message>, code: &str, message: &str) {
    let frame = serde_json::json!({"t":"error","code":code,"message":message});
    let _ = sink.send(Message::Text(frame.to_string().into())).await;
    let _ = sink
        .send(Message::Close(Some(CloseFrame {
            code: 1008,
            reason: message.chars().take(100).collect::<String>().into(),
        })))
        .await;
}
