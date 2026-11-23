//! WebSocket plumbing: upgrade handler, outbound item type, writer task.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::response::Response;
use futures_util::SinkExt;
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::AppState;
use crate::net::connection;
use crate::protocol::WireFrame;
use crate::store::Store;

/// A single item on a connection's outbound queue.
pub enum Outbound {
    /// A protocol frame encoded for this connection's negotiated codec.
    Frame {
        wire: WireFrame,
        /// `(recipient, message_id)` for ephemeral direct messages: the
        /// message row is deleted after a write attempt.
        drop_after: Option<(Uuid, Uuid)>,
        /// Close the connection after this frame has been written.
        close_after: bool,
        /// Bytes reserved from the connection's outbound budget. Released when
        /// the frame is dropped after the write.
        permit: Option<OwnedSemaphorePermit>,
    },
    /// A raw WebSocket control frame (e.g. a Pong).
    Control(Message),
}

impl Outbound {
    /// A closing frame deliberately bypasses the byte budget: fatal errors must
    /// be written before the socket goes away.
    pub fn closing_frame(wire: WireFrame) -> Self {
        Outbound::Frame {
            wire,
            drop_after: None,
            close_after: true,
            permit: None,
        }
    }
}

pub async fn ws_handler(ws: WebSocketUpgrade, State(state): State<Arc<AppState>>) -> Response {
    let permit = match state.connections.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            return crate::http::service_unavailable("connection limit reached");
        }
    };
    // Allow one byte beyond the limit so the hub can emit `too_large` before
    // the transport-level limit kills the connection.
    let limit = state.cfg.max_message_bytes.saturating_add(1);
    ws.max_message_size(limit)
        .max_frame_size(limit)
        .on_upgrade(move |socket| connection::run(socket, state, permit))
}

fn wire_to_message(wire: WireFrame) -> Option<Message> {
    if wire.text {
        match String::from_utf8(wire.data) {
            Ok(text) => Some(Message::Text(text.into())),
            Err(err) => {
                tracing::error!(%err, "encoded JSON frame was not valid UTF-8");
                None
            }
        }
    } else {
        Some(Message::Binary(wire.data.into()))
    }
}

/// Upper bound for any single socket write, including the final Close.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// Consumes the outbound queue and writes frames to the socket. A slow client
/// fills its queue/budget, gets evicted by the registry, and the cancellation
/// token closes the socket here. Every write is bounded in time so a peer with
/// a zero receive window cannot pin the writer forever.
pub async fn writer<S>(
    mut sink: S,
    mut rx: mpsc::Receiver<Outbound>,
    cancel: CancellationToken,
    store: Arc<Store>,
) where
    S: futures_util::Sink<Message> + Unpin + Send + 'static,
{
    loop {
        tokio::select! {
            // Prefer queued frames so a closing error or a final ack is
            // written before cancellation tears the socket down.
            biased;
            item = rx.recv() => {
                match item {
                    Some(Outbound::Control(message)) => {
                        match tokio::time::timeout(WRITE_TIMEOUT, sink.send(message)).await {
                            Ok(Ok(())) => {}
                            Ok(Err(_)) => {
                                cancel.cancel();
                                break;
                            }
                            Err(_) => {
                                tracing::warn!("websocket control write timed out; closing");
                                cancel.cancel();
                                break;
                            }
                        }
                    }
                    Some(Outbound::Frame { wire, drop_after, close_after, permit }) => {
                        let Some(message) = wire_to_message(wire) else {
                            continue;
                        };
                        let sent = tokio::time::timeout(WRITE_TIMEOUT, sink.send(message)).await;
                        // Release the byte budget as soon as the write attempt ends.
                        drop(permit);
                        let written = match sent {
                            Ok(Ok(())) => true,
                            Ok(Err(_)) => false,
                            Err(_) => {
                                tracing::warn!("websocket frame write timed out; closing");
                                false
                            }
                        };
                        if let Some((recipient, message_id)) = drop_after {
                            let store = store.clone();
                            tokio::spawn(async move {
                                if let Err(err) = store.delete_ephemeral(recipient, message_id).await {
                                    tracing::warn!(%err, "failed to delete ephemeral message");
                                }
                            });
                        }
                        if !written {
                            cancel.cancel();
                            break;
                        }
                        if close_after {
                            break;
                        }
                    }
                    None => break,
                }
            }
            _ = cancel.cancelled() => break,
        }
    }

    match tokio::time::timeout(WRITE_TIMEOUT, sink.send(Message::Close(None))).await {
        Ok(Ok(())) => {}
        _ => {
            cancel.cancel();
            return;
        }
    }
    if !matches!(
        tokio::time::timeout(WRITE_TIMEOUT, sink.close()).await,
        Ok(Ok(()))
    ) {
        cancel.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use tokio::sync::Semaphore;

    /// A sink that never accepts data, simulating a peer with a zero window.
    struct NeverSink;

    impl futures_util::Sink<Message> for NeverSink {
        type Error = std::io::Error;

        fn poll_ready(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }

        fn start_send(self: Pin<&mut Self>, _item: Message) -> Result<(), Self::Error> {
            Ok(())
        }

        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }

        fn poll_close(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
    }

    #[tokio::test(start_paused = true)]
    async fn writer_times_out_on_stalled_sink() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = Arc::new(Store::open(dir.path().to_path_buf()).await.expect("store"));
        let (tx, rx) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        let budget = Arc::new(Semaphore::new(1));
        let permit = budget.clone().try_acquire_owned().expect("permit");

        tx.send(Outbound::Frame {
            wire: WireFrame {
                text: true,
                data: b"{}".to_vec(),
            },
            drop_after: None,
            close_after: false,
            permit: Some(permit),
        })
        .await
        .expect("queue frame");

        let handle = tokio::spawn(writer(NeverSink, rx, cancel.clone(), store));
        let joined = tokio::time::timeout(Duration::from_secs(120), handle).await;
        assert!(
            joined.is_ok(),
            "writer must terminate after a stalled write"
        );
        assert!(
            cancel.is_cancelled(),
            "writer must trigger the connection cleanup path"
        );
        assert_eq!(
            budget.available_permits(),
            1,
            "frame permits must be released on timeout"
        );
    }
}
