//! Liveness sweeper.
//!
//! Clients keep their connection alive by sending `{"t":"ping"}` frames (the
//! hub answers with `pong`). The hub drops any connection that has been silent
//! for longer than `heartbeat.timeout_ms`. The sweep interval is a server-side
//! implementation detail; it is not a signal sent to clients.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::AppState;
use crate::net::connection;
use crate::util::now_ms;

pub async fn run(state: Arc<AppState>) {
    let sweep_every = state
        .cfg
        .heartbeat_interval
        .min(Duration::from_secs(5))
        .min(state.cfg.heartbeat_timeout / 2);
    let timeout_ms = state.cfg.heartbeat_timeout.as_millis() as i64;
    let mut ticker = tokio::time::interval(sweep_every);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = state.shutdown.cancelled() => return,
            _ = ticker.tick() => {
                let now = now_ms();
                let evicted = state.registry.sweep(now, timeout_ms);
                for entry in evicted {
                    if entry.cleaned.load(Ordering::SeqCst) {
                        // The connection task already tore down and broadcast
                        // presence for this agent.
                        continue;
                    }
                    tracing::info!(agent = %entry.address, "evicted silent connection");
                    state
                        .store
                        .audit(
                            "heartbeat_timeout",
                            serde_json::json!({
                                "agent_id": entry.id,
                                "address": entry.address,
                            }),
                        )
                        .await;
                    // The connection task may also be racing to clean up; the
                    // `cleaned` flag and conn_id guard make this idempotent and
                    // keep a newer takeover's state intact.
                    connection::cleanup(&state, &entry).await;
                }
            }
        }
    }
}
