//! Periodic retention sweep: inbox TTL/caps, room history trimming, expired
//! files, and stale upload temp files.

use std::sync::Arc;

use crate::AppState;
use crate::util::now_ms;

const SWEEP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

pub async fn run(state: Arc<AppState>) {
    let mut ticker = tokio::time::interval(SWEEP_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = state.shutdown.cancelled() => return,
            _ = ticker.tick() => {
                let now = now_ms();
                let cfg = &state.cfg;
                match state
                    .store
                    .sweep(
                        now,
                        cfg.inbox_ttl.as_millis() as i64,
                        cfg.max_inbox_per_agent,
                        cfg.room_history_max,
                        cfg.file_ttl.as_millis() as i64,
                    )
                    .await
                {
                    Ok(stats)
                        if stats.inbox_removed > 0
                            || stats.rooms_trimmed > 0
                            || stats.files_removed > 0
                            || stats.orphan_blobs_removed > 0
                            || stats.tmp_removed > 0 =>
                    {
                        tracing::info!(?stats, "retention sweep");
                        state.store.audit("retention_sweep", serde_json::json!(stats)).await;
                    }
                    Ok(_) => {}
                    Err(err) => tracing::warn!(%err, "retention sweep failed"),
                }
                let cutoff = now.saturating_sub(cfg.send_result_ttl.as_millis() as i64);
                if let Err(err) = state.store.sweep_send_results(cutoff).await {
                    tracing::warn!(%err, "send result sweep failed");
                }
                // Prune persisted agent events older than 7 days.
                let event_cutoff = now.saturating_sub(7 * 24 * 60 * 60 * 1000);
                for entry in state.registry.online_agents() {
                    if let Err(err) = state.store.prune_events(entry.id, event_cutoff).await {
                        tracing::warn!(agent_id = %entry.id, %err, "event prune failed");
                    }
                }
            }
        }
    }
}
