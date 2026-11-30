//! Low-priority background worker that recompresses closed segments with
//! the cold codec (Zstd) through `EventLogStore::compact_cold`. It processes
//! a small budget of segments per round so it never competes for IOPS with
//! the producers' hot path.

use super::traits::EventLogStore;
use std::sync::Arc;
use std::time::Duration;

pub fn spawn(store: Arc<dyn EventLogStore>, every: Duration, segments_per_round: usize) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            match store.compact_cold(segments_per_round.max(1)).await {
                Ok(0) => {}
                Ok(n) => tracing::debug!(segments = n, "cold compaction round finished"),
                Err(e) => tracing::error!(error = %e, "cold compaction failed"),
            }
        }
    });
}
