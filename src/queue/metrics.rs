//! Queue metrics published through atomics (O(1) reads by the KEDA endpoint
//! without messaging the actor).
//!
//! `active_aggregates = |(non-empty sub-queues ∪ in_flight) \ quarantine|`.

use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default, Debug)]
pub struct QueueMetrics {
    pub active_aggregates: AtomicU64,
    pub in_flight: AtomicU64,
    pub quarantined: AtomicU64,
    pub draining: AtomicU64,
    /// Ready (not in-flight) messages, including those parked by a redrive.
    pub messages_ready: AtomicU64,
    pub consumers: AtomicU64,
    pub max_aggregate_depth: AtomicU64,
    pub dlq_pointers: AtomicU64,
    pub delivered_total: AtomicU64,
    pub acked_total: AtomicU64,
    pub dead_lettered_total: AtomicU64,
    /// Pointers received from the exchanges (publish rate into this queue).
    pub enqueued_total: AtomicU64,
    /// Deliveries flagged as redelivered.
    pub redelivered_total: AtomicU64,
    /// Pending events left in the log past the resident limit (included in
    /// `messages_ready`).
    pub paged_out: AtomicU64,
    /// Woken when the queue toggles between idle and active (KEDA push).
    pub changed: tokio::sync::Notify,
}

#[derive(Clone, Debug, Serialize, serde::Deserialize, PartialEq)]
pub struct QueueMetricsSnapshot {
    pub queue: String,
    pub active_aggregates: u64,
    pub in_flight: u64,
    pub quarantined: u64,
    pub draining: u64,
    pub messages_ready: u64,
    pub consumers: u64,
    pub max_aggregate_depth: u64,
    pub dlq_pointers: u64,
    pub delivered_total: u64,
    pub acked_total: u64,
    pub dead_lettered_total: u64,
    #[serde(default)]
    pub enqueued_total: u64,
    #[serde(default)]
    pub redelivered_total: u64,
    #[serde(default)]
    pub paged_out: u64,
}

impl QueueMetrics {
    pub fn snapshot(&self, queue: &str) -> QueueMetricsSnapshot {
        let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
        QueueMetricsSnapshot {
            queue: queue.to_string(),
            active_aggregates: l(&self.active_aggregates),
            in_flight: l(&self.in_flight),
            quarantined: l(&self.quarantined),
            draining: l(&self.draining),
            messages_ready: l(&self.messages_ready),
            consumers: l(&self.consumers),
            max_aggregate_depth: l(&self.max_aggregate_depth),
            dlq_pointers: l(&self.dlq_pointers),
            delivered_total: l(&self.delivered_total),
            acked_total: l(&self.acked_total),
            dead_lettered_total: l(&self.dead_lettered_total),
            enqueued_total: l(&self.enqueued_total),
            redelivered_total: l(&self.redelivered_total),
            paged_out: l(&self.paged_out),
        }
    }
}
