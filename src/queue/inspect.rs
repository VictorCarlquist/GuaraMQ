//! Read-only snapshots of a queue's internal state for the admin dashboard.
//!
//! Inspecting never mutates the queue: no delivery, no requeue, no
//! redelivered flag — unlike AMQP `basic.get`, which is the only window a
//! classic broker offers into a queue (and always at its head).

use serde::{Deserialize, Serialize};

/// Per-aggregate sub-queue (the unit of ordering).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AggregateView {
    pub aggregate_id: String,
    /// Pending events (including the one in flight and parked ones).
    pub depth: u64,
    pub head_exchange: Option<String>,
    pub head_offset: Option<u64>,
    pub head_version: Option<u64>,
    /// `active`, `quarantined` or `draining_dlq`.
    pub state: String,
    pub in_flight: bool,
    pub parked: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InFlightView {
    pub aggregate_id: String,
    pub exchange: String,
    pub offset: u64,
    /// Fencing token sent in `x-lock-epoch`.
    pub token: u64,
    pub leader_epoch: u64,
    pub consumer_id: u64,
    pub consumer_tag: Option<String>,
    pub connection_id: Option<u64>,
    pub age_ms: u64,
    pub expires_in_ms: u64,
    pub retry_count: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConsumerView {
    pub consumer_id: u64,
    pub consumer_tag: String,
    pub connection_id: u64,
    pub prefetch: u16,
    pub in_flight: u64,
    pub active: bool,
    pub blocked: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DlqView {
    pub aggregate_id: String,
    pub exchange: String,
    pub offset: u64,
    pub version: u64,
    pub reason: String,
    pub retry_count: u32,
    pub copied: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RetryView {
    pub exchange: String,
    pub offset: u64,
    pub count: u32,
}

/// Backlog of the queue per source exchange log.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExchangeBacklog {
    pub exchange: String,
    pub pending: u64,
    pub oldest_pending_offset: Option<u64>,
    /// Highest offset this queue has received from the exchange.
    pub high_seen: u64,
    pub checkpoint: u64,
    /// Pending events left in the log past the resident limit (included
    /// in `pending`).
    #[serde(default)]
    pub paged_out: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueueInspection {
    pub queue: String,
    pub pending: u64,
    pub in_flight_count: u64,
    pub aggregates_with_work: u64,
    pub quarantined_count: u64,
    pub dlq_count: u64,
    /// Sub-queues, deepest first (hot keys), capped by the request limit.
    pub aggregates: Vec<AggregateView>,
    pub in_flight: Vec<InFlightView>,
    pub consumers: Vec<ConsumerView>,
    pub dlq: Vec<DlqView>,
    pub retries: Vec<RetryView>,
    pub backlog: Vec<ExchangeBacklog>,
    pub config: QueueConfigView,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueueConfigView {
    pub max_retries: u32,
    pub ack_timeout_ms: u64,
    pub dispatch_mode: String,
}

/// One pending pointer, in queue order (per aggregate, oldest first).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PendingView {
    pub exchange: String,
    pub offset: u64,
    pub aggregate_id: String,
    pub version: u64,
    pub retry_count: u32,
    pub redelivered: bool,
    pub from_dlq: bool,
    /// Position inside its aggregate's sub-queue (0 = next to deliver).
    pub position: u64,
    pub in_flight: bool,
    pub parked: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PendingPage {
    pub total: u64,
    pub entries: Vec<PendingView>,
}
