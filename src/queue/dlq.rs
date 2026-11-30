//! Dead Letter Queue: policies, reasons and the *worker* that copies stuck
//! events to the `x-dead-letter-exchange` (in order, one at a time).
//!
//! Dead-lettering never deletes the event from the `EventLogStore`: the queue
//! keeps the pointer (for redrive) and, if a DLX is configured, a routed copy
//! is published with diagnostic headers.

use super::{QueueMsg, QueueSender};
use crate::core::command::PublishRequest;
use crate::core::message::control;
use crate::core::value::FieldValue;
use crate::exchange::ExchangeMsg;
use crate::storage::traits::EventLogStore;
use bytes::Bytes;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, oneshot};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DlqPolicy {
    /// Persistent aggregate quarantine: the failed event and all following
    /// ones (including future ones) go to the DLQ, in order.
    CascadeAggregate,
    /// Moves only the failed event and continues with the next one.
    MessageOnly,
}

impl DlqPolicy {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "cascade-aggregate" => Some(Self::CascadeAggregate),
            "message-only" => Some(Self::MessageOnly),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeadLetterReason {
    MaxRetriesExceeded,
    RejectedNoRequeue,
    AckTimeout,
    PrecedingEventDeadLettered,
}

impl DeadLetterReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::MaxRetriesExceeded => "max_retries_exceeded",
            Self::RejectedNoRequeue => "rejected_no_requeue",
            Self::AckTimeout => "ack_timeout",
            Self::PrecedingEventDeadLettered => "preceding_event_dead_lettered",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct DeadLetterJob {
    pub queue: String,
    pub exchange: String,
    pub offset: u64,
    pub aggregate_id: String,
    pub version: u64,
    pub reason: String,
    pub retry_count: u32,
    pub dead_letter_exchange: String,
    pub dead_letter_routing_key: Option<String>,
}

/// Resolves an `ExchangeActor` channel by name.
/// Resolves the `ExchangeActor` channel for `(exchange, aggregate_id)`; the
/// aggregate selects the partition of partitioned exchanges.
pub type ExchangeResolver =
    Arc<dyn Fn(&str, Option<&str>) -> Option<mpsc::Sender<ExchangeMsg>> + Send + Sync>;

/// Sequential worker (keeps the `v1 -> v2 -> v3` order in the DLQ).
pub async fn run_worker(
    mut rx: mpsc::UnboundedReceiver<DeadLetterJob>,
    store: Arc<dyn EventLogStore>,
    resolver: ExchangeResolver,
    back: QueueSender,
) {
    while let Some(job) = rx.recv().await {
        let ok = match publish_copy(&job, &*store, &resolver).await {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!(
                    queue = %job.queue,
                    dlx = %job.dead_letter_exchange,
                    offset = job.offset,
                    error = %e,
                    "falha ao copiar evento para a dead-letter exchange (ponteiro preservado; nova tentativa no próximo boot)"
                );
                false
            }
        };
        if back
            .send(QueueMsg::DeadLetterDone {
                exchange: job.exchange,
                offset: job.offset,
                ok,
            })
            .is_err()
        {
            break;
        }
    }
}

async fn publish_copy(
    job: &DeadLetterJob,
    store: &dyn EventLogStore,
    resolver: &ExchangeResolver,
) -> Result<(), String> {
    let ev = store
        .read_from(&job.exchange, job.offset, 1)
        .await
        .map_err(|e| e.to_string())?
        .into_iter()
        .find(|e| e.global_offset == job.offset)
        .ok_or_else(|| format!("evento {} não encontrado em {}", job.offset, job.exchange))?;
    let mut properties = ev.properties.clone();
    let h = &mut properties.headers;
    let lane = super::is_lane_key(&job.aggregate_id);
    if !lane {
        h.insert(
            control::AGGREGATE_ID.into(),
            FieldValue::str(&job.aggregate_id),
        );
        h.insert(
            control::EVENT_VERSION.into(),
            FieldValue::I64(job.version as i64),
        );
    }
    h.insert(
        control::GLOBAL_OFFSET.into(),
        FieldValue::I64(job.offset as i64),
    );
    h.insert(control::ORIGINAL_QUEUE.into(), FieldValue::str(&job.queue));
    h.insert(
        control::ORIGINAL_EXCHANGE.into(),
        FieldValue::str(crate::core::broker::logical_name(&job.exchange)),
    );
    h.insert(control::DLQ_REASON.into(), FieldValue::str(&job.reason));
    h.insert(
        control::RETRY_COUNT.into(),
        FieldValue::I64(job.retry_count as i64),
    );
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    h.insert(control::FAILED_AT.into(), FieldValue::Timestamp(now));
    let req = PublishRequest {
        exchange: job.dead_letter_exchange.clone(),
        routing_key: job
            .dead_letter_routing_key
            .clone()
            .unwrap_or_else(|| ev.routing_key.clone()),
        mandatory: false,
        properties,
        payload: Bytes::from(ev.payload),
        aggregate_id: (!lane).then(|| job.aggregate_id.clone()),
        expected_version: None,
        message_id: ev.message_id.clone(),
        dead_letter_copy_version: Some(job.version),
    };
    let tx = resolver(
        &job.dead_letter_exchange,
        (!lane).then_some(job.aggregate_id.as_str()),
    )
    .ok_or_else(|| {
        format!(
            "dead-letter exchange '{}' não existe",
            job.dead_letter_exchange
        )
    })?;
    let (reply, rx) = oneshot::channel();
    tx.send(ExchangeMsg::Publish { req, reply })
        .await
        .map_err(|_| "dead-letter exchange encerrada".to_string())?;
    rx.await
        .map_err(|_| "dead-letter exchange não respondeu".to_string())?
        .map(|_| ())
        .map_err(|e| e.to_string())
}
