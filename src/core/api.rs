//! The broker surface the protocol adapters depend on: a local [`Broker`]
//! (single node / single Raft group) or the Multi-Raft router, which sends
//! each command to the broker of the group owning the entity.

use super::broker::Broker;
use super::command::{CoreCommand, CoreReply, Delivery, LockToken, OutboundEvent};
use super::error::CoreError;
use crate::queue::metrics::QueueMetricsSnapshot;
use crate::storage::traits::{EventLogStore, StorageError, StoredEvent};
use async_trait::async_trait;
use futures::future::BoxFuture;
use std::sync::Arc;
use std::time::Duration;

#[async_trait]
pub trait BrokerApi: Send + Sync + 'static {
    async fn handle(&self, cmd: CoreCommand) -> Result<CoreReply, CoreError>;
    fn ack(&self, queue: &str, token: LockToken);
    fn nack(&self, queue: &str, token: LockToken, requeue: bool);
    fn release(&self, queue: &str, token: LockToken);
    /// Where sessions read delivered events from (payloads are never
    /// copied into queues).
    fn event_store(&self) -> Arc<dyn EventLogStore>;
    async fn queue_metrics(&self, queue: &str) -> Option<QueueMetricsSnapshot>;

    /// The events `deliveries` point to (read when they are sent to the
    /// client): one result per delivery, in order. May answer only the first
    /// ones, at least one; the caller asks again for the rest.
    async fn read_events(&self, deliveries: &[Delivery]) -> Vec<Result<Option<StoredEvent>, StorageError>> {
        let Some(first) = deliveries.first() else {
            return Vec::new();
        };
        let offsets: Vec<u64> = deliveries
            .iter()
            .take_while(|d| d.exchange == first.exchange)
            .map(|d| d.global_offset)
            .collect();
        self.event_store().read_many(&first.exchange, &offsets).await
    }
}

/// Deliveries a session takes from its queue, and reads, at a time.
pub const DELIVERY_BATCH: usize = 64;

/// Takes the deliveries at the front of `pending`, up to the first other
/// event (their order matters: a cancel follows the deliveries before it).
pub fn take_deliveries(pending: &mut Vec<OutboundEvent>) -> Vec<Delivery> {
    let n = pending.iter().take_while(|e| matches!(e, OutboundEvent::Deliver(_))).count();
    pending
        .drain(..n)
        .filter_map(|e| match e {
            OutboundEvent::Deliver(d) => Some(d),
            _ => None,
        })
        .collect()
}

pub type BrokerRef = Arc<dyn BrokerApi>;

/// Wait before a delivery whose event cannot be read goes back to its queue.
const UNAVAILABLE_RETRY: Duration = Duration::from_secs(2);

/// A delivery and the result of reading its event.
pub type ReadDelivery = (Delivery, Result<Option<StoredEvent>, StorageError>);

/// Reads the events of `batch`. Returns what was read and the deliveries
/// still to be read. Those whose event cannot be read *now* (S3 is down) or
/// was just deleted by retention are in neither: they go back to their queue
/// in a moment, without counting an attempt, since the message has nothing
/// wrong. By then the queue knows about the deletion and drops the pointer.
pub async fn read_deliveries(broker: &BrokerRef, batch: Vec<Delivery>) -> (Vec<ReadDelivery>, Vec<Delivery>) {
    let events = broker.read_events(&batch).await;
    let mut batch = batch.into_iter();
    let mut out = Vec::with_capacity(events.len());
    for (event, d) in events.into_iter().zip(batch.by_ref()) {
        if let Err(StorageError::Unavailable(e)) = &event {
            tracing::warn!(queue = %d.queue, exchange = %d.exchange, offset = d.global_offset, error = %e, "event unavailable: delivery postponed");
            let rest: Vec<Delivery> = std::iter::once(d).chain(batch).collect();
            tokio::spawn(release_later(broker.clone(), rest));
            return (out, Vec::new());
        }
        if matches!(event, Ok(None))
            && broker.event_store().log_start(&d.exchange).await.is_ok_and(|start| d.global_offset < start)
        {
            tokio::spawn(release_later(broker.clone(), vec![d]));
            continue;
        }
        out.push((d, event));
    }
    (out, batch.collect())
}

/// The read of the deliveries a session is about to send. The session polls
/// it next to its socket: reading from S3 can take many seconds, and
/// heartbeats and acks must not wait for it.
#[derive(Default)]
pub struct DeliveryReader {
    reading: Option<BoxFuture<'static, (Vec<ReadDelivery>, Vec<Delivery>)>>,
}

impl DeliveryReader {
    pub fn is_reading(&self) -> bool {
        self.reading.is_some()
    }

    /// Starts reading `batch`; the previous read must have ended.
    pub fn start(&mut self, broker: &BrokerRef, batch: Vec<Delivery>) {
        debug_assert!(!self.is_reading());
        let broker = broker.clone();
        self.reading = Some(Box::pin(async move { read_deliveries(&broker, batch).await }));
    }

    /// The result of the read in progress (see [`read_deliveries`]); pending
    /// forever if there is none. Cancel safe: the read goes on where it was.
    pub async fn finished(&mut self) -> (Vec<ReadDelivery>, Vec<Delivery>) {
        let Some(read) = self.reading.as_mut() else {
            return std::future::pending().await;
        };
        let out = read.await;
        self.reading = None;
        out
    }
}

async fn release_later(broker: BrokerRef, batch: Vec<Delivery>) {
    tokio::time::sleep(UNAVAILABLE_RETRY).await;
    for d in batch {
        broker.release(&d.queue, d.token);
    }
}

#[async_trait]
impl BrokerApi for Broker {
    async fn handle(&self, cmd: CoreCommand) -> Result<CoreReply, CoreError> {
        Broker::handle(self, cmd).await
    }

    fn ack(&self, queue: &str, token: LockToken) {
        Broker::ack(self, queue, token)
    }

    fn nack(&self, queue: &str, token: LockToken, requeue: bool) {
        Broker::nack(self, queue, token, requeue)
    }

    fn release(&self, queue: &str, token: LockToken) {
        Broker::release(self, queue, token)
    }

    fn event_store(&self) -> Arc<dyn EventLogStore> {
        Broker::event_store(self)
    }

    async fn queue_metrics(&self, queue: &str) -> Option<QueueMetricsSnapshot> {
        Broker::queue_metrics(self, queue)
    }
}
