//! The broker surface the protocol adapters depend on: a local [`Broker`]
//! (single node / single Raft group) or the Multi-Raft router, which sends
//! each command to the broker of the group owning the entity.

use super::broker::Broker;
use super::command::{CoreCommand, CoreReply, Delivery, LockToken, OutboundEvent};
use super::error::CoreError;
use crate::queue::metrics::QueueMetricsSnapshot;
use crate::storage::traits::{EventLogStore, StorageError, StoredEvent};
use async_trait::async_trait;
use std::sync::Arc;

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
