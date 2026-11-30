//! The broker surface the protocol adapters depend on: a local [`Broker`]
//! (single node / single Raft group) or the Multi-Raft router, which sends
//! each command to the broker of the group owning the entity.

use super::broker::Broker;
use super::command::{CoreCommand, CoreReply, Delivery, LockToken};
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

    /// The event a delivery points to (read when it is sent to the client).
    async fn read_event(&self, d: &Delivery) -> Result<Option<StoredEvent>, StorageError> {
        Ok(self
            .event_store()
            .read_from(&d.exchange, d.global_offset, 1)
            .await?
            .into_iter()
            .find(|e| e.global_offset == d.global_offset))
    }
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
