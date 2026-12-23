//! Per-connection authorization: a `BrokerApi` wrapping the node's broker
//! (or the Multi-Raft router) that checks every command against the
//! connected user's permissions before it reaches the core — the same rules
//! for AMQP 0-9-1, AMQP 1.0 and every deployment mode.

use super::Principal;
use crate::core::api::{BrokerApi, BrokerRef};
use crate::core::command::{CoreCommand, CoreReply, Delivery, LockToken};
use crate::core::error::CoreError;
use crate::queue::metrics::QueueMetricsSnapshot;
use crate::storage::traits::{EventLogStore, StorageError, StoredEvent};
use async_trait::async_trait;
use std::sync::Arc;

pub struct AuthorizedBroker {
    inner: BrokerRef,
    who: Arc<Principal>,
}

/// Wraps `inner` for `who` (unwrapped for the development superuser).
pub fn scope(inner: BrokerRef, who: Arc<Principal>) -> BrokerRef {
    if who.superuser {
        inner
    } else {
        Arc::new(AuthorizedBroker { inner, who })
    }
}

fn refused(who: &Principal, perm: &str, kind: &str, name: &str) -> CoreError {
    let name = if name.is_empty() { "amq.default" } else { name };
    CoreError::AccessRefused(format!(
        "{perm} access to {kind} '{name}' refused for user '{}'",
        who.name
    ))
}

impl AuthorizedBroker {
    fn check(&self, cmd: &CoreCommand) -> Result<(), CoreError> {
        let w = &self.who;
        let need = |ok: bool, perm: &str, kind: &str, name: &str| -> Result<(), CoreError> {
            if ok { Ok(()) } else { Err(refused(w, perm, kind, name)) }
        };
        match cmd {
            CoreCommand::DeclareExchange { spec, .. } => {
                need(w.can_configure(&spec.name), "configure", "exchange", &spec.name)
            }
            CoreCommand::DeleteExchange { name, .. } => need(w.can_configure(name), "configure", "exchange", name),
            CoreCommand::DeclareQueue { spec, .. } => {
                // Server-named queues are checked against the generated prefix.
                let name = if spec.name.is_empty() { "amq.gen-" } else { spec.name.as_str() };
                need(w.can_configure(name), "configure", "queue", name)
            }
            CoreCommand::DeleteQueue { name, .. } => need(w.can_configure(name), "configure", "queue", name),
            CoreCommand::PurgeQueue { name, .. } => need(w.can_read(name), "read", "queue", name),
            CoreCommand::Bind { queue, exchange, .. } | CoreCommand::Unbind { queue, exchange, .. } => {
                need(w.can_write(queue), "write", "queue", queue)?;
                need(w.can_read(exchange), "read", "exchange", exchange)
            }
            CoreCommand::Publish(r) => need(w.can_write(&r.exchange), "write", "exchange", &r.exchange),
            CoreCommand::Consume { queue, .. } => need(w.can_read(queue), "read", "queue", queue),
            CoreCommand::CommitTx(b) => {
                for r in &b.publishes {
                    need(w.can_write(&r.exchange), "write", "exchange", &r.exchange)?;
                }
                Ok(())
            }
            CoreCommand::Cancel { .. }
            | CoreCommand::ConsumerGone { .. }
            | CoreCommand::Ack { .. }
            | CoreCommand::Nack { .. }
            | CoreCommand::ConnectionClosed { .. } => Ok(()),
        }
    }
}

#[async_trait]
impl BrokerApi for AuthorizedBroker {
    async fn handle(&self, cmd: CoreCommand) -> Result<CoreReply, CoreError> {
        if let Err(e) = self.check(&cmd) {
            tracing::warn!(target: "audit", user = %self.who.name, error = %e, "AMQP operation refused");
            return Err(e);
        }
        self.inner.handle(cmd).await
    }

    // Settling deliveries needs no permission: only a consumer that was
    // authorized to read the queue holds lock tokens for it.
    fn ack(&self, queue: &str, token: LockToken) {
        self.inner.ack(queue, token)
    }

    fn nack(&self, queue: &str, token: LockToken, requeue: bool) {
        self.inner.nack(queue, token, requeue)
    }

    fn release(&self, queue: &str, token: LockToken) {
        self.inner.release(queue, token)
    }

    fn event_store(&self) -> Arc<dyn EventLogStore> {
        self.inner.event_store()
    }

    async fn queue_metrics(&self, queue: &str) -> Option<QueueMetricsSnapshot> {
        if self.who.can_read(queue) {
            self.inner.queue_metrics(queue).await
        } else {
            None
        }
    }

    async fn read_events(&self, deliveries: &[Delivery]) -> Vec<Result<Option<StoredEvent>, StorageError>> {
        self.inner.read_events(deliveries).await
    }
}
