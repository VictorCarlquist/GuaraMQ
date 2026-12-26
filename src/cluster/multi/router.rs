//! Multi-Raft router: the `BrokerApi` protocol sessions talk to on every
//! node. Each command goes to the broker of the Raft group owning its
//! entity — in-process when this node leads that group, otherwise over the
//! bus to the current leader — with retries while a group elects a leader.
//!
//! Consumers are interposed: the router owns the channel the group broker
//! delivers into and forwards to the session. When the serving broker is
//! fenced (leadership lost) or the bus to it drops, the router subscribes
//! again on the new leader with the same consumer tag — the client never
//! sees the failover; unacked deliveries of the old leader are redelivered
//! by the new one (at-least-once, fencing token in `x-lock-epoch`).

use super::bus::{
    AdminOp, AdminResult, BusClient, BusMsg, BusReq, WireCommand, WireConsumer, WirePublish, WireReply,
};
use super::cache::EventCache;
use super::placement::{GroupId, Placement};
use crate::cluster::raft_node::{GuaraRaft, NodeId};
use crate::cluster::raft_storage::LocalStores;
use crate::core::api::BrokerApi;
use crate::core::broker::Broker;
use crate::core::command::{
    ConnectionId, ConsumerId, ConsumerSpec, CoreCommand, CoreReply, Delivery, LockToken,
    OutboundEvent, PublishReceipt,
};
use crate::core::error::CoreError;
use crate::core::value::arg_string;
use crate::queue::metrics::QueueMetricsSnapshot;
use crate::storage::traits::{
    AppendReceipt, EventLogStore, ExchangeStorageOptions, NewEvent, StorageError, StoredEvent,
};
use async_trait::async_trait;
use openraft::async_runtime::WatchReceiver;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

/// One Raft group as seen by this node.
pub struct GroupSlot {
    pub id: GroupId,
    /// This node.
    pub me: NodeId,
    /// Group directory (`groups/<g>`), where the resync marker goes.
    pub dir: std::path::PathBuf,
    /// Leader reported by peers while this node is not a member of the
    /// group (partial replicas).
    pub hint: RwLock<Option<NodeId>>,
    pub raft: GuaraRaft,
    /// This node's replica of the group's state (applied entries).
    pub local: LocalStores,
    /// The group's broker while this node leads it.
    pub broker: RwLock<Option<Broker>>,
}

impl GroupSlot {
    pub fn leader_broker(&self) -> Option<Broker> {
        self.broker
            .read()
            .unwrap()
            .clone()
            .filter(|b| !b.is_fenced())
    }

    /// Whether this node replicates the group (voter or learner).
    pub fn is_member(&self) -> bool {
        self.raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .get_node(&self.me)
            .is_some()
    }

    pub fn current_leader(&self) -> Option<NodeId> {
        let m = self.raft.metrics().borrow_watched().clone();
        if m.membership_config.membership().get_node(&self.me).is_some() {
            m.current_leader
        } else {
            *self.hint.read().unwrap()
        }
    }
}

enum Target {
    Local(Broker),
    Remote(NodeId),
}

/// Where a consumer is currently registered.
#[derive(Clone)]
enum Registration {
    Local { consumer_id: ConsumerId },
    Remote { node: NodeId, consumer_id: ConsumerId, sub: u64 },
}

struct Sub {
    group: GroupId,
    queue: String,
    template: ConsumerSpec,
    current: Mutex<Option<Registration>>,
    cancelled: AtomicBool,
}

pub struct Router {
    me: NodeId,
    pub placement: Placement,
    pub slots: Vec<Arc<GroupSlot>>,
    bus: Arc<BusClient>,
    pub cache: Arc<EventCache>,
    subs: Mutex<HashMap<ConsumerId, Arc<Sub>>>,
    next_consumer: AtomicU64,
    /// Groups each AMQP connection touched (for `ConnectionClosed`).
    conn_groups: Mutex<HashMap<ConnectionId, HashSet<GroupId>>>,
    /// How long a command waits for a group to have a leader.
    leader_wait: Duration,
    store: Arc<RoutedStore>,
    pub stats: RouterStats,
}

#[derive(Default)]
pub struct RouterStats {
    pub forwarded: AtomicU64,
    pub local: AtomicU64,
    pub retries: AtomicU64,
    pub resubscribed: AtomicU64,
    pub replica_waits: AtomicU64,
}

impl Router {
    pub fn new(
        me: NodeId,
        placement: Placement,
        slots: Vec<Arc<GroupSlot>>,
        bus: Arc<BusClient>,
        cache: Arc<EventCache>,
        leader_wait: Duration,
    ) -> Arc<Self> {
        let store = Arc::new(RoutedStore {
            placement,
            slots: slots.clone(),
        });
        Arc::new(Self {
            me,
            placement,
            slots,
            bus,
            cache,
            subs: Default::default(),
            next_consumer: AtomicU64::new(1),
            conn_groups: Default::default(),
            leader_wait,
            store,
            stats: RouterStats::default(),
        })
    }

    fn slot(&self, g: GroupId) -> &Arc<GroupSlot> {
        &self.slots[g as usize]
    }

    /// The broker serving group `g`, waiting (bounded) for an election.
    /// Metrics of `queue` from the leader of its group: `Ok(None)` when the
    /// queue does not exist, `Err` while its group has no reachable leader.
    pub async fn queue_metrics_checked(&self, queue: &str) -> Result<Option<QueueMetricsSnapshot>, CoreError> {
        let g = self.placement.group_of(queue);
        match self.target(g).await? {
            Target::Local(b) => Ok(b.queue_metrics(queue)),
            Target::Remote(node) => {
                let id = self.bus.next_id();
                match self
                    .bus
                    .request(node, id, BusReq::Metrics { id, group: g, queue: queue.into() })
                    .await
                {
                    // A node answers `None` for an unknown queue and also
                    // when it no longer leads the group: only the former
                    // is "not found".
                    Ok(BusMsg::Metrics { metrics: None, .. }) if self.slot(g).current_leader() != Some(node) => {
                        Err(CoreError::NotLeader(format!("raft group {g}: leader changed")))
                    }
                    Ok(BusMsg::Metrics { metrics, .. }) => Ok(metrics),
                    _ => Err(CoreError::NotLeader(format!("raft group {g}: leader unreachable"))),
                }
            }
        }
    }

    /// Live metrics of `queue` when this node leads its group (updated in
    /// place, with a change notification).
    pub fn local_queue_metrics(&self, queue: &str) -> Option<Arc<crate::queue::metrics::QueueMetrics>> {
        self.slot(self.placement.group_of(queue)).leader_broker()?.queue_metrics_handle(queue)
    }

    async fn target(&self, g: GroupId) -> Result<Target, CoreError> {
        let deadline = Instant::now() + self.leader_wait;
        loop {
            let slot = self.slot(g);
            if let Some(b) = slot.leader_broker() {
                return Ok(Target::Local(b));
            }
            match slot.current_leader() {
                Some(l) if l != self.me => return Ok(Target::Remote(l)),
                _ => {}
            }
            if Instant::now() >= deadline {
                return Err(CoreError::NotLeader(format!(
                    "raft group {g} has no leader available"
                )));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    fn remember(&self, conn: ConnectionId, g: GroupId) {
        self.conn_groups
            .lock()
            .unwrap()
            .entry(conn)
            .or_default()
            .insert(g);
    }

    /// Group of a command, rejecting operations that would cross groups.
    fn group_for(&self, cmd: &CoreCommand) -> Result<GroupId, CoreError> {
        let p = &self.placement;
        Ok(match cmd {
            CoreCommand::DeclareExchange { spec, .. } => p.group_of(&spec.name),
            CoreCommand::DeleteExchange { name, .. } => p.group_of(name),
            CoreCommand::DeclareQueue { spec, .. } => {
                let g = p.group_of(&spec.name);
                if let Ok(Some(dlx)) = arg_string(&spec.arguments, "x-dead-letter-exchange")
                    && !dlx.is_empty()
                    && p.group_of(&dlx) != g
                {
                    return Err(CoreError::PreconditionFailed(format!(
                        "a fila '{}' e a dead-letter exchange '{dlx}' ficariam em grupos Raft diferentes; \
                         use a mesma hash tag {{...}} nos dois nomes",
                        spec.name
                    )));
                }
                g
            }
            CoreCommand::DeleteQueue { name, .. } | CoreCommand::PurgeQueue { name, .. } => {
                p.group_of(name)
            }
            CoreCommand::Bind { queue, exchange, .. } | CoreCommand::Unbind { queue, exchange, .. } => {
                let (gq, ge) = (p.group_of(queue), p.group_of(exchange));
                if !exchange.is_empty() && gq != ge {
                    return Err(CoreError::PreconditionFailed(format!(
                        "binding entre grupos Raft diferentes (fila '{queue}' no grupo {gq}, exchange '{exchange}' no grupo {ge}); \
                         use a mesma hash tag {{...}} nos dois nomes"
                    )));
                }
                gq
            }
            // The default exchange routes by queue name.
            CoreCommand::Publish(r) if r.exchange.is_empty() => p.group_of(&r.routing_key),
            CoreCommand::Publish(r) => p.group_of(&r.exchange),
            CoreCommand::Consume { queue, .. }
            | CoreCommand::Cancel { queue, .. }
            | CoreCommand::ConsumerGone { queue, .. }
            | CoreCommand::Ack { queue, .. }
            | CoreCommand::Nack { queue, .. } => p.group_of(queue),
            CoreCommand::ConnectionClosed { .. } => 0,
            CoreCommand::CommitTx(b) => {
                let mut groups: std::collections::BTreeSet<GroupId> = b
                    .publishes
                    .iter()
                    .map(|r| p.group_of(if r.exchange.is_empty() { &r.routing_key } else { &r.exchange }))
                    .collect();
                groups.extend(b.acks.iter().map(|(q, _)| p.group_of(q)));
                if groups.len() > 1 {
                    return Err(CoreError::PreconditionFailed(format!(
                        "a transação envolve grupos Raft diferentes ({groups:?}); \
                         use a mesma hash tag {{...}} nas exchanges e filas da transação"
                    )));
                }
                groups.into_iter().next().unwrap_or(0)
            }
        })
    }

    /// Runs a channel-free command on the group's broker, retrying while
    /// leadership moves.
    async fn run(&self, g: GroupId, cmd: WireCommand) -> Result<CoreReply, CoreError> {
        let deadline = Instant::now() + self.leader_wait;
        loop {
            let result = match self.target(g).await? {
                Target::Local(b) => {
                    self.stats.local.fetch_add(1, Ordering::Relaxed);
                    b.handle(cmd.clone().into_core()).await
                }
                Target::Remote(node) => {
                    self.stats.forwarded.fetch_add(1, Ordering::Relaxed);
                    let id = self.bus.next_id();
                    match self
                        .bus
                        .request(node, id, BusReq::Command { id, group: g, cmd: cmd.clone() })
                        .await
                    {
                        Ok(BusMsg::Reply { result, .. }) => result.map(WireReply::into_core),
                        Ok(_) => Err(CoreError::Internal("unexpected bus reply".into())),
                        Err(e) => Err(e),
                    }
                }
            };
            match result {
                Err(CoreError::NotLeader(_)) if Instant::now() < deadline => {
                    self.stats.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                other => return other,
            }
        }
    }

    async fn publish(
        &self,
        g: GroupId,
        req: crate::core::command::PublishRequest,
    ) -> Result<CoreReply, CoreError> {
        match self.target(g).await? {
            Target::Local(b) => {
                self.stats.local.fetch_add(1, Ordering::Relaxed);
                b.handle(CoreCommand::Publish(req)).await
            }
            Target::Remote(node) => {
                self.stats.forwarded.fetch_add(1, Ordering::Relaxed);
                // The confirm resolves when the remote leader has committed
                // (quorum) — or fails with NotLeader, and the producer
                // retries with its x-message-id.
                let (tx, rx) = oneshot::channel::<Result<PublishReceipt, CoreError>>();
                let bus = self.bus.clone();
                let id = bus.next_id();
                let wire = WirePublish::from_core(&req);
                tokio::spawn(async move {
                    let r = match bus
                        .request(node, id, BusReq::Publish { id, group: g, req: wire })
                        .await
                    {
                        Ok(BusMsg::PublishResult { result, .. }) => result,
                        Ok(_) => Err(CoreError::Internal("unexpected bus reply".into())),
                        Err(e) => Err(e),
                    };
                    let _ = tx.send(r);
                });
                Ok(CoreReply::PublishPending(rx))
            }
        }
    }

    /// Registers `sub` on the group's current leader; returns the channel
    /// its deliveries arrive on and the consumer tag.
    async fn register(&self, sub: &Arc<Sub>) -> Result<(mpsc::Receiver<OutboundEvent>, String), CoreError> {
        let deadline = Instant::now() + self.leader_wait;
        loop {
            let (tx, rx) = mpsc::channel::<OutboundEvent>(256);
            let mut spec = sub.template.clone();
            spec.sink = tx.clone();
            let result = match self.target(sub.group).await? {
                Target::Local(b) => b
                    .handle(CoreCommand::Consume {
                        queue: sub.queue.clone(),
                        spec,
                    })
                    .await
                    .map(|r| (r, None)),
                Target::Remote(node) => {
                    let sub_id = self.bus.next_id();
                    self.bus.attach(node, sub_id, sub.group, tx).await?;
                    let id = self.bus.next_id();
                    let req = BusReq::Consume {
                        id,
                        group: sub.group,
                        sub: sub_id,
                        queue: sub.queue.clone(),
                        consumer: WireConsumer {
                            connection_id: spec.connection_id,
                            route: spec.route,
                            consumer_tag: spec.consumer_tag.clone(),
                            prefetch: spec.prefetch,
                            exclusive: spec.exclusive,
                            no_ack: spec.no_ack,
                            arguments: spec.arguments.clone(),
                        },
                    };
                    match self.bus.request(node, id, req).await {
                        Ok(BusMsg::Reply { result, .. }) => {
                            if result.is_err() {
                                self.bus.detach(node, sub_id).await;
                            }
                            result.map(|r| (r.into_core(), Some((node, sub_id))))
                        }
                        Ok(_) => Err(CoreError::Internal("unexpected bus reply".into())),
                        Err(e) => {
                            self.bus.detach(node, sub_id).await;
                            Err(e)
                        }
                    }
                }
            };
            match result {
                Ok((
                    CoreReply::ConsumerRegistered {
                        consumer_id,
                        consumer_tag,
                    },
                    remote,
                )) => {
                    *sub.current.lock().unwrap() = Some(match remote {
                        None => Registration::Local { consumer_id },
                        Some((node, sub_id)) => Registration::Remote {
                            node,
                            consumer_id,
                            sub: sub_id,
                        },
                    });
                    return Ok((rx, consumer_tag));
                }
                Ok(_) => return Err(CoreError::Internal("unexpected consume reply".into())),
                Err(CoreError::NotLeader(_)) if Instant::now() < deadline => {
                    self.stats.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn consume(self: &Arc<Self>, g: GroupId, queue: String, spec: ConsumerSpec) -> Result<CoreReply, CoreError> {
        self.remember(spec.connection_id, g);
        let session = spec.sink.clone();
        let (route, tag) = (spec.route, spec.consumer_tag.clone());
        let sub = Arc::new(Sub {
            group: g,
            queue,
            template: spec,
            current: Mutex::new(None),
            cancelled: AtomicBool::new(false),
        });
        let (mut rx, consumer_tag) = self.register(&sub).await?;
        let id = self.next_consumer.fetch_add(1, Ordering::Relaxed);
        self.subs.lock().unwrap().insert(id, sub.clone());
        let router = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                let Some(ev) = rx.recv().await else { break };
                match ev {
                    OutboundEvent::Deliver(d) => {
                        if session.send(OutboundEvent::Deliver(d)).await.is_err() {
                            break;
                        }
                    }
                    OutboundEvent::ConsumerCancelled { .. } => {
                        let _ = session
                            .send(OutboundEvent::ConsumerCancelled {
                                route,
                                consumer_tag: tag.clone(),
                            })
                            .await;
                        break;
                    }
                    OutboundEvent::ConsumerFenced { .. } => {
                        let Some(r) = router.upgrade() else { break };
                        if sub.cancelled.load(Ordering::Relaxed) || session.is_closed() {
                            break;
                        }
                        tracing::info!(queue = %sub.queue, group = sub.group, "consumer fenced: resubscribing on the new leader");
                        match r.register(&sub).await {
                            Ok((next, _)) => {
                                r.stats.resubscribed.fetch_add(1, Ordering::Relaxed);
                                rx = next;
                            }
                            Err(e) => {
                                tracing::warn!(queue = %sub.queue, error = %e, "resubscription failed: cancelling consumer");
                                let _ = session
                                    .send(OutboundEvent::ConsumerCancelled {
                                        route,
                                        consumer_tag: tag.clone(),
                                    })
                                    .await;
                                break;
                            }
                        }
                    }
                }
            }
            if let Some(r) = router.upgrade() {
                r.subs.lock().unwrap().remove(&id);
            }
        });
        Ok(CoreReply::ConsumerRegistered {
            consumer_id: id,
            consumer_tag,
        })
    }

    async fn cancel(&self, consumer_id: ConsumerId, gone: bool) -> Result<CoreReply, CoreError> {
        let Some(sub) = self.subs.lock().unwrap().remove(&consumer_id) else {
            return Ok(CoreReply::Done);
        };
        sub.cancelled.store(true, Ordering::Relaxed);
        let reg = sub.current.lock().unwrap().clone();
        let queue = sub.queue.clone();
        match reg {
            Some(Registration::Local { consumer_id }) => {
                if let Some(b) = self.slot(sub.group).leader_broker() {
                    let cmd = if gone {
                        CoreCommand::ConsumerGone { queue, consumer_id }
                    } else {
                        CoreCommand::Cancel { queue, consumer_id }
                    };
                    return b.handle(cmd).await;
                }
            }
            Some(Registration::Remote {
                node,
                consumer_id,
                sub: sub_id,
            }) => {
                let cmd = if gone {
                    WireCommand::ConsumerGone { queue, consumer_id }
                } else {
                    WireCommand::Cancel { queue, consumer_id }
                };
                let id = self.bus.next_id();
                let r = self
                    .bus
                    .request(node, id, BusReq::Command { id, group: sub.group, cmd })
                    .await;
                self.bus.detach(node, sub_id).await;
                if let Ok(BusMsg::Reply { result, .. }) = r {
                    return result.map(WireReply::into_core);
                }
            }
            None => {}
        }
        Ok(CoreReply::Done)
    }

    async fn connection_closed(&self, connection_id: ConnectionId) -> Result<CoreReply, CoreError> {
        let mine: Vec<ConsumerId> = self
            .subs
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, s)| s.template.connection_id == connection_id)
            .map(|(id, _)| *id)
            .collect();
        for id in mine {
            let _ = self.cancel(id, true).await;
        }
        let groups = self
            .conn_groups
            .lock()
            .unwrap()
            .remove(&connection_id)
            .unwrap_or_default();
        for g in groups {
            let _ = self
                .run(g, WireCommand::ConnectionClosed { connection_id })
                .await;
        }
        Ok(CoreReply::Done)
    }

    /// Dashboard operation on the leader of group `g`.
    pub async fn admin(&self, g: GroupId, op: AdminOp) -> Result<AdminResult, CoreError> {
        match self.target(g).await? {
            Target::Local(b) => op.run(&b).await,
            Target::Remote(node) => {
                let id = self.bus.next_id();
                match self.bus.request(node, id, BusReq::Admin { id, group: g, op }).await? {
                    BusMsg::Admin { result, .. } => result,
                    _ => Err(CoreError::Internal("unexpected bus reply".into())),
                }
            }
        }
    }

    fn settle(&self, queue: &str, token: LockToken, make: impl FnOnce(GroupId) -> BusReq, local: impl FnOnce(&Broker)) {
        let g = self.placement.group_of(queue);
        let slot = self.slot(g);
        if let Some(b) = slot.leader_broker() {
            local(&b);
            return;
        }
        let Some(node) = slot.current_leader().filter(|l| *l != self.me) else {
            return; // no leader: the lock expires and the event is redelivered
        };
        let bus = self.bus.clone();
        let req = make(g);
        let _ = token;
        tokio::spawn(async move { bus.send(node, req).await });
    }
}

#[async_trait]
impl BrokerApi for Arc<Router> {
    async fn handle(&self, cmd: CoreCommand) -> Result<CoreReply, CoreError> {
        let g = self.group_for(&cmd)?;
        match cmd {
            CoreCommand::Publish(req) => self.publish(g, req).await,
            CoreCommand::Consume { queue, spec } => self.consume(g, queue, spec).await,
            CoreCommand::Cancel { consumer_id, .. } => self.cancel(consumer_id, false).await,
            CoreCommand::ConsumerGone { consumer_id, .. } => self.cancel(consumer_id, true).await,
            CoreCommand::ConnectionClosed { connection_id } => {
                self.connection_closed(connection_id).await
            }
            CoreCommand::Ack { queue, token } => {
                BrokerApi::ack(self, &queue, token);
                Ok(CoreReply::Done)
            }
            CoreCommand::Nack {
                queue,
                token,
                requeue,
            } => {
                BrokerApi::nack(self, &queue, token, requeue);
                Ok(CoreReply::Done)
            }
            other => {
                let wire = WireCommand::from_core(&other)
                    .ok_or_else(|| CoreError::Internal("command cannot be routed".into()))?;
                if let Some(c) = wire.connection() {
                    self.remember(c, g);
                }
                self.run(g, wire).await
            }
        }
    }

    fn ack(&self, queue: &str, token: LockToken) {
        let q = queue.to_string();
        self.settle(
            queue,
            token,
            |group| BusReq::Ack { group, queue: q, token },
            |b| b.ack(queue, token),
        );
    }

    fn nack(&self, queue: &str, token: LockToken, requeue: bool) {
        let q = queue.to_string();
        self.settle(
            queue,
            token,
            |group| BusReq::Nack {
                group,
                queue: q,
                token,
                requeue,
            },
            |b| b.nack(queue, token, requeue),
        );
    }

    fn release(&self, queue: &str, token: LockToken) {
        let q = queue.to_string();
        self.settle(
            queue,
            token,
            |group| BusReq::Release { group, queue: q, token },
            |b| b.release(queue, token),
        );
    }

    fn event_store(&self) -> Arc<dyn EventLogStore> {
        self.store.clone()
    }

    async fn queue_metrics(&self, queue: &str) -> Option<QueueMetricsSnapshot> {
        self.queue_metrics_checked(queue).await.ok().flatten()
    }

    /// Remote deliveries carry their event (parked in the cache); otherwise
    /// the local replica of the queue's group is read, waiting for it to
    /// apply up to the offset if it lags behind the leader.
    async fn read_events(&self, deliveries: &[Delivery]) -> Vec<Result<Option<StoredEvent>, StorageError>> {
        let Some(first) = deliveries.first() else {
            return Vec::new();
        };
        let parked: Vec<_> = deliveries
            .iter()
            .map_while(|d| self.cache.take(self.placement.group_of(&d.queue), &d.exchange, d.global_offset))
            .map(|e| Ok(Some(e)))
            .collect();
        if !parked.is_empty() {
            return parked;
        }
        let g = self.placement.group_of(&first.queue);
        let offsets: Vec<u64> = deliveries
            .iter()
            .take_while(|d| {
                d.exchange == first.exchange
                    && self.placement.group_of(&d.queue) == g
                    && !self.cache.contains(g, &d.exchange, d.global_offset)
            })
            .map(|d| d.global_offset)
            .collect();
        // The first event may have been parked since the check above.
        let offsets = if offsets.is_empty() { vec![first.global_offset] } else { offsets };
        let store = &self.slot(g).local.events;
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let mut found = store.read_many(&first.exchange, &offsets).await;
            // Deleted by retention: waiting would not bring it.
            if matches!(found.first(), Some(Ok(None)))
                && store.log_start(&first.exchange).await.is_ok_and(|start| offsets[0] < start)
            {
                found.truncate(1);
                return found;
            }
            match found.iter().position(|r| matches!(r, Ok(None))) {
                None => return found,
                // Hand back what is there; the next call waits for the rest.
                Some(n) if n > 0 => {
                    found.truncate(n);
                    return found;
                }
                Some(_) if Instant::now() >= deadline => {
                    found.truncate(1);
                    return found;
                }
                Some(_) => {}
            }
            self.stats.replica_waits.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// Read-only view of every group's local replica, by exchange placement
/// (mutations always go through a group leader).
pub struct RoutedStore {
    placement: Placement,
    slots: Vec<Arc<GroupSlot>>,
}

impl RoutedStore {
    fn of(&self, exchange: &str) -> &Arc<dyn EventLogStore> {
        &self.slots[self.placement.group_of(exchange) as usize].local.events
    }
}

fn read_only() -> StorageError {
    StorageError::Unsupported("the routed view is read-only; writes go through the group leader".into())
}

#[async_trait]
impl EventLogStore for RoutedStore {
    async fn open_exchange(&self, _: &str, _: ExchangeStorageOptions) -> Result<(), StorageError> {
        Err(read_only())
    }

    async fn configure(&self, _: &str, _: ExchangeStorageOptions) -> Result<(), StorageError> {
        Err(read_only())
    }

    async fn delete_exchange(&self, _: &str) -> Result<(), StorageError> {
        Err(read_only())
    }

    async fn append(&self, _: &str, _: Vec<NewEvent>) -> Result<Vec<AppendReceipt>, StorageError> {
        Err(read_only())
    }

    async fn read_from(&self, exchange: &str, from: u64, limit: usize) -> Result<Vec<StoredEvent>, StorageError> {
        self.of(exchange).read_from(exchange, from, limit).await
    }

    async fn read_many(&self, exchange: &str, offsets: &[u64]) -> Vec<Result<Option<StoredEvent>, StorageError>> {
        self.of(exchange).read_many(exchange, offsets).await
    }

    async fn latest_version(&self, exchange: &str, aggregate_id: &str) -> Result<Option<u64>, StorageError> {
        self.of(exchange).latest_version(exchange, aggregate_id).await
    }

    async fn latest_global_offset(&self, exchange: &str) -> Result<u64, StorageError> {
        self.of(exchange).latest_global_offset(exchange).await
    }

    async fn log_start(&self, exchange: &str) -> Result<u64, StorageError> {
        self.of(exchange).log_start(exchange).await
    }
}
