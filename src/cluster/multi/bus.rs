//! Inter-node broker bus: forwards commands to the leader of the Raft group
//! owning an entity, and streams the leader's deliveries back.
//!
//! One TCP connection per (client node, leader node) pair, opened on the
//! leader's Raft port with a `BusHello` frame, then length-prefixed postcard
//! frames in both directions, multiplexed by request id (commands, publish
//! confirms, metrics) and subscription id (deliveries). The leader ships the
//! event with each delivery, so the consumer's node never depends on its own
//! (possibly lagging) replica to send it.
//!
//! When the connection drops, the leader removes the remote consumers and
//! closes the remote AMQP connections it hosted (exclusive queues), and the
//! client fails pending requests with `NotLeader` and tells every
//! subscription it was fenced — the router then resubscribes.

use super::placement::GroupId;
use super::router::GroupSlot;
use crate::cluster::raft_node::{self, Blocked, NodeId};
use crate::core::api::{DELIVERY_BATCH, take_deliveries};
use crate::core::command::{
    ConnectionId, ConsumerId, ConsumerSpec, CoreCommand, CoreReply, Delivery, DeliverySink,
    ExchangeSpec, LockToken, OutboundEvent, PublishReceipt, PublishRequest, QueueSpec,
};
use crate::core::error::CoreError;
use crate::core::message::MessageProperties;
use crate::core::value::HeaderMap;
use crate::queue::metrics::QueueMetricsSnapshot;
use crate::storage::traits::StoredEvent;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// Commands without channels (the sink of `Consume` is rebuilt remotely).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WireCommand {
    DeclareExchange {
        spec: ExchangeSpec,
        passive: bool,
    },
    DeleteExchange {
        name: String,
        if_unused: bool,
    },
    DeclareQueue {
        spec: QueueSpec,
        passive: bool,
        connection_id: ConnectionId,
    },
    DeleteQueue {
        name: String,
        if_unused: bool,
        if_empty: bool,
        connection_id: ConnectionId,
    },
    PurgeQueue {
        name: String,
        connection_id: ConnectionId,
    },
    Bind {
        queue: String,
        exchange: String,
        binding_key: String,
        arguments: HeaderMap,
        connection_id: ConnectionId,
    },
    Unbind {
        queue: String,
        exchange: String,
        binding_key: String,
        arguments: HeaderMap,
        connection_id: ConnectionId,
    },
    Cancel {
        queue: String,
        consumer_id: ConsumerId,
    },
    ConsumerGone {
        queue: String,
        consumer_id: ConsumerId,
    },
    ConnectionClosed {
        connection_id: ConnectionId,
    },
    CommitTx {
        publishes: Vec<crate::core::broker::TxPublish>,
        acks: Vec<(String, crate::core::command::LockToken)>,
    },
}

impl WireCommand {
    /// `None` for commands that carry channels or are not forwarded as-is.
    pub fn from_core(cmd: &CoreCommand) -> Option<Self> {
        Some(match cmd {
            CoreCommand::DeclareExchange { spec, passive } => Self::DeclareExchange {
                spec: spec.clone(),
                passive: *passive,
            },
            CoreCommand::DeleteExchange { name, if_unused } => Self::DeleteExchange {
                name: name.clone(),
                if_unused: *if_unused,
            },
            CoreCommand::DeclareQueue {
                spec,
                passive,
                connection_id,
            } => Self::DeclareQueue {
                spec: spec.clone(),
                passive: *passive,
                connection_id: *connection_id,
            },
            CoreCommand::DeleteQueue {
                name,
                if_unused,
                if_empty,
                connection_id,
            } => Self::DeleteQueue {
                name: name.clone(),
                if_unused: *if_unused,
                if_empty: *if_empty,
                connection_id: *connection_id,
            },
            CoreCommand::PurgeQueue {
                name,
                connection_id,
            } => Self::PurgeQueue {
                name: name.clone(),
                connection_id: *connection_id,
            },
            CoreCommand::Bind {
                queue,
                exchange,
                binding_key,
                arguments,
                connection_id,
            } => Self::Bind {
                queue: queue.clone(),
                exchange: exchange.clone(),
                binding_key: binding_key.clone(),
                arguments: arguments.clone(),
                connection_id: *connection_id,
            },
            CoreCommand::Unbind {
                queue,
                exchange,
                binding_key,
                arguments,
                connection_id,
            } => Self::Unbind {
                queue: queue.clone(),
                exchange: exchange.clone(),
                binding_key: binding_key.clone(),
                arguments: arguments.clone(),
                connection_id: *connection_id,
            },
            CoreCommand::Cancel { queue, consumer_id } => Self::Cancel {
                queue: queue.clone(),
                consumer_id: *consumer_id,
            },
            CoreCommand::ConsumerGone { queue, consumer_id } => Self::ConsumerGone {
                queue: queue.clone(),
                consumer_id: *consumer_id,
            },
            CoreCommand::ConnectionClosed { connection_id } => Self::ConnectionClosed {
                connection_id: *connection_id,
            },
            CoreCommand::CommitTx(b) => Self::CommitTx {
                publishes: b.publishes.iter().map(crate::core::broker::TxPublish::from).collect(),
                acks: b.acks.clone(),
            },
            CoreCommand::Publish(_)
            | CoreCommand::Consume { .. }
            | CoreCommand::Ack { .. }
            | CoreCommand::Nack { .. } => return None,
        })
    }

    pub fn into_core(self) -> CoreCommand {
        match self {
            Self::DeclareExchange { spec, passive } => CoreCommand::DeclareExchange { spec, passive },
            Self::DeleteExchange { name, if_unused } => CoreCommand::DeleteExchange { name, if_unused },
            Self::DeclareQueue {
                spec,
                passive,
                connection_id,
            } => CoreCommand::DeclareQueue {
                spec,
                passive,
                connection_id,
            },
            Self::DeleteQueue {
                name,
                if_unused,
                if_empty,
                connection_id,
            } => CoreCommand::DeleteQueue {
                name,
                if_unused,
                if_empty,
                connection_id,
            },
            Self::PurgeQueue {
                name,
                connection_id,
            } => CoreCommand::PurgeQueue {
                name,
                connection_id,
            },
            Self::Bind {
                queue,
                exchange,
                binding_key,
                arguments,
                connection_id,
            } => CoreCommand::Bind {
                queue,
                exchange,
                binding_key,
                arguments,
                connection_id,
            },
            Self::Unbind {
                queue,
                exchange,
                binding_key,
                arguments,
                connection_id,
            } => CoreCommand::Unbind {
                queue,
                exchange,
                binding_key,
                arguments,
                connection_id,
            },
            Self::Cancel { queue, consumer_id } => CoreCommand::Cancel { queue, consumer_id },
            Self::ConsumerGone { queue, consumer_id } => {
                CoreCommand::ConsumerGone { queue, consumer_id }
            }
            Self::ConnectionClosed { connection_id } => {
                CoreCommand::ConnectionClosed { connection_id }
            }
            Self::CommitTx { publishes, acks } => CoreCommand::CommitTx(crate::core::broker::TxBatch {
                publishes: publishes.iter().map(|p| p.request()).collect(),
                acks,
            }),
        }
    }

    /// Connection whose scoped state this command touches.
    pub fn connection(&self) -> Option<ConnectionId> {
        match self {
            Self::DeclareQueue { connection_id, .. }
            | Self::DeleteQueue { connection_id, .. }
            | Self::PurgeQueue { connection_id, .. }
            | Self::Bind { connection_id, .. }
            | Self::Unbind { connection_id, .. } => Some(*connection_id),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WireReply {
    Done,
    QueueDeclared {
        name: String,
        message_count: u32,
        consumer_count: u32,
    },
    Count(u32),
    ConsumerRegistered {
        consumer_id: ConsumerId,
        consumer_tag: String,
    },
    TxCommitted(Vec<crate::core::command::PublishReceipt>),
}

impl WireReply {
    pub fn from_core(r: CoreReply) -> Result<Self, CoreError> {
        Ok(match r {
            CoreReply::Done => Self::Done,
            CoreReply::QueueDeclared {
                name,
                message_count,
                consumer_count,
            } => Self::QueueDeclared {
                name,
                message_count,
                consumer_count,
            },
            CoreReply::Count(n) => Self::Count(n),
            CoreReply::ConsumerRegistered {
                consumer_id,
                consumer_tag,
            } => Self::ConsumerRegistered {
                consumer_id,
                consumer_tag,
            },
            CoreReply::TxCommitted(r) => Self::TxCommitted(r),
            CoreReply::PublishPending(_) => {
                return Err(CoreError::Internal("unexpected publish reply".into()));
            }
        })
    }

    pub fn into_core(self) -> CoreReply {
        match self {
            Self::Done => CoreReply::Done,
            Self::QueueDeclared {
                name,
                message_count,
                consumer_count,
            } => CoreReply::QueueDeclared {
                name,
                message_count,
                consumer_count,
            },
            Self::Count(n) => CoreReply::Count(n),
            Self::ConsumerRegistered {
                consumer_id,
                consumer_tag,
            } => CoreReply::ConsumerRegistered {
                consumer_id,
                consumer_tag,
            },
            Self::TxCommitted(r) => CoreReply::TxCommitted(r),
        }
    }
}

/// `PublishRequest` as it travels on the bus (postcard).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WirePublish {
    pub exchange: String,
    pub routing_key: String,
    pub mandatory: bool,
    pub properties: MessageProperties,
    /// Same postcard bytes as the former `Vec<u8>`: nodes of both versions
    /// talk to each other.
    #[serde(with = "crate::storage::payload_serde")]
    pub payload: bytes::Bytes,
    pub aggregate_id: Option<String>,
    pub expected_version: Option<u64>,
    pub message_id: Option<String>,
}

impl WirePublish {
    pub fn from_core(r: &PublishRequest) -> Self {
        Self {
            exchange: r.exchange.clone(),
            routing_key: r.routing_key.clone(),
            mandatory: r.mandatory,
            properties: r.properties.clone(),
            payload: r.payload.clone(),
            aggregate_id: r.aggregate_id.clone(),
            expected_version: r.expected_version,
            message_id: r.message_id.clone(),
        }
    }

    pub fn into_core(self) -> PublishRequest {
        PublishRequest {
            exchange: self.exchange,
            routing_key: self.routing_key,
            mandatory: self.mandatory,
            properties: self.properties,
            payload: self.payload,
            aggregate_id: self.aggregate_id,
            expected_version: self.expected_version,
            message_id: self.message_id,
            dead_letter_copy_version: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WireConsumer {
    pub connection_id: ConnectionId,
    pub route: u64,
    pub consumer_tag: String,
    pub prefetch: u16,
    pub exclusive: bool,
    pub no_ack: bool,
    #[serde(default)]
    pub arguments: crate::core::value::HeaderMap,
}

/// Dashboard operations served by the group leader.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum AdminOp {
    Inspect { queue: String, limit: usize },
    Pending { queue: String, aggregate: Option<String>, skip: usize, limit: usize },
    Purge { queue: String },
    Redrive { queue: String, aggregate: Option<String> },
    /// Stream consumer groups of the group's exchanges.
    ConsumerGroups,
    ResetConsumerGroup {
        group: String,
        exchange: String,
        partition: Option<usize>,
        start: crate::core::broker::StartAt,
    },
    DeleteConsumerGroup { group: String, exchange: String },
    /// Runtime arguments of an exchange; answers with the resulting ones.
    ConfigureExchange { exchange: String, changes: crate::core::value::HeaderMap },
    /// Metrics of every queue of the group.
    Queues,
    /// Latest snapshot of an aggregate and the events after it.
    ReadAggregate { exchange: String, aggregate: String, from_version: Option<u64>, limit: usize },
    SaveSnapshot { exchange: String, aggregate: String, snapshot: crate::storage::traits::AggregateSnapshot },
    /// Log index that covers every write confirmed so far.
    ReadIndex,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)] // short-lived wire messages
pub enum AdminResult {
    Inspection(crate::queue::inspect::QueueInspection),
    Pending(crate::queue::inspect::PendingPage),
    Count(u64),
    /// JSON text (the bus encoding cannot carry arbitrary JSON values).
    Json(String),
}

impl AdminOp {
    pub async fn run(self, b: &crate::core::broker::Broker) -> Result<AdminResult, CoreError> {
        Ok(match self {
            AdminOp::Inspect { queue, limit } => AdminResult::Inspection(b.inspect_queue(&queue, limit).await?),
            AdminOp::Pending { queue, aggregate, skip, limit } => {
                AdminResult::Pending(b.queue_pending(&queue, aggregate, skip, limit).await?)
            }
            AdminOp::Purge { queue } => AdminResult::Count(b.purge_queue(&queue, 0).await? as u64),
            AdminOp::Redrive { queue, aggregate } => AdminResult::Count(b.redrive(&queue, aggregate).await? as u64),
            AdminOp::ConsumerGroups => {
                AdminResult::Json(serde_json::to_string(&b.consumer_groups().await?).unwrap_or_default())
            }
            AdminOp::ResetConsumerGroup { group, exchange, partition, start } => {
                b.reset_group(&group, &exchange, partition, start).await?;
                AdminResult::Count(1)
            }
            AdminOp::DeleteConsumerGroup { group, exchange } => {
                b.delete_group(&group, &exchange).await?;
                AdminResult::Count(1)
            }
            AdminOp::ConfigureExchange { exchange, changes } => {
                let def = b.configure_exchange(&exchange, changes).await?;
                AdminResult::Json(crate::admin::http::configured_json(&def).to_string())
            }
            AdminOp::ReadIndex => AdminResult::Count(b.confirm_reads().await?),
            AdminOp::Queues => AdminResult::Json(serde_json::to_string(&b.all_queue_metrics()).unwrap_or_default()),
            AdminOp::ReadAggregate { exchange, aggregate, from_version, limit } => {
                let v = crate::admin::http::aggregate_json(b, &exchange, &aggregate, from_version, limit).await?;
                let text = v.to_string();
                // One frame carries it, on a connection that others share.
                if text.len() > MAX_BUS_FRAME / 2 {
                    return Err(CoreError::PreconditionFailed(format!(
                        "aggregate {aggregate}: the answer has {} MiB; ask for fewer events with `limit`",
                        text.len() >> 20
                    )));
                }
                AdminResult::Json(text)
            }
            AdminOp::SaveSnapshot { exchange, aggregate, snapshot } => {
                let version = snapshot.version;
                b.save_snapshot(&exchange, &aggregate, snapshot).await?;
                AdminResult::Json(crate::admin::http::snapshot_json(&exchange, &aggregate, version).to_string())
            }
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)] // short-lived wire messages
pub enum BusReq {
    Command {
        id: u64,
        group: GroupId,
        cmd: WireCommand,
    },
    Publish {
        id: u64,
        group: GroupId,
        req: WirePublish,
    },
    Consume {
        id: u64,
        group: GroupId,
        sub: u64,
        queue: String,
        consumer: WireConsumer,
    },
    Ack {
        group: GroupId,
        queue: String,
        token: LockToken,
    },
    Nack {
        group: GroupId,
        queue: String,
        token: LockToken,
        requeue: bool,
    },
    Release {
        group: GroupId,
        queue: String,
        token: LockToken,
    },
    Metrics {
        id: u64,
        group: GroupId,
        queue: String,
    },
    Admin {
        id: u64,
        group: GroupId,
        op: AdminOp,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)] // short-lived wire messages
pub enum BusMsg {
    Reply {
        id: u64,
        result: Result<WireReply, CoreError>,
    },
    PublishResult {
        id: u64,
        result: Result<PublishReceipt, CoreError>,
    },
    Metrics {
        id: u64,
        metrics: Option<QueueMetricsSnapshot>,
    },
    Admin {
        id: u64,
        result: Result<AdminResult, CoreError>,
    },
    Deliver {
        sub: u64,
        delivery: Delivery,
        event: Option<StoredEvent>,
    },
    Cancelled {
        sub: u64,
    },
    Fenced {
        sub: u64,
    },
}

async fn write_msg<T: Serialize>(w: &mut tokio::net::tcp::OwnedWriteHalf, m: &T) -> std::io::Result<()> {
    let bytes = postcard::to_stdvec(m).map_err(std::io::Error::other)?;
    w.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
    w.write_all(&bytes).await
}

const MAX_BUS_FRAME: usize = 256 * 1024 * 1024;

async fn read_msg<T: for<'de> Deserialize<'de>>(
    r: &mut tokio::net::tcp::OwnedReadHalf,
) -> std::io::Result<T> {
    let mut len = [0u8; 4];
    r.read_exact(&mut len).await?;
    let n = u32::from_be_bytes(len) as usize;
    if n > MAX_BUS_FRAME {
        return Err(std::io::Error::other("bus frame too large"));
    }
    let mut buf = vec![0u8; n];
    r.read_exact(&mut buf).await?;
    postcard::from_bytes(&buf).map_err(std::io::Error::other)
}

// ---------------------------------------------------------------------------
// Server (leader side)
// ---------------------------------------------------------------------------

/// Remote consumers hosted for a bus connection: sub id -> (group, queue, consumer).
type RemoteSubs = Arc<Mutex<HashMap<u64, (GroupId, String, ConsumerId)>>>;

/// Serves one bus connection from node `from` against this node's groups.
pub async fn serve(from: NodeId, stream: TcpStream, slots: Vec<Arc<GroupSlot>>) {
    let (mut r, mut w) = stream.into_split();
    let (out_tx, mut out_rx) = mpsc::channel::<BusMsg>(1024);
    let writer = tokio::spawn(async move {
        while let Some(m) = out_rx.recv().await {
            if write_msg(&mut w, &m).await.is_err() {
                break;
            }
        }
    });
    // Remote state owned by this connection, cleaned up when it drops.
    let subs: RemoteSubs = Default::default();
    let mut conns: HashSet<(GroupId, ConnectionId)> = HashSet::new();
    tracing::debug!(from, "bus connection accepted");
    loop {
        let req: BusReq = match read_msg(&mut r).await {
            Ok(m) => m,
            Err(_) => break,
        };
        let slot = |g: GroupId| slots.get(g as usize).cloned();
        match req {
            BusReq::Command { id, group, cmd } => {
                if let Some(c) = cmd.connection() {
                    conns.insert((group, c));
                }
                if let WireCommand::Cancel { consumer_id, .. }
                | WireCommand::ConsumerGone { consumer_id, .. } = &cmd
                {
                    subs.lock().unwrap().retain(|_, v| v.2 != *consumer_id);
                }
                let out = out_tx.clone();
                let broker = slot(group).and_then(|s| s.leader_broker());
                tokio::spawn(async move {
                    let result = match broker {
                        Some(b) => match b.handle(cmd.into_core()).await {
                            Ok(r) => WireReply::from_core(r),
                            Err(e) => Err(e),
                        },
                        None => Err(not_leader(group)),
                    };
                    let _ = out.send(BusMsg::Reply { id, result }).await;
                });
            }
            BusReq::Publish { id, group, req } => {
                let out = out_tx.clone();
                let broker = slot(group).and_then(|s| s.leader_broker());
                tokio::spawn(async move {
                    let result = match broker {
                        Some(b) => match b.handle(CoreCommand::Publish(req.into_core())).await {
                            Ok(CoreReply::PublishPending(rx)) => rx
                                .await
                                .unwrap_or_else(|_| Err(CoreError::NotLeader("exchange stopped".into()))),
                            Ok(_) => Err(CoreError::Internal("unexpected reply".into())),
                            Err(e) => Err(e),
                        },
                        None => Err(not_leader(group)),
                    };
                    let _ = out.send(BusMsg::PublishResult { id, result }).await;
                });
            }
            BusReq::Consume {
                id,
                group,
                sub,
                queue,
                consumer,
            } => {
                conns.insert((group, consumer.connection_id));
                let out = out_tx.clone();
                let broker = slot(group).and_then(|s| s.leader_broker());
                let subs = subs.clone();
                tokio::spawn(async move {
                    let Some(b) = broker else {
                        let _ = out
                            .send(BusMsg::Reply {
                                id,
                                result: Err(not_leader(group)),
                            })
                            .await;
                        return;
                    };
                    let (sink, mut rx) = mpsc::channel::<OutboundEvent>(256);
                    let spec = ConsumerSpec {
                        connection_id: consumer.connection_id,
                        route: consumer.route,
                        consumer_tag: consumer.consumer_tag,
                        prefetch: consumer.prefetch,
                        exclusive: consumer.exclusive,
                        no_ack: consumer.no_ack,
                        sink,
                        arguments: consumer.arguments,
                    };
                    let result = b
                        .handle(CoreCommand::Consume {
                            queue: queue.clone(),
                            spec,
                        })
                        .await;
                    let result = match result {
                        Ok(r) => WireReply::from_core(r),
                        Err(e) => Err(e),
                    };
                    if let Ok(WireReply::ConsumerRegistered { consumer_id, .. }) = &result {
                        subs.lock().unwrap().insert(sub, (group, queue, *consumer_id));
                    }
                    let registered = result.is_ok();
                    let _ = out.send(BusMsg::Reply { id, result }).await;
                    if !registered {
                        return;
                    }
                    // Deliveries flow back with their event (read from this
                    // leader's applied log).
                    let reader: crate::core::api::BrokerRef = Arc::new(b.clone());
                    let mut pending = Vec::new();
                    while rx.recv_many(&mut pending, DELIVERY_BATCH).await > 0 {
                        while !pending.is_empty() {
                            let batch = take_deliveries(&mut pending);
                            if batch.is_empty() {
                                let msg = match pending.remove(0) {
                                    OutboundEvent::ConsumerFenced { .. } => BusMsg::Fenced { sub },
                                    _ => BusMsg::Cancelled { sub },
                                };
                                let _ = out.send(msg).await;
                                return;
                            }
                            let (read, rest) = crate::core::api::read_deliveries(&reader, batch).await;
                            for (delivery, event) in read {
                                let event = event.ok().flatten();
                                if out.send(BusMsg::Deliver { sub, delivery, event }).await.is_err() {
                                    return;
                                }
                            }
                            pending.splice(0..0, rest.into_iter().map(OutboundEvent::Deliver));
                        }
                    }
                });
            }
            BusReq::Ack { group, queue, token } => {
                if let Some(b) = slot(group).and_then(|s| s.leader_broker()) {
                    b.ack(&queue, token);
                }
            }
            BusReq::Nack {
                group,
                queue,
                token,
                requeue,
            } => {
                if let Some(b) = slot(group).and_then(|s| s.leader_broker()) {
                    b.nack(&queue, token, requeue);
                }
            }
            BusReq::Release { group, queue, token } => {
                if let Some(b) = slot(group).and_then(|s| s.leader_broker()) {
                    b.release(&queue, token);
                }
            }
            BusReq::Admin { id, group, op } => {
                let out = out_tx.clone();
                let broker = slot(group).and_then(|s| s.leader_broker());
                tokio::spawn(async move {
                    let result = match broker {
                        Some(b) => op.run(&b).await,
                        None => Err(not_leader(group)),
                    };
                    let _ = out.send(BusMsg::Admin { id, result }).await;
                });
            }
            BusReq::Metrics { id, group, queue } => {
                let metrics = slot(group)
                    .and_then(|s| s.leader_broker())
                    .and_then(|b| b.queue_metrics(&queue));
                let _ = out_tx.send(BusMsg::Metrics { id, metrics }).await;
            }
        }
    }
    // The client node is gone (or partitioned): release what it held here.
    let gone: Vec<(GroupId, String, ConsumerId)> = subs.lock().unwrap().drain().map(|(_, v)| v).collect();
    for (group, queue, consumer_id) in gone {
        if let Some(b) = slots.get(group as usize).and_then(|s| s.leader_broker()) {
            let _ = b
                .handle(CoreCommand::ConsumerGone { queue, consumer_id })
                .await;
        }
    }
    for (group, connection_id) in conns {
        if let Some(b) = slots.get(group as usize).and_then(|s| s.leader_broker()) {
            let _ = b.handle(CoreCommand::ConnectionClosed { connection_id }).await;
        }
    }
    writer.abort();
    tracing::debug!(from, "bus connection closed");
}

fn not_leader(group: GroupId) -> CoreError {
    CoreError::NotLeader(format!("not the leader of raft group {group}"))
}

// ---------------------------------------------------------------------------
// Client (entry-node side)
// ---------------------------------------------------------------------------

struct Conn {
    tx: mpsc::Sender<BusReq>,
    pending: Mutex<HashMap<u64, oneshot::Sender<BusMsg>>>,
    subs: Mutex<HashMap<u64, (GroupId, DeliverySink)>>,
    alive: AtomicBool,
}

/// Bus connections from this node to the other group leaders.
pub struct BusClient {
    me: NodeId,
    book: crate::cluster::membership::PeerBook,
    blocked: Blocked,
    cache: Arc<super::cache::EventCache>,
    conns: tokio::sync::Mutex<HashMap<NodeId, Arc<Conn>>>,
    next_id: AtomicU64,
}

impl BusClient {
    pub fn new(
        me: NodeId,
        book: crate::cluster::membership::PeerBook,
        blocked: Blocked,
        cache: Arc<super::cache::EventCache>,
    ) -> Self {
        Self {
            me,
            book,
            blocked,
            cache,
            conns: Default::default(),
            next_id: AtomicU64::new(1),
        }
    }

    pub fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    fn partitioned(&self, node: NodeId) -> bool {
        let p = self.blocked.read().unwrap();
        p.groups.is_none() && p.peers.contains(&node)
    }

    async fn conn(&self, node: NodeId) -> Result<Arc<Conn>, CoreError> {
        if self.partitioned(node) {
            return Err(CoreError::NotLeader(format!("node {node} unreachable (partition)")));
        }
        let mut conns = self.conns.lock().await;
        if let Some(c) = conns.get(&node)
            && c.alive.load(Ordering::Relaxed)
        {
            return Ok(c.clone());
        }
        let addr = self
            .book
            .read()
            .unwrap()
            .get(&node)
            .ok_or_else(|| CoreError::Internal(format!("unknown node {node}")))?
            .raft
            .clone();
        let mut s = tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(&addr))
            .await
            .map_err(|_| CoreError::NotLeader(format!("node {node} connect timeout")))?
            .map_err(|e| CoreError::NotLeader(format!("node {node}: {e}")))?;
        let _ = s.set_nodelay(true);
        raft_node::send_frame(&mut s, &raft_node::bus_hello(self.me))
            .await
            .map_err(|e| CoreError::NotLeader(e.to_string()))?;
        let (mut r, mut w) = s.into_split();
        let (tx, mut rx) = mpsc::channel::<BusReq>(4096);
        let conn = Arc::new(Conn {
            tx,
            pending: Default::default(),
            subs: Default::default(),
            alive: AtomicBool::new(true),
        });
        tokio::spawn(async move {
            while let Some(m) = rx.recv().await {
                if write_msg(&mut w, &m).await.is_err() {
                    break;
                }
            }
        });
        let c2 = conn.clone();
        let cache = self.cache.clone();
        tokio::spawn(async move {
            loop {
                let msg: BusMsg = match read_msg(&mut r).await {
                    Ok(m) => m,
                    Err(_) => break,
                };
                match msg {
                    BusMsg::Reply { id, .. }
                    | BusMsg::PublishResult { id, .. }
                    | BusMsg::Metrics { id, .. }
                    | BusMsg::Admin { id, .. } => {
                        let waiter = c2.pending.lock().unwrap().remove(&id);
                        if let Some(w) = waiter {
                            let _ = w.send(msg);
                        }
                    }
                    BusMsg::Deliver {
                        sub,
                        delivery,
                        event,
                    } => {
                        let target = c2.subs.lock().unwrap().get(&sub).cloned();
                        if let Some((group, sink)) = target {
                            if let Some(e) = event {
                                cache.put(group, &delivery.exchange, e);
                            }
                            // Never block the shared reader on one slow
                            // consumer: a full sink is drained by a task (one
                            // in-flight delivery per aggregate keeps order).
                            if let Err(mpsc::error::TrySendError::Full(ev)) =
                                sink.try_send(OutboundEvent::Deliver(delivery))
                            {
                                tokio::spawn(async move {
                                    let _ = sink.send(ev).await;
                                });
                            }
                        }
                    }
                    BusMsg::Cancelled { sub } | BusMsg::Fenced { sub } => {
                        let fenced = matches!(msg, BusMsg::Fenced { .. });
                        let target = c2.subs.lock().unwrap().remove(&sub);
                        if let Some((_, sink)) = target {
                            let ev = if fenced {
                                OutboundEvent::ConsumerFenced {
                                    route: 0,
                                    consumer_tag: String::new(),
                                }
                            } else {
                                OutboundEvent::ConsumerCancelled {
                                    route: 0,
                                    consumer_tag: String::new(),
                                }
                            };
                            let _ = sink.send(ev).await;
                        }
                    }
                }
            }
            // Connection lost: fail requests, fence subscriptions.
            c2.alive.store(false, Ordering::Relaxed);
            c2.pending.lock().unwrap().clear();
            let subs: Vec<DeliverySink> = c2.subs.lock().unwrap().drain().map(|(_, (_, s))| s).collect();
            for sink in subs {
                let _ = sink
                    .send(OutboundEvent::ConsumerFenced {
                        route: 0,
                        consumer_tag: String::new(),
                    })
                    .await;
            }
        });
        conns.insert(node, conn.clone());
        Ok(conn)
    }

    /// Sends a request and waits for the matching response.
    pub async fn request(&self, node: NodeId, id: u64, req: BusReq) -> Result<BusMsg, CoreError> {
        let c = self.conn(node).await?;
        let (tx, rx) = oneshot::channel();
        c.pending.lock().unwrap().insert(id, tx);
        if c.tx.send(req).await.is_err() {
            c.pending.lock().unwrap().remove(&id);
            return Err(CoreError::NotLeader(format!("bus to node {node} closed")));
        }
        match tokio::time::timeout(REQUEST_TIMEOUT, rx).await {
            Ok(Ok(m)) => Ok(m),
            Ok(Err(_)) => Err(CoreError::NotLeader(format!("bus to node {node} lost"))),
            Err(_) => {
                c.pending.lock().unwrap().remove(&id);
                Err(CoreError::NotLeader(format!("bus request to node {node} timed out")))
            }
        }
    }

    /// Fire-and-forget (acks).
    pub async fn send(&self, node: NodeId, req: BusReq) {
        if let Ok(c) = self.conn(node).await {
            let _ = c.tx.send(req).await;
        }
    }

    /// Registers where the deliveries of `sub` go, before subscribing.
    pub async fn attach(&self, node: NodeId, sub: u64, group: GroupId, sink: DeliverySink) -> Result<(), CoreError> {
        let c = self.conn(node).await?;
        c.subs.lock().unwrap().insert(sub, (group, sink));
        Ok(())
    }

    pub async fn detach(&self, node: NodeId, sub: u64) {
        if let Some(c) = self.conns.lock().await.get(&node) {
            c.subs.lock().unwrap().remove(&sub);
        }
    }
}
