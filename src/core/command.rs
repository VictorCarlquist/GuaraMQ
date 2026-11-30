//! `CoreCommand`: 100% neutral contract between the protocol adapters and
//! the core (Boundary 1). `ExchangeActor` and `QueueActor` never import
//! `amq-protocol`.

use super::error::CoreError;
use super::message::MessageProperties;
use super::value::HeaderMap;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::fmt;
use tokio::sync::{mpsc, oneshot};

pub type ConnectionId = u64;
pub type ConsumerId = u64;
/// Fencing token delivered in the `x-lock-epoch` header:
/// `(leader_epoch << 32) | local_sequence`.
pub type LockToken = u64;

/// Exchange types. v0.1 implements `Direct` and `Fanout`; `Topic` and
/// `Headers` arrive in v0.2 without changing the router signature.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExchangeKind {
    Direct,
    Fanout,
    Topic,
    Headers,
}

impl ExchangeKind {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "direct" => Some(Self::Direct),
            "fanout" => Some(Self::Fanout),
            "topic" => Some(Self::Topic),
            "headers" => Some(Self::Headers),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Fanout => "fanout",
            Self::Topic => "topic",
            Self::Headers => "headers",
        }
    }
}

impl fmt::Display for ExchangeKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ExchangeSpec {
    pub name: String,
    pub kind: ExchangeKind,
    pub durable: bool,
    pub auto_delete: bool,
    pub internal: bool,
    pub arguments: HeaderMap,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct QueueSpec {
    /// Empty = server-generated name.
    pub name: String,
    pub durable: bool,
    pub exclusive: bool,
    pub auto_delete: bool,
    pub arguments: HeaderMap,
}

/// Publish request already normalized by the adapter.
#[derive(Clone, Debug)]
pub struct PublishRequest {
    pub exchange: String,
    pub routing_key: String,
    pub mandatory: bool,
    pub properties: MessageProperties,
    pub payload: Bytes,
    /// `x-aggregate-id` (0-9-1) / `group_id` (1.0).
    pub aggregate_id: Option<String>,
    /// `x-expected-version` (0-9-1) / `group_sequence` (1.0).
    pub expected_version: Option<u64>,
    /// `x-message-id` or `message_id`.
    pub message_id: Option<String>,
    /// Set only by the broker itself when copying an event to the
    /// dead-letter exchange: carries the original version and skips the VersionGuard.
    pub dead_letter_copy_version: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PublishReceipt {
    pub global_offset: u64,
    pub version: Option<u64>,
    /// `false` when no queue matched (used for `Basic.Return`).
    pub routed: bool,
    /// Idempotent retry recognized through `x-message-id`.
    pub duplicate: bool,
}

/// Event the core sends back to the consumer's session.
#[derive(Clone, Debug)]
pub enum OutboundEvent {
    Deliver(Delivery),
    /// The queue was deleted: the consumer was cancelled by the broker.
    ConsumerCancelled {
        route: u64,
        consumer_tag: String,
    },
    /// The broker serving the queue lost the leadership of its Raft group
    /// (fenced). The Multi-Raft router resubscribes on the new leader;
    /// without a router it behaves like `ConsumerCancelled`.
    ConsumerFenced {
        route: u64,
        consumer_tag: String,
    },
}

/// Delivery of an event pointer to a consumer. The session reads the payload
/// from the `EventLogStore` (zero payload duplication in queues).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Delivery {
    pub queue: String,
    /// Opaque subscription identifier within the session (AMQP channel).
    pub route: u64,
    pub consumer_tag: String,
    pub token: LockToken,
    pub exchange: String,
    pub global_offset: u64,
    pub aggregate_id: String,
    pub version: u64,
    pub redelivered: bool,
    pub retry_count: u32,
}

pub type DeliverySink = mpsc::Sender<OutboundEvent>;

#[derive(Clone, Debug)]
pub struct ConsumerSpec {
    pub connection_id: ConnectionId,
    pub route: u64,
    pub consumer_tag: String,
    /// Maximum number of distinct `AggregateId`s in flight (0 = broker default).
    pub prefetch: u16,
    pub exclusive: bool,
    pub no_ack: bool,
    pub sink: DeliverySink,
    /// `basic.consume` arguments (`x-stream-offset`, `x-consumer-group`).
    pub arguments: HeaderMap,
}

/// Protocol-agnostic internal commands.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)] // short-lived messages; avoids an extra allocation on the hot path
pub enum CoreCommand {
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
    Publish(PublishRequest),
    Consume {
        queue: String,
        spec: ConsumerSpec,
    },
    Cancel {
        queue: String,
        consumer_id: ConsumerId,
    },
    /// Consumer channel/connection closed: revokes in-flight locks.
    ConsumerGone {
        queue: String,
        consumer_id: ConsumerId,
    },
    Ack {
        queue: String,
        token: LockToken,
    },
    Nack {
        queue: String,
        token: LockToken,
        requeue: bool,
    },
    ConnectionClosed {
        connection_id: ConnectionId,
    },
    /// `tx.commit`: buffered publishes + acks, applied atomically (see
    /// `core::broker::tx`).
    CommitTx(super::broker::TxBatch),
}

#[derive(Debug)]
pub enum CoreReply {
    Done,
    QueueDeclared {
        name: String,
        message_count: u32,
        consumer_count: u32,
    },
    Count(u32),
    /// The publish was accepted by the `ExchangeActor`; the result (after
    /// `fsync`) arrives through the receiver.
    PublishPending(oneshot::Receiver<Result<PublishReceipt, CoreError>>),
    ConsumerRegistered {
        consumer_id: ConsumerId,
        consumer_tag: String,
    },
    TxCommitted(Vec<PublishReceipt>),
}
