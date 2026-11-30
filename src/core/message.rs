//! Internal message model (protocol-neutral).

use super::value::HeaderMap;
use serde::{Deserialize, Serialize};

/// Message properties. Covers the AMQP 0-9-1 properties and maps directly
/// onto the AMQP 1.0 `properties` (Phase 2).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct MessageProperties {
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    /// Business headers (the control headers `x-aggregate-id`,
    /// `x-expected-version` and `x-message-id` are extracted into dedicated
    /// fields and are not kept here).
    pub headers: HeaderMap,
    pub delivery_mode: Option<u8>,
    pub priority: Option<u8>,
    pub correlation_id: Option<String>,
    pub reply_to: Option<String>,
    pub expiration: Option<String>,
    pub message_id: Option<String>,
    pub timestamp: Option<u64>,
    pub kind: Option<String>,
    pub user_id: Option<String>,
    pub app_id: Option<String>,
    pub cluster_id: Option<String>,
}

/// Control headers recognized by the broker.
pub mod control {
    pub const AGGREGATE_ID: &str = "x-aggregate-id";
    pub const EXPECTED_VERSION: &str = "x-expected-version";
    pub const MESSAGE_ID: &str = "x-message-id";
    pub const EVENT_VERSION: &str = "x-event-version";
    pub const LOCK_EPOCH: &str = "x-lock-epoch";
    pub const GLOBAL_OFFSET: &str = "x-global-offset";
    pub const ORIGINAL_QUEUE: &str = "x-original-queue";
    pub const ORIGINAL_EXCHANGE: &str = "x-original-exchange";
    pub const DLQ_REASON: &str = "x-dlq-reason";
    pub const RETRY_COUNT: &str = "x-retry-count";
    pub const FAILED_AT: &str = "x-failed-at";
}
