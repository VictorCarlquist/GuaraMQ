//! Core domain errors (protocol-neutral).
//!
//! Each protocol adapter translates [`CoreError`] into its own vocabulary
//! (e.g. AMQP 0-9-1 reply codes, AMQP 1.0 outcomes).

use crate::storage::traits::StorageError;
use thiserror::Error;

#[derive(Debug, Clone, Error, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum CoreError {
    #[error("NOT_FOUND - {0}")]
    NotFound(String),
    #[error("PRECONDITION_FAILED - {0}")]
    PreconditionFailed(String),
    #[error("ACCESS_REFUSED - {0}")]
    AccessRefused(String),
    #[error("RESOURCE_LOCKED - {0}")]
    ResourceLocked(String),
    #[error("NOT_IMPLEMENTED - {0}")]
    NotImplemented(String),
    #[error(
        "VERSION_CONFLICT - aggregate {aggregate_id}: expected_version {expected} mas a versão atual é {current}"
    )]
    VersionConflict {
        aggregate_id: String,
        expected: u64,
        current: u64,
    },
    #[error("MISSING_AGGREGATE_ID - a exchange {0} exige o header x-aggregate-id")]
    MissingAggregateId(String),
    #[error("DISK_FULL - circuit breaker de disco acionado; publicações bloqueadas")]
    DiskFull,
    /// Process memory is above `--memory-high-watermark`.
    #[error("MEMORY_HIGH - memory circuit breaker tripped; publishes refused until consumers drain the queues")]
    MemoryHigh,
    #[error(
        "NO_ACK_NOT_ALLOWED - auto_ack/no_ack=true não é permitido em filas ordenadas por AggregateId"
    )]
    NoAckNotAllowed,
    #[error("INTERNAL_ERROR - {0}")]
    Internal(String),
    /// This node no longer (or not yet) leads the Raft group owning the
    /// entity; the Multi-Raft router retries on the current leader.
    #[error("NOT_LEADER - {0}")]
    NotLeader(String),
}

impl From<StorageError> for CoreError {
    fn from(e: StorageError) -> Self {
        match e {
            StorageError::VersionConflict {
                aggregate_id,
                expected,
                current,
            } => CoreError::VersionConflict {
                aggregate_id,
                expected,
                current,
            },
            StorageError::DiskFull => CoreError::DiskFull,
            StorageError::NotLeader => CoreError::NotLeader(e_not_leader()),
            StorageError::Unsupported(m) | StorageError::MessageIdReused(m) => {
                CoreError::PreconditionFailed(m)
            }
            e @ (StorageError::DataLoss { .. } | StorageError::WritesBlocked(_)) => {
                CoreError::PreconditionFailed(e.to_string())
            }
            other => CoreError::Internal(other.to_string()),
        }
    }
}

fn e_not_leader() -> String {
    "this node does not hold the leadership of the Raft group".into()
}
