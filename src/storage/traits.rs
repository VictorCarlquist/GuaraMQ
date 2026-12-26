//! Storage ports (Boundary 2): `EventLogStore`, `QueueStateStore` and
//! `TopologyStore`. The router, the queue and the protocols depend only on
//! these contracts — never on `std::fs`, SQL or Raft.

use crate::core::command::ExchangeKind;
use crate::core::message::MessageProperties;
use crate::core::value::HeaderMap;
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use thiserror::Error;

#[derive(Debug, Clone, Error, PartialEq, Serialize, Deserialize)]
pub enum StorageError {
    #[error("io: {0}")]
    Io(String),
    #[error("log corrompido: {0}")]
    CorruptedLog(String),
    #[error("codec desconhecido/não habilitado: 0x{0:02x}")]
    UnknownCodec(u8),
    #[error("lote excede x-max-batch-raw-bytes ({0} bytes)")]
    BatchTooLarge(u64),
    #[error("conflito de versão para {aggregate_id}: esperado {expected}, atual {current}")]
    VersionConflict {
        aggregate_id: String,
        expected: u64,
        current: u64,
    },
    #[error("exchange inexistente no store: {0}")]
    ExchangeNotFound(String),
    #[error("disco cheio")]
    DiskFull,
    #[error("NOT_LEADER - este nó não detém o lease de liderança vigente")]
    NotLeader,
    #[error("{0}")]
    Unsupported(String),
    #[error("DATA_LOSS - offsets {from}..={to} do log foram perdidos (veja /admin/exchanges/<x>/storage)")]
    DataLoss { from: u64, to: u64 },
    #[error("WRITES_BLOCKED - {0}")]
    WritesBlocked(String),
    #[error("serialização: {0}")]
    Codec(String),
    /// An aggregate-scoped `x-message-id` already names another event of the
    /// aggregate (the PostgreSQL `UNIQUE (exchange, aggregate_id, message_id)`).
    #[error("{0}")]
    MessageIdReused(String),
    /// Remote storage (S3) cannot be reached or refuses to answer right now:
    /// the data is not lost, and the same read is worth retrying later.
    #[error("storage unavailable: {0}")]
    Unavailable(String),
}

impl From<std::io::Error> for StorageError {
    fn from(e: std::io::Error) -> Self {
        StorageError::Io(e.to_string())
    }
}

/// Event to be appended to an exchange's log.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NewEvent {
    pub timestamp_ms: u64,
    pub aggregate_id: Option<String>,
    /// Version assigned by the `ExchangeActor` (`expected_version + 1`).
    pub version: Option<u64>,
    pub message_id: Option<String>,
    pub routing_key: String,
    pub properties: MessageProperties,
    /// Shared, immutable bytes: cloning never copies the body.
    #[serde(with = "crate::storage::payload_serde")]
    pub payload: Bytes,
    /// Copy routed to a dead-letter exchange: keeps the original version but
    /// does not take part in the aggregate's version control.
    pub dead_letter_copy: bool,
}

/// Persisted event (includes `routing_key` and `headers` for replay).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoredEvent {
    pub global_offset: u64,
    pub timestamp_ms: u64,
    pub aggregate_id: Option<String>,
    pub version: Option<u64>,
    pub message_id: Option<String>,
    pub routing_key: String,
    pub properties: MessageProperties,
    /// A slice of the batch buffer it was read from: events read together
    /// share that buffer, and nothing is copied on the way to the consumer.
    #[serde(with = "crate::storage::payload_serde")]
    pub payload: Bytes,
    pub dead_letter_copy: bool,
}

/// Snapshot of an aggregate's state at `version` (Event Sourcing shortcut:
/// rebuild = snapshot + events with `version > snapshot.version`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AggregateSnapshot {
    pub version: u64,
    pub content_type: Option<String>,
    #[serde(with = "crate::storage::payload_serde")]
    pub payload: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppendReceipt {
    pub global_offset: u64,
}

/// Physical options of an exchange in the connector.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ExchangeStorageOptions {
    /// `x-segment-max-bytes` (0 = connector default).
    pub segment_max_bytes: u64,
    /// `x-compression-codec`, `x-compression-min-batch-bytes`,
    /// `x-cold-compression-codec`.
    pub compression: crate::storage::compression::CompressionPolicy,
    /// `x-storage-backend` of the exchange (empty = broker default).
    pub backend: String,
    /// `x-idempotency-window-ms`: how long `x-message-id`s stay in the
    /// persistent idempotency index (`None` = default, `0` = disabled).
    /// Retries carrying `x-expected-version` are recognized for the whole
    /// log anyway, through the aggregate index.
    #[serde(default)]
    pub idempotency_window_ms: Option<u64>,
}

/// A range of log offsets whose segment is gone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LostRange {
    pub from: u64,
    pub to: u64,
    /// The segment summary survived: versions are known and writes are safe.
    pub summary_known: bool,
    /// Events lost (from the summary, when known).
    pub events: Option<u64>,
    /// Some aggregates that had events there (from the summary, capped).
    pub aggregates_sample: Vec<String>,
    /// Aggregate versions could not be verified: writes stay blocked.
    pub blocks_writes: bool,
    /// The operator acknowledged the loss: reads skip the range.
    pub accepted: bool,
    /// The segment was tiered and S3 no longer has the object (found when it
    /// was read). `false`: it was gone from this node at boot.
    #[serde(default)]
    pub object_missing: bool,
}

/// Physical integrity of an exchange's log.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageHealth {
    /// `healthy`, `degraded` (lost ranges, writes allowed), `writes_blocked`
    /// or `loss_accepted` (every lost range acknowledged by the operator).
    pub state: String,
    pub lost: Vec<LostRange>,
    /// Closed segments still waiting for their summary (legacy logs).
    pub summaries_pending: u64,
}

/// Default retention of the idempotency index (1 hour).
pub const DEFAULT_IDEMPOTENCY_WINDOW_MS: u64 = 3_600_000;

impl ExchangeStorageOptions {
    /// Effective idempotency window (0 = disabled).
    pub fn idempotency_window(&self) -> u64 {
        self.idempotency_window_ms
            .unwrap_or(DEFAULT_IDEMPOTENCY_WINDOW_MS)
    }
}

/// Deduplication key of a publish: `x-message-id` scoped to its aggregate
/// (`None` = aggregate-less event, scoped to the exchange).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MessageKey {
    pub aggregate_id: Option<String>,
    pub message_id: String,
}

/// Event already persisted under a [`MessageKey`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MessageHit {
    pub global_offset: u64,
    pub version: Option<u64>,
    pub timestamp_ms: u64,
}

/// Whether an aggregate-less hit written at `timestamp_ms` is still inside
/// the dedup window at `now_ms`.
pub fn within_window(timestamp_ms: u64, window_ms: u64, now_ms: u64) -> bool {
    window_ms > 0 && now_ms.saturating_sub(timestamp_ms) < window_ms
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The log start of `exchange` and its retired versions as of that very
/// start, even while retention is moving it.
pub async fn start_and_floors(
    store: &dyn EventLogStore,
    exchange: &str,
) -> Result<(u64, Vec<(String, u64)>), StorageError> {
    let mut start = store.log_start(exchange).await?;
    loop {
        let floors = if start > 1 { store.retired_versions(exchange).await? } else { Vec::new() };
        let now = store.log_start(exchange).await?;
        if now == start {
            return Ok((start, floors));
        }
        start = now;
    }
}

#[async_trait]
pub trait EventLogStore: Send + Sync {
    /// Makes every append accepted so far durable. Only stores opened with
    /// lazy appends (the Raft state machine, whose Raft log is already
    /// durable) have anything to do: the others sync every append.
    async fn sync_all(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Prepares (or reopens) an exchange's log.
    async fn open_exchange(
        &self,
        exchange: &str,
        options: ExchangeStorageOptions,
    ) -> Result<(), StorageError>;

    /// Applies new options to an open exchange (affects only new batches).
    async fn configure(
        &self,
        exchange: &str,
        options: ExchangeStorageOptions,
    ) -> Result<(), StorageError>;

    /// Background recompression of closed segments (cold layer). Connectors
    /// without a cold tier simply return 0.
    async fn compact_cold(&self, _max_segments: usize) -> Result<usize, StorageError> {
        Ok(0)
    }

    /// Removes an exchange's log (exchange.delete).
    async fn delete_exchange(&self, exchange: &str) -> Result<(), StorageError>;

    /// Persists the batch (after `fsync`) assigning sequential `global_offset`s.
    /// Rejects with `VersionConflict` any non-contiguous version (defense in
    /// depth beyond the `ExchangeActor`'s `VersionGuard`).
    async fn append(
        &self,
        exchange: &str,
        batch: Vec<NewEvent>,
    ) -> Result<Vec<AppendReceipt>, StorageError>;

    /// Reads up to `limit` events with `global_offset >= from_offset`.
    async fn read_from(
        &self,
        exchange: &str,
        from_offset: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError>;

    /// Point reads of `offsets` (any order, gaps allowed), for deliveries:
    /// one result per offset, in the same order; `None` = no such event.
    /// May answer only the first ones, at least one, to bound the memory a
    /// call holds: the caller asks again for the rest.
    async fn read_many(&self, exchange: &str, offsets: &[u64]) -> Vec<Result<Option<StoredEvent>, StorageError>> {
        let mut out = Vec::with_capacity(offsets.len());
        for &o in offsets {
            let r = self.read_from(exchange, o, 1).await;
            out.push(r.map(|v| v.into_iter().find(|e| e.global_offset == o)));
        }
        out
    }

    /// Current version of an aggregate (`VersionGuard` fallback).
    async fn latest_version(
        &self,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<Option<u64>, StorageError>;

    /// Highest written `global_offset` (0 = empty log; offsets start at 1).
    async fn latest_global_offset(&self, exchange: &str) -> Result<u64, StorageError>;

    /// Retention: deletes the events with `global_offset < before` (a
    /// connector may keep more, e.g. whole segments) and returns the new
    /// first offset of the log. Aggregate versions of deleted events stay
    /// known, so the version guard never reuses a version. Reads below the
    /// log start skip to it (deleted on purpose, not lost). `before` may be
    /// one past the head: the log is then empty and offsets keep counting.
    async fn truncate_before(&self, _exchange: &str, _before: u64) -> Result<u64, StorageError> {
        Err(StorageError::Unsupported("retention is not supported by this connector".into()))
    }

    /// Drops every local event and restarts the log empty at `start`
    /// (a Raft replica catching up past events that retention already
    /// deleted on the leader). Aggregate versions are kept.
    async fn reset_log(&self, _exchange: &str, _start: u64) -> Result<(), StorageError> {
        Err(StorageError::Unsupported("reset_log is not supported by this connector".into()))
    }

    /// Versions of the aggregates as of `log_start - 1`: the highest
    /// version each aggregate reached in events no longer stored (retention
    /// or `reset_log`). Backups and Raft snapshots carry them so a log
    /// restored from `log_start > 1` still rejects reused versions and
    /// accepts the next ones. Never answers with versions of a truncation
    /// whose new `log_start` is not visible yet (see [`start_and_floors`]).
    async fn retired_versions(&self, _exchange: &str) -> Result<Vec<(String, u64)>, StorageError> {
        Ok(vec![])
    }

    /// Raises the version floor of aggregates (inverse of
    /// `retired_versions`): called on an open, still-empty log before the
    /// first restored event is appended. Never lowers a version.
    async fn seed_versions(&self, _exchange: &str, versions: &[(String, u64)]) -> Result<(), StorageError> {
        if versions.is_empty() {
            return Ok(());
        }
        Err(StorageError::Unsupported("seed_versions is not supported by this connector".into()))
    }

    /// Returns once a read of this store sees every write that was confirmed
    /// before the call, or fails if that cannot be known. A replicated store
    /// asks a quorum, and answers with the log index that covers those writes.
    async fn confirm_reads(&self) -> Result<u64, StorageError> {
        Ok(0)
    }

    /// First offset still stored (1 until retention deletes something).
    async fn log_start(&self, _exchange: &str) -> Result<u64, StorageError> {
        Ok(1)
    }

    /// `(first offset, last offset, bytes)` of each stored unit (segment),
    /// oldest first. Empty if the connector has no such units.
    async fn segment_sizes(&self, _exchange: &str) -> Result<Vec<(u64, u64, u64)>, StorageError> {
        Ok(vec![])
    }

    /// Size-based retention: the first offset to keep so that the log fits
    /// in `max` bytes, or the log start if it already does. The newest unit
    /// (segment or event) stays, whatever its size. The search stops at
    /// `until`, past which the caller will not delete anyway.
    async fn first_within_size(&self, exchange: &str, max: u64, until: u64) -> Result<u64, StorageError> {
        let sizes = self.segment_sizes(exchange).await?;
        let mut total: u64 = sizes.iter().map(|(_, _, b)| b).sum();
        let mut keep = self.log_start(exchange).await?;
        for (_, last, b) in sizes.iter().take(sizes.len().saturating_sub(1)) {
            if total <= max || keep >= until {
                break;
            }
            total -= b;
            keep = keep.max(last + 1);
        }
        Ok(keep)
    }

    /// Physical integrity of the exchange's log (`None` = not tracked by
    /// this connector).
    async fn storage_health(&self, _exchange: &str) -> Result<Option<StorageHealth>, StorageError> {
        Ok(None)
    }

    /// Operator acknowledgement of every lost range of the exchange: reads
    /// skip them and writes are unblocked.
    async fn accept_data_loss(&self, _exchange: &str) -> Result<StorageHealth, StorageError> {
        Err(StorageError::Unsupported(
            "this connector does not track lost log ranges".into(),
        ))
    }

    /// Persistent idempotency index: for each key, the event already written
    /// with that `x-message-id` (`None` if unknown), matched at least within
    /// `window_ms` (0 = never). Connectors keep the index bounded by time
    /// (size = throughput x window, not log size). Dead-letter copies are
    /// never matched.
    ///
    /// The default implementation scans the whole log (correct but slow);
    /// every bundled connector overrides it with an index.
    async fn find_message_ids(
        &self,
        exchange: &str,
        keys: &[MessageKey],
        window_ms: u64,
    ) -> Result<Vec<Option<MessageHit>>, StorageError> {
        let mut out = vec![None; keys.len()];
        if keys.is_empty() {
            return Ok(out);
        }
        let now = now_ms();
        let mut cursor = 1;
        loop {
            let page = self.read_from(exchange, cursor, 1024).await?;
            let Some(last) = page.last() else { break };
            cursor = last.global_offset + 1;
            for e in page.iter().filter(|e| !e.dead_letter_copy) {
                let Some(m) = &e.message_id else { continue };
                for (i, k) in keys.iter().enumerate() {
                    if out[i].is_none()
                        && &k.message_id == m
                        && k.aggregate_id == e.aggregate_id
                        && within_window(e.timestamp_ms, window_ms, now)
                    {
                        out[i] = Some(MessageHit {
                            global_offset: e.global_offset,
                            version: e.version,
                            timestamp_ms: e.timestamp_ms,
                        });
                    }
                }
            }
        }
        Ok(out)
    }

    /// `ReadAggregate`: events of one aggregate with `version >= from_version`,
    /// in version order. The default implementation scans the whole log;
    /// connectors with an aggregate index override it.
    async fn read_aggregate(
        &self,
        exchange: &str,
        aggregate_id: &str,
        from_version: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError> {
        let mut out = Vec::new();
        let mut cursor = 1;
        loop {
            let page = self.read_from(exchange, cursor, 1024).await?;
            let Some(last) = page.last() else { break };
            cursor = last.global_offset + 1;
            out.extend(page.into_iter().filter(|e| {
                !e.dead_letter_copy
                    && e.aggregate_id.as_deref() == Some(aggregate_id)
                    && e.version.unwrap_or(0) >= from_version
            }));
            if out.len() >= limit {
                break;
            }
        }
        out.truncate(limit);
        Ok(out)
    }

    /// Stores the latest snapshot of an aggregate.
    async fn save_snapshot(
        &self,
        _exchange: &str,
        _aggregate_id: &str,
        _snapshot: AggregateSnapshot,
    ) -> Result<(), StorageError> {
        Err(StorageError::Io(
            "snapshots not supported by this connector".into(),
        ))
    }

    async fn load_snapshot(
        &self,
        _exchange: &str,
        _aggregate_id: &str,
    ) -> Result<Option<AggregateSnapshot>, StorageError> {
        Ok(None)
    }
}

/// State of an aggregate within a queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AggregateQueueState {
    Active,
    Quarantined,
    DrainingDLQ,
}

/// Durable queue transitions (written before advancing the state machine;
/// each one is idempotent so it can be replayed over a snapshot).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum QueueStateChange {
    /// Confirmed ACK: advances the `(exchange, aggregate)` cursor.
    Ack {
        exchange: String,
        aggregate_id: String,
        offset: u64,
    },
    /// Absolute `retry_count` value of the event.
    Retry {
        exchange: String,
        offset: u64,
        count: u32,
    },
    AggregateState {
        aggregate_id: String,
        state: AggregateQueueState,
    },
    /// Event moved to the DLQ (pointer kept for redrive).
    DeadLettered {
        aggregate_id: String,
        exchange: String,
        offset: u64,
        version: u64,
        reason: String,
        retry_count: u32,
    },
    /// Copy of the event confirmed on the `x-dead-letter-exchange`.
    DeadLetterCopied { exchange: String, offset: u64 },
    /// Event successfully reprocessed during the redrive.
    DlqEntryDone {
        aggregate_id: String,
        exchange: String,
        offset: u64,
    },
    /// Every event of the exchange below `offset` has already been handled.
    Checkpoint { exchange: String, offset: u64 },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DlqEntry {
    pub exchange: String,
    pub offset: u64,
    pub version: u64,
    pub reason: String,
    pub retry_count: u32,
    pub copied: bool,
}

/// Durable reconstructed state of a queue.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct QueueRecoveredState {
    /// `(exchange, aggregate_id) -> last confirmed offset`.
    pub ack_cursors: HashMap<(String, String), u64>,
    /// `(exchange, offset) -> retry_count`.
    pub retries: HashMap<(String, u64), u32>,
    /// Only aggregates outside the `Active` state.
    pub aggregate_states: HashMap<String, AggregateQueueState>,
    /// DLQ pointers per aggregate (offset order).
    pub dlq_entries: HashMap<String, Vec<DlqEntry>>,
    pub checkpoints: HashMap<String, u64>,
}

impl QueueRecoveredState {
    /// Transitions that rebuild this state on an empty queue store
    /// (snapshot install, restore).
    pub fn into_changes(self) -> Vec<QueueStateChange> {
        let mut changes = Vec::new();
        for ((exchange, aggregate_id), offset) in self.ack_cursors {
            changes.push(QueueStateChange::Ack {
                exchange,
                aggregate_id,
                offset,
            });
        }
        for ((exchange, offset), count) in self.retries {
            changes.push(QueueStateChange::Retry {
                exchange,
                offset,
                count,
            });
        }
        for (aggregate_id, state) in self.aggregate_states {
            changes.push(QueueStateChange::AggregateState {
                aggregate_id,
                state,
            });
        }
        for (aggregate_id, list) in self.dlq_entries {
            for e in list {
                changes.push(QueueStateChange::DeadLettered {
                    aggregate_id: aggregate_id.clone(),
                    exchange: e.exchange.clone(),
                    offset: e.offset,
                    version: e.version,
                    reason: e.reason,
                    retry_count: e.retry_count,
                });
                if e.copied {
                    changes.push(QueueStateChange::DeadLetterCopied {
                        exchange: e.exchange,
                        offset: e.offset,
                    });
                }
            }
        }
        for (exchange, offset) in self.checkpoints {
            changes.push(QueueStateChange::Checkpoint { exchange, offset });
        }
        changes
    }

    /// Applies a transition (idempotent).
    pub fn apply(&mut self, change: &QueueStateChange) {
        match change {
            QueueStateChange::Ack {
                exchange,
                aggregate_id,
                offset,
            } => {
                let cur = self
                    .ack_cursors
                    .entry((exchange.clone(), aggregate_id.clone()))
                    .or_insert(0);
                *cur = (*cur).max(*offset);
                self.retries.remove(&(exchange.clone(), *offset));
            }
            QueueStateChange::Retry {
                exchange,
                offset,
                count,
            } => {
                if *count == 0 {
                    self.retries.remove(&(exchange.clone(), *offset));
                } else {
                    self.retries.insert((exchange.clone(), *offset), *count);
                }
            }
            QueueStateChange::AggregateState {
                aggregate_id,
                state,
            } => {
                if *state == AggregateQueueState::Active {
                    self.aggregate_states.remove(aggregate_id);
                } else {
                    self.aggregate_states.insert(aggregate_id.clone(), *state);
                }
            }
            QueueStateChange::DeadLettered {
                aggregate_id,
                exchange,
                offset,
                version,
                reason,
                retry_count,
            } => {
                self.retries.remove(&(exchange.clone(), *offset));
                let list = self.dlq_entries.entry(aggregate_id.clone()).or_default();
                if let Some(e) = list
                    .iter_mut()
                    .find(|e| e.exchange == *exchange && e.offset == *offset)
                {
                    e.reason = reason.clone();
                    e.retry_count = *retry_count;
                    e.copied = false;
                } else {
                    list.push(DlqEntry {
                        exchange: exchange.clone(),
                        offset: *offset,
                        version: *version,
                        reason: reason.clone(),
                        retry_count: *retry_count,
                        copied: false,
                    });
                    list.sort_by_key(|e| (e.version, e.offset));
                }
            }
            QueueStateChange::DeadLetterCopied { exchange, offset } => {
                for list in self.dlq_entries.values_mut() {
                    if let Some(e) = list
                        .iter_mut()
                        .find(|e| e.exchange == *exchange && e.offset == *offset)
                    {
                        e.copied = true;
                    }
                }
            }
            QueueStateChange::DlqEntryDone {
                aggregate_id,
                exchange,
                offset,
            } => {
                if let Some(list) = self.dlq_entries.get_mut(aggregate_id) {
                    list.retain(|e| !(e.exchange == *exchange && e.offset == *offset));
                    if list.is_empty() {
                        self.dlq_entries.remove(aggregate_id);
                    }
                }
            }
            QueueStateChange::Checkpoint { exchange, offset } => {
                let cur = self.checkpoints.entry(exchange.clone()).or_insert(0);
                *cur = (*cur).max(*offset);
                let cp = *cur;
                prune_cursors(&mut self.ack_cursors, exchange, cp);
            }
        }
    }

    /// Drops the ACK cursors below their exchange's checkpoint (state
    /// written before cursors were pruned on every checkpoint).
    pub fn prune_below_checkpoints(&mut self) {
        let checkpoints = &self.checkpoints;
        self.ack_cursors.retain(|(ex, _), off| {
            checkpoints.get(ex).is_none_or(|&cp| *off >= cp)
        });
    }
}

/// Drops the ACK cursors of `exchange` below its checkpoint.
///
/// A cursor only filters pointers at or below its offset, and nothing that
/// feeds a queue brings offsets below the checkpoint again: the boot scan
/// starts at it, paging starts above it and live events are newer. Those
/// cursors would never drop anything, and keeping them costs one entry per
/// aggregate ever consumed (#47). A replay (`x-replay-from`) below the
/// checkpoint therefore delivers every matching event, as documented.
pub fn prune_cursors(cursors: &mut HashMap<(String, String), u64>, exchange: &str, checkpoint: u64) {
    cursors.retain(|(ex, _), off| !(ex == exchange && *off < checkpoint));
}

#[async_trait]
pub trait QueueStateStore: Send + Sync {
    /// Makes every transition applied so far durable (see
    /// [`EventLogStore::sync_all`]).
    async fn sync_all(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Atomically writes (with `fsync`) a batch of transitions — *group commit*.
    async fn apply(&self, queue: &str, changes: Vec<QueueStateChange>) -> Result<(), StorageError>;

    async fn load_recovered_state(&self, queue: &str) -> Result<QueueRecoveredState, StorageError>;

    /// Removes all state of a queue (queue.delete).
    async fn delete_queue(&self, queue: &str) -> Result<(), StorageError>;

    async fn commit_ack(
        &self,
        queue: &str,
        exchange: &str,
        offset: u64,
        agg_id: &str,
    ) -> Result<(), StorageError> {
        self.apply(
            queue,
            vec![QueueStateChange::Ack {
                exchange: exchange.into(),
                aggregate_id: agg_id.into(),
                offset,
            }],
        )
        .await
    }

    async fn record_retry(
        &self,
        queue: &str,
        exchange: &str,
        offset: u64,
        count: u32,
    ) -> Result<(), StorageError> {
        self.apply(
            queue,
            vec![QueueStateChange::Retry {
                exchange: exchange.into(),
                offset,
                count,
            }],
        )
        .await
    }

    async fn set_aggregate_state(
        &self,
        queue: &str,
        agg_id: &str,
        state: AggregateQueueState,
    ) -> Result<(), StorageError> {
        self.apply(
            queue,
            vec![QueueStateChange::AggregateState {
                aggregate_id: agg_id.into(),
                state,
            }],
        )
        .await
    }
}

/// Persisted topology definitions (local equivalent of "Group 0").
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExchangeDef {
    pub name: String,
    pub kind: ExchangeKind,
    pub durable: bool,
    pub auto_delete: bool,
    pub internal: bool,
    pub arguments: HeaderMap,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueueDef {
    pub name: String,
    pub durable: bool,
    pub exclusive: bool,
    pub auto_delete: bool,
    pub arguments: HeaderMap,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BindingDef {
    pub exchange: String,
    pub queue: String,
    pub binding_key: String,
    pub arguments: HeaderMap,
    /// First `global_offset` covered by the binding (`x-replay-from` or the
    /// exchange head + 1 at bind time).
    pub start_offset: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TopologySnapshot {
    pub exchanges: Vec<ExchangeDef>,
    pub queues: Vec<QueueDef>,
    pub bindings: Vec<BindingDef>,
}

#[async_trait]
pub trait TopologyStore: Send + Sync {
    async fn load(&self) -> Result<TopologySnapshot, StorageError>;
    async fn save(&self, snapshot: &TopologySnapshot) -> Result<(), StorageError>;
}
