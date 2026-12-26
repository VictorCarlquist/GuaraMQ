//! **`embedded_kv`** connector (redb, pure-Rust B-tree) — Phase 2.
//!
//! A single embedded database file (`data/kv/guaramq.redb`) holds events,
//! the aggregate index, snapshots, queue state and topology, removing the
//! manual maintenance of `.idx`, `aggregate_idx` and `queue_state.wal` while
//! keeping a fast local disk. Every write transaction commits with
//! `Durability::Immediate` (fsync) before returning.
//!
//! It is also the state backend of the `hybrid` connector (fs_log events +
//! KV queue state/topology).

use super::log_size::{Counted, LogSizes};
use crate::storage::traits::{
    AggregateQueueState, AggregateSnapshot, AppendReceipt, DlqEntry, EventLogStore,
    ExchangeStorageOptions, MessageHit, MessageKey, NewEvent, QueueRecoveredState, QueueStateChange, QueueStateStore,
    StorageError, StoredEvent, TopologySnapshot, TopologyStore, within_window,
};
use async_trait::async_trait;
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

const EXCHANGES: TableDefinition<&str, u64> = TableDefinition::new("exchanges"); // -> last offset
/// First offset still stored per exchange (retention).
const LOG_START: TableDefinition<&str, u64> = TableDefinition::new("log_start");
const EVENTS: TableDefinition<(&str, u64), &[u8]> = TableDefinition::new("events");
const VERSIONS: TableDefinition<(&str, &str), u64> = TableDefinition::new("versions");
const AGG_EVENTS: TableDefinition<(&str, &str, u64), u64> =
    TableDefinition::new("aggregate_events");
/// `(exchange, scope, message_id) -> (global_offset, version or 0, timestamp_ms)`
/// for message ids written within the exchange's `x-idempotency-window-ms`;
/// scope is `"a" + aggregate_id`, or `""` for aggregate-less events.
const MSG_IDS: TableDefinition<(&str, &str, &str), (u64, u64, u64)> =
    TableDefinition::new("message_ids_v3");
/// `(exchange, timestamp_ms, global_offset) -> (scope, message_id)`: pruning order.
const MSG_BY_TIME: TableDefinition<(&str, u64, u64), (&str, &str)> =
    TableDefinition::new("message_ids_by_time_v3");
/// Exchanges whose message-id index already follows the windowed layout.
const MSG_READY: TableDefinition<&str, u64> = TableDefinition::new("message_ids_ready");
/// Idempotency tables of earlier layouts (unbounded), dropped on open.
const LEGACY_MSG_TABLES: [&str; 3] = ["message_ids", "lane_message_ids", "lane_message_time"];
/// Message-id pruning runs every this many appends per store.
const PRUNE_EVERY: u64 = 256;
const PRUNE_BATCH: usize = 100_000;
const SNAPSHOTS: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("snapshots");
const Q_CURSORS: TableDefinition<(&str, &str, &str), u64> = TableDefinition::new("queue_cursors");
const Q_RETRIES: TableDefinition<(&str, &str, u64), u32> = TableDefinition::new("queue_retries");
const Q_STATES: TableDefinition<(&str, &str), u8> = TableDefinition::new("queue_state");
const Q_DLQ: TableDefinition<(&str, &str, u64), &[u8]> = TableDefinition::new("queue_dlq");
const Q_CHECKPOINTS: TableDefinition<(&str, &str), u64> = TableDefinition::new("queue_checkpoints");
const TOPOLOGY: TableDefinition<&str, &[u8]> = TableDefinition::new("topology");

fn kv_err(e: impl std::fmt::Display) -> StorageError {
    StorageError::Io(format!("embedded_kv: {e}"))
}

fn codec_err(e: impl std::fmt::Display) -> StorageError {
    StorageError::Codec(e.to_string())
}

#[derive(Serialize, Deserialize)]
struct EventRecord {
    timestamp_ms: u64,
    aggregate_id: Option<String>,
    version: Option<u64>,
    message_id: Option<String>,
    routing_key: String,
    properties: crate::core::message::MessageProperties,
    payload: Vec<u8>,
    dead_letter_copy: bool,
}

#[derive(Serialize, Deserialize)]
struct DlqRecord {
    aggregate_id: String,
    entry: DlqEntry,
}

/// Shared handle to the embedded database.
#[derive(Clone)]
pub struct KvDb {
    db: Arc<Database>,
}

impl KvDb {
    pub fn open(dir: &Path) -> Result<Self, StorageError> {
        Self::open_with_cache(dir, 128 * 1024 * 1024)
    }

    /// Opens with an explicit page-cache budget (Multi-Raft splits one
    /// budget among the groups of a node).
    pub fn open_with_cache(dir: &Path, cache_bytes: usize) -> Result<Self, StorageError> {
        std::fs::create_dir_all(dir)?;
        let db = Database::builder()
            .set_cache_size(cache_bytes.max(1024 * 1024))
            .create(dir.join("guaramq.redb"))
            .map_err(kv_err)?;
        let tx = db.begin_write().map_err(kv_err)?;
        {
            tx.open_table(EXCHANGES).map_err(kv_err)?;
            tx.open_table(EVENTS).map_err(kv_err)?;
            tx.open_table(VERSIONS).map_err(kv_err)?;
            tx.open_table(AGG_EVENTS).map_err(kv_err)?;
            for name in LEGACY_MSG_TABLES {
                tx.delete_table(TableDefinition::<&str, u64>::new(name))
                    .map_err(kv_err)?;
            }
            tx.open_table(MSG_IDS).map_err(kv_err)?;
            tx.open_table(MSG_BY_TIME).map_err(kv_err)?;
            tx.open_table(MSG_READY).map_err(kv_err)?;
            tx.open_table(LOG_START).map_err(kv_err)?;
            tx.open_table(SNAPSHOTS).map_err(kv_err)?;
            tx.open_table(Q_CURSORS).map_err(kv_err)?;
            tx.open_table(Q_RETRIES).map_err(kv_err)?;
            tx.open_table(Q_STATES).map_err(kv_err)?;
            tx.open_table(Q_DLQ).map_err(kv_err)?;
            tx.open_table(Q_CHECKPOINTS).map_err(kv_err)?;
            tx.open_table(TOPOLOGY).map_err(kv_err)?;
        }
        tx.commit().map_err(kv_err)?;
        Ok(Self { db: Arc::new(db) })
    }

    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Database) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, StorageError> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || f(&db))
            .await
            .map_err(|e| StorageError::Io(format!("I/O task failed: {e}")))?
    }
}

fn decode_event(exchange_offset: u64, bytes: &[u8]) -> Result<StoredEvent, StorageError> {
    let r: EventRecord = postcard::from_bytes(bytes).map_err(codec_err)?;
    Ok(StoredEvent {
        global_offset: exchange_offset,
        timestamp_ms: r.timestamp_ms,
        aggregate_id: r.aggregate_id,
        version: r.version,
        message_id: r.message_id,
        routing_key: r.routing_key,
        properties: r.properties,
        payload: r.payload.into(),
        dead_letter_copy: r.dead_letter_copy,
    })
}

fn scope_of(aggregate_id: Option<&str>) -> String {
    aggregate_id.map(|a| format!("a{a}")).unwrap_or_default()
}

type IdTable<'t> = redb::Table<'t, (&'static str, &'static str, &'static str), (u64, u64, u64)>;
type TimeTable<'t> = redb::Table<'t, (&'static str, u64, u64), (&'static str, &'static str)>;

/// Indexes an event's message id if it is still inside the window.
#[allow(clippy::too_many_arguments)]
fn insert_message_id(
    ids: &mut IdTable<'_>,
    by_time: &mut TimeTable<'_>,
    exchange: &str,
    aggregate_id: &Option<String>,
    version: Option<u64>,
    message_id: Option<&str>,
    dead_letter_copy: bool,
    offset: u64,
    timestamp_ms: u64,
    window_ms: u64,
    now_ms: u64,
    keep_existing: bool,
) -> Result<(), StorageError> {
    let Some(m) = message_id else {
        return Ok(());
    };
    if dead_letter_copy
        || (aggregate_id.is_some() && version.is_none())
        || !within_window(timestamp_ms, window_ms, now_ms)
    {
        return Ok(());
    }
    let scope = scope_of(aggregate_id.as_deref());
    if keep_existing && ids.get((exchange, scope.as_str(), m)).map_err(kv_err)?.is_some() {
        return Ok(());
    }
    let old = ids
        .insert(
            (exchange, scope.as_str(), m),
            (offset, version.unwrap_or(0), timestamp_ms),
        )
        .map_err(kv_err)?
        .map(|g| g.value());
    if let Some((old_off, _, old_ts)) = old {
        by_time
            .remove((exchange, old_ts, old_off))
            .map_err(kv_err)?;
    }
    by_time
        .insert((exchange, timestamp_ms, offset), (scope.as_str(), m))
        .map_err(kv_err)?;
    Ok(())
}

/// Removes the exchange's message ids written before `now - window`.
fn prune_message_ids(
    ids: &mut IdTable<'_>,
    by_time: &mut TimeTable<'_>,
    exchange: &str,
    window_ms: u64,
    now_ms: u64,
) -> Result<(), StorageError> {
    let cutoff = if window_ms == 0 {
        u64::MAX
    } else {
        now_ms.saturating_sub(window_ms)
    };
    let expired: Vec<(u64, u64, String, String)> = by_time
        .range((exchange, 0, 0)..(exchange, cutoff, 0))
        .map_err(kv_err)?
        .take(PRUNE_BATCH)
        .map(|r| {
            r.map(|(k, v)| {
                let (_, ts, off) = k.value();
                let (scope, m) = v.value();
                (ts, off, scope.to_string(), m.to_string())
            })
            .map_err(kv_err)
        })
        .collect::<Result<_, _>>()?;
    for (ts, off, scope, m) in expired {
        by_time.remove((exchange, ts, off)).map_err(kv_err)?;
        let key = (exchange, scope.as_str(), m.as_str());
        let current = ids.get(key).map_err(kv_err)?.map(|g| g.value());
        if current.is_some_and(|(o, _, t)| (o, t) == (off, ts)) {
            ids.remove(key).map_err(kv_err)?;
        }
    }
    Ok(())
}

/// `EventLogStore` over redb.
pub struct KvEventLog {
    kv: KvDb,
    /// `x-idempotency-window-ms` per open exchange.
    windows: std::sync::RwLock<HashMap<String, u64>>,
    appends: std::sync::atomic::AtomicU64,
    sizes: Arc<LogSizes>,
}

impl KvEventLog {
    pub fn new(kv: KvDb) -> Self {
        Self {
            kv,
            windows: std::sync::RwLock::new(HashMap::new()),
            appends: std::sync::atomic::AtomicU64::new(0),
            sizes: Default::default(),
        }
    }

    fn window_of(&self, exchange: &str) -> u64 {
        self.windows
            .read()
            .unwrap()
            .get(exchange)
            .copied()
            .unwrap_or(crate::storage::traits::DEFAULT_IDEMPOTENCY_WINDOW_MS)
    }
}

fn require_exchange(db: &Database, exchange: &str) -> Result<u64, StorageError> {
    let tx = db.begin_read().map_err(kv_err)?;
    let t = tx.open_table(EXCHANGES).map_err(kv_err)?;
    t.get(exchange)
        .map_err(kv_err)?
        .map(|v| v.value())
        .ok_or_else(|| StorageError::ExchangeNotFound(exchange.into()))
}

#[async_trait]
impl EventLogStore for KvEventLog {
    async fn open_exchange(
        &self,
        exchange: &str,
        o: ExchangeStorageOptions,
    ) -> Result<(), StorageError> {
        self.windows
            .write()
            .unwrap()
            .insert(exchange.to_string(), o.idempotency_window());
        self.sizes.forget(exchange);
        let ex = exchange.to_string();
        let window = o.idempotency_window();
        let now = crate::storage::traits::now_ms();
        self.kv
            .run(move |db| {
                let e = ex.as_str();
                let tx = db.begin_write().map_err(kv_err)?;
                {
                    let mut t = tx.open_table(EXCHANGES).map_err(kv_err)?;
                    if t.get(e).map_err(kv_err)?.is_none() {
                        t.insert(e, 0).map_err(kv_err)?;
                    }
                    let mut ready = tx.open_table(MSG_READY).map_err(kv_err)?;
                    if ready.get(e).map_err(kv_err)?.is_none() {
                        // Upgrade: index the message ids of the log tail that
                        // is still inside the window (newest first).
                        let events = tx.open_table(EVENTS).map_err(kv_err)?;
                        let mut ids = tx.open_table(MSG_IDS).map_err(kv_err)?;
                        let mut by_time = tx.open_table(MSG_BY_TIME).map_err(kv_err)?;
                        for item in events.range((e, 0)..=(e, u64::MAX)).map_err(kv_err)?.rev() {
                            let (k, v) = item.map_err(kv_err)?;
                            let ev = decode_event(k.value().1, v.value())?;
                            if !within_window(ev.timestamp_ms, window, now) {
                                break;
                            }
                            insert_message_id(
                                &mut ids,
                                &mut by_time,
                                e,
                                &ev.aggregate_id,
                                ev.version,
                                ev.message_id.as_deref(),
                                ev.dead_letter_copy,
                                ev.global_offset,
                                ev.timestamp_ms,
                                window,
                                now,
                                true, // newest first: the latest write wins
                            )?;
                        }
                        ready.insert(e, 3).map_err(kv_err)?;
                    }
                }
                tx.commit().map_err(kv_err)
            })
            .await
    }

    async fn configure(
        &self,
        exchange: &str,
        o: ExchangeStorageOptions,
    ) -> Result<(), StorageError> {
        let ex = exchange.to_string();
        self.kv
            .run(move |db| require_exchange(db, &ex).map(|_| ()))
            .await?;
        self.windows
            .write()
            .unwrap()
            .insert(exchange.to_string(), o.idempotency_window());
        Ok(())
    }

    async fn delete_exchange(&self, exchange: &str) -> Result<(), StorageError> {
        let ex = exchange.to_string();
        self.kv
            .run(move |db| {
                let tx = db.begin_write().map_err(kv_err)?;
                {
                    let e = ex.as_str();
                    tx.open_table(EXCHANGES)
                        .map_err(kv_err)?
                        .remove(e)
                        .map_err(kv_err)?;
                    tx.open_table(EVENTS)
                        .map_err(kv_err)?
                        .retain_in((e, 0)..=(e, u64::MAX), |_, _| false)
                        .map_err(kv_err)?;
                    tx.open_table(VERSIONS)
                        .map_err(kv_err)?
                        .retain(|(x, _), _| x != e)
                        .map_err(kv_err)?;
                    tx.open_table(AGG_EVENTS)
                        .map_err(kv_err)?
                        .retain(|(x, _, _), _| x != e)
                        .map_err(kv_err)?;
                    tx.open_table(MSG_IDS)
                        .map_err(kv_err)?
                        .retain(|(x, _, _), _| x != e)
                        .map_err(kv_err)?;
                    tx.open_table(MSG_BY_TIME)
                        .map_err(kv_err)?
                        .retain(|(x, _, _), _| x != e)
                        .map_err(kv_err)?;
                    tx.open_table(MSG_READY)
                        .map_err(kv_err)?
                        .remove(e)
                        .map_err(kv_err)?;
                    tx.open_table(LOG_START)
                        .map_err(kv_err)?
                        .remove(e)
                        .map_err(kv_err)?;
                    tx.open_table(SNAPSHOTS)
                        .map_err(kv_err)?
                        .retain(|(x, _), _| x != e)
                        .map_err(kv_err)?;
                }
                tx.commit().map_err(kv_err)
            })
            .await?;
        self.sizes.forget(exchange);
        Ok(())
    }

    async fn append(
        &self,
        exchange: &str,
        batch: Vec<NewEvent>,
    ) -> Result<Vec<AppendReceipt>, StorageError> {
        if batch.is_empty() {
            return Ok(vec![]);
        }
        let ex = exchange.to_string();
        let window = self.window_of(exchange);
        let prune = (self
            .appends
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1)
            .is_multiple_of(PRUNE_EVERY);
        let now = crate::storage::traits::now_ms();
        self.kv
            .run(move |db| {
                let e = ex.as_str();
                // redb has a single writer: the transaction serializes offsets.
                let tx = db.begin_write().map_err(kv_err)?;
                let receipts;
                {
                    let mut exchanges = tx.open_table(EXCHANGES).map_err(kv_err)?;
                    let last = exchanges
                        .get(e)
                        .map_err(kv_err)?
                        .map(|v| v.value())
                        .ok_or_else(|| StorageError::ExchangeNotFound(e.into()))?;
                    let mut events = tx.open_table(EVENTS).map_err(kv_err)?;
                    let mut versions = tx.open_table(VERSIONS).map_err(kv_err)?;
                    let mut agg_events = tx.open_table(AGG_EVENTS).map_err(kv_err)?;
                    let mut ids = tx.open_table(MSG_IDS).map_err(kv_err)?;
                    let mut by_time = tx.open_table(MSG_BY_TIME).map_err(kv_err)?;
                    let mut out = Vec::with_capacity(batch.len());
                    for (i, ev) in batch.into_iter().enumerate() {
                        let off = last + 1 + i as u64;
                        if !ev.dead_letter_copy
                            && let (Some(a), Some(v)) = (&ev.aggregate_id, ev.version)
                        {
                            let cur = versions
                                .get((e, a.as_str()))
                                .map_err(kv_err)?
                                .map(|g| g.value())
                                .unwrap_or(0);
                            if v != cur + 1 {
                                return Err(StorageError::VersionConflict {
                                    aggregate_id: a.clone(),
                                    expected: v.saturating_sub(1),
                                    current: cur,
                                });
                            }
                            versions.insert((e, a.as_str()), v).map_err(kv_err)?;
                            agg_events.insert((e, a.as_str(), v), off).map_err(kv_err)?;
                        }
                        insert_message_id(
                            &mut ids,
                            &mut by_time,
                            e,
                            &ev.aggregate_id,
                            ev.version,
                            ev.message_id.as_deref(),
                            ev.dead_letter_copy,
                            off,
                            ev.timestamp_ms,
                            window,
                            now,
                            false,
                        )?;
                        let rec = EventRecord {
                            timestamp_ms: ev.timestamp_ms,
                            aggregate_id: ev.aggregate_id,
                            version: ev.version,
                            message_id: ev.message_id,
                            routing_key: ev.routing_key,
                            properties: ev.properties,
                            payload: ev.payload.to_vec(),
                            dead_letter_copy: ev.dead_letter_copy,
                        };
                        let bytes = postcard::to_stdvec(&rec).map_err(codec_err)?;
                        events.insert((e, off), bytes.as_slice()).map_err(kv_err)?;
                        out.push(AppendReceipt { global_offset: off });
                    }
                    exchanges
                        .insert(e, last + out.len() as u64)
                        .map_err(kv_err)?;
                    if prune {
                        prune_message_ids(&mut ids, &mut by_time, e, window, now)?;
                    }
                    receipts = out;
                }
                // A failed (aborted) transaction leaves no trace.
                tx.commit().map_err(kv_err)?;
                Ok(receipts)
            })
            .await
    }

    async fn read_from(
        &self,
        exchange: &str,
        from_offset: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError> {
        let ex = exchange.to_string();
        self.kv
            .run(move |db| {
                require_exchange(db, &ex)?;
                let tx = db.begin_read().map_err(kv_err)?;
                let t = tx.open_table(EVENTS).map_err(kv_err)?;
                let mut out = Vec::new();
                for item in t
                    .range((ex.as_str(), from_offset.max(1))..=(ex.as_str(), u64::MAX))
                    .map_err(kv_err)?
                {
                    let (k, v) = item.map_err(kv_err)?;
                    out.push(decode_event(k.value().1, v.value())?);
                    if out.len() >= limit {
                        break;
                    }
                }
                Ok(out)
            })
            .await
    }

    async fn latest_version(
        &self,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<Option<u64>, StorageError> {
        let (ex, agg) = (exchange.to_string(), aggregate_id.to_string());
        self.kv
            .run(move |db| {
                let tx = db.begin_read().map_err(kv_err)?;
                let t = tx.open_table(VERSIONS).map_err(kv_err)?;
                Ok(t.get((ex.as_str(), agg.as_str()))
                    .map_err(kv_err)?
                    .map(|v| v.value()))
            })
            .await
    }

    async fn latest_global_offset(&self, exchange: &str) -> Result<u64, StorageError> {
        let ex = exchange.to_string();
        self.kv.run(move |db| require_exchange(db, &ex)).await
    }

    /// Deletes events below `before` (and their index entries); versions
    /// stay in `VERSIONS`, so the guard never reuses them.
    async fn truncate_before(&self, exchange: &str, before: u64) -> Result<u64, StorageError> {
        let ex = exchange.to_string();
        let sizes = self.sizes.clone();
        self.kv
            .run(move |db| {
                let e = ex.as_str();
                let tx = db.begin_write().map_err(kv_err)?;
                let (start, old_start);
                let mut bytes = 0;
                {
                    let last = tx
                        .open_table(EXCHANGES)
                        .map_err(kv_err)?
                        .get(e)
                        .map_err(kv_err)?
                        .map(|v| v.value())
                        .ok_or_else(|| StorageError::ExchangeNotFound(e.into()))?;
                    let mut starts = tx.open_table(LOG_START).map_err(kv_err)?;
                    let cur = starts.get(e).map_err(kv_err)?.map(|v| v.value()).unwrap_or(1);
                    start = before.min(last + 1).max(cur);
                    old_start = cur;
                    if start > cur {
                        tx.open_table(EVENTS)
                            .map_err(kv_err)?
                            .retain_in((e, 0)..(e, start), |_, v| {
                                bytes += v.len() as u64;
                                false
                            })
                            .map_err(kv_err)?;
                        tx.open_table(AGG_EVENTS)
                            .map_err(kv_err)?
                            .retain(|(x, _, _), off| x != e || off >= start)
                            .map_err(kv_err)?;
                        tx.open_table(MSG_IDS)
                            .map_err(kv_err)?
                            .retain(|(x, _, _), (off, _, _)| x != e || off >= start)
                            .map_err(kv_err)?;
                        tx.open_table(MSG_BY_TIME)
                            .map_err(kv_err)?
                            .retain(|(x, _, off), _| x != e || off >= start)
                            .map_err(kv_err)?;
                        starts.insert(e, start).map_err(kv_err)?;
                    }
                }
                tx.commit().map_err(kv_err)?;
                if start > old_start {
                    sizes.deleted(e, old_start, start, bytes);
                }
                Ok(start)
            })
            .await
    }

    async fn first_within_size(&self, exchange: &str, max: u64, until: u64) -> Result<u64, StorageError> {
        let ex = exchange.to_string();
        let sizes = self.sizes.clone();
        self.kv
            .run(move |db| {
                let e = ex.as_str();
                // One snapshot for the bounds and the events.
                let tx = db.begin_read().map_err(kv_err)?;
                let head = tx
                    .open_table(EXCHANGES)
                    .map_err(kv_err)?
                    .get(e)
                    .map_err(kv_err)?
                    .map(|v| v.value())
                    .ok_or_else(|| StorageError::ExchangeNotFound(e.into()))?;
                let start =
                    tx.open_table(LOG_START).map_err(kv_err)?.get(e).map_err(kv_err)?.map(|v| v.value()).unwrap_or(1);
                let events = tx.open_table(EVENTS).map_err(kv_err)?;
                let (mut counted, token) = sizes.resume(e, start, head);
                for item in events.range((e, counted.upto + 1)..=(e, head)).map_err(kv_err)? {
                    counted.bytes += item.map_err(kv_err)?.1.value().len() as u64;
                }
                counted = Counted { upto: head, ..counted };
                sizes.save(e, counted, token);
                let (mut keep, mut left) = (start, counted.bytes);
                if left > max {
                    for item in events.range((e, start)..(e, until.min(head).max(start))).map_err(kv_err)? {
                        let (k, v) = item.map_err(kv_err)?;
                        left = left.saturating_sub(v.value().len() as u64);
                        keep = k.value().1 + 1;
                        if left <= max {
                            break;
                        }
                    }
                }
                Ok(keep)
            })
            .await
    }

    async fn reset_log(&self, exchange: &str, start: u64) -> Result<(), StorageError> {
        let ex = exchange.to_string();
        self.kv
            .run(move |db| {
                let e = ex.as_str();
                let tx = db.begin_write().map_err(kv_err)?;
                {
                    tx.open_table(EVENTS)
                        .map_err(kv_err)?
                        .retain_in((e, 0)..=(e, u64::MAX), |_, _| false)
                        .map_err(kv_err)?;
                    tx.open_table(AGG_EVENTS)
                        .map_err(kv_err)?
                        .retain(|(x, _, _), _| x != e)
                        .map_err(kv_err)?;
                    tx.open_table(MSG_IDS)
                        .map_err(kv_err)?
                        .retain(|(x, _, _), _| x != e)
                        .map_err(kv_err)?;
                    tx.open_table(MSG_BY_TIME)
                        .map_err(kv_err)?
                        .retain(|(x, _, _), _| x != e)
                        .map_err(kv_err)?;
                    tx.open_table(EXCHANGES)
                        .map_err(kv_err)?
                        .insert(e, start - 1)
                        .map_err(kv_err)?;
                    tx.open_table(LOG_START)
                        .map_err(kv_err)?
                        .insert(e, start)
                        .map_err(kv_err)?;
                }
                tx.commit().map_err(kv_err)
            })
            .await?;
        self.sizes.forget(exchange);
        Ok(())
    }

    /// Per aggregate: the version just below its first stored event, or
    /// its current version when none of its events is stored any more.
    async fn retired_versions(&self, exchange: &str) -> Result<Vec<(String, u64)>, StorageError> {
        let ex = exchange.to_string();
        self.kv
            .run(move |db| {
                require_exchange(db, &ex)?;
                let e = ex.as_str();
                let tx = db.begin_read().map_err(kv_err)?;
                let versions = tx.open_table(VERSIONS).map_err(kv_err)?;
                let agg = tx.open_table(AGG_EVENTS).map_err(kv_err)?;
                let mut out = Vec::new();
                for item in versions.range((e, "")..).map_err(kv_err)? {
                    let (k, v) = item.map_err(kv_err)?;
                    let (x, a) = k.value();
                    if x != e {
                        break;
                    }
                    let first = agg
                        .range((e, a, 0)..=(e, a, u64::MAX))
                        .map_err(kv_err)?
                        .next()
                        .transpose()
                        .map_err(kv_err)?
                        .map(|(k, _)| k.value().2);
                    let retired = match first {
                        Some(fv) => fv.saturating_sub(1),
                        None => v.value(),
                    };
                    if retired > 0 {
                        out.push((a.to_string(), retired));
                    }
                }
                Ok(out)
            })
            .await
    }

    async fn seed_versions(&self, exchange: &str, versions: &[(String, u64)]) -> Result<(), StorageError> {
        if versions.is_empty() {
            return Ok(());
        }
        let ex = exchange.to_string();
        let versions = versions.to_vec();
        self.kv
            .run(move |db| {
                require_exchange(db, &ex)?;
                let e = ex.as_str();
                let tx = db.begin_write().map_err(kv_err)?;
                {
                    let mut t = tx.open_table(VERSIONS).map_err(kv_err)?;
                    for (a, v) in &versions {
                        let cur = t.get((e, a.as_str())).map_err(kv_err)?.map(|g| g.value()).unwrap_or(0);
                        if *v > cur {
                            t.insert((e, a.as_str()), *v).map_err(kv_err)?;
                        }
                    }
                }
                tx.commit().map_err(kv_err)
            })
            .await
    }

    async fn log_start(&self, exchange: &str) -> Result<u64, StorageError> {
        let ex = exchange.to_string();
        self.kv
            .run(move |db| {
                require_exchange(db, &ex)?;
                let tx = db.begin_read().map_err(kv_err)?;
                let t = tx.open_table(LOG_START).map_err(kv_err)?;
                Ok(t.get(ex.as_str()).map_err(kv_err)?.map(|v| v.value()).unwrap_or(1))
            })
            .await
    }

    async fn find_message_ids(
        &self,
        exchange: &str,
        keys: &[MessageKey],
        window_ms: u64,
    ) -> Result<Vec<Option<MessageHit>>, StorageError> {
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let (ex, keys) = (exchange.to_string(), keys.to_vec());
        let now = crate::storage::traits::now_ms();
        self.kv
            .run(move |db| {
                let e = ex.as_str();
                let tx = db.begin_read().map_err(kv_err)?;
                let ids = tx.open_table(MSG_IDS).map_err(kv_err)?;
                let mut out = Vec::with_capacity(keys.len());
                for k in &keys {
                    let scope = scope_of(k.aggregate_id.as_deref());
                    out.push(
                        ids.get((e, scope.as_str(), k.message_id.as_str()))
                            .map_err(kv_err)?
                            .map(|g| g.value())
                            .filter(|&(_, _, ts)| within_window(ts, window_ms, now))
                            .map(|(off, v, ts)| MessageHit {
                                global_offset: off,
                                version: (v > 0).then_some(v),
                                timestamp_ms: ts,
                            }),
                    );
                }
                Ok(out)
            })
            .await
    }

    async fn read_aggregate(
        &self,
        exchange: &str,
        aggregate_id: &str,
        from_version: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError> {
        let (ex, agg) = (exchange.to_string(), aggregate_id.to_string());
        self.kv
            .run(move |db| {
                let tx = db.begin_read().map_err(kv_err)?;
                let idx = tx.open_table(AGG_EVENTS).map_err(kv_err)?;
                let events = tx.open_table(EVENTS).map_err(kv_err)?;
                let (e, a) = (ex.as_str(), agg.as_str());
                let mut out = Vec::new();
                for item in idx
                    .range((e, a, from_version)..=(e, a, u64::MAX))
                    .map_err(kv_err)?
                {
                    let (_, off) = item.map_err(kv_err)?;
                    let off = off.value();
                    if let Some(v) = events.get((e, off)).map_err(kv_err)? {
                        out.push(decode_event(off, v.value())?);
                    }
                    if out.len() >= limit {
                        break;
                    }
                }
                Ok(out)
            })
            .await
    }

    async fn save_snapshot(
        &self,
        exchange: &str,
        aggregate_id: &str,
        snapshot: AggregateSnapshot,
    ) -> Result<(), StorageError> {
        let (ex, agg) = (exchange.to_string(), aggregate_id.to_string());
        self.kv
            .run(move |db| {
                let bytes = postcard::to_stdvec(&snapshot).map_err(codec_err)?;
                let tx = db.begin_write().map_err(kv_err)?;
                tx.open_table(SNAPSHOTS)
                    .map_err(kv_err)?
                    .insert((ex.as_str(), agg.as_str()), bytes.as_slice())
                    .map_err(kv_err)?;
                tx.commit().map_err(kv_err)
            })
            .await
    }

    async fn load_snapshot(
        &self,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<Option<AggregateSnapshot>, StorageError> {
        let (ex, agg) = (exchange.to_string(), aggregate_id.to_string());
        self.kv
            .run(move |db| {
                let tx = db.begin_read().map_err(kv_err)?;
                let t = tx.open_table(SNAPSHOTS).map_err(kv_err)?;
                match t.get((ex.as_str(), agg.as_str())).map_err(kv_err)? {
                    None => Ok(None),
                    Some(v) => Ok(Some(postcard::from_bytes(v.value()).map_err(codec_err)?)),
                }
            })
            .await
    }
}

/// `QueueStateStore` over redb.
pub struct KvQueueState {
    kv: KvDb,
}

impl KvQueueState {
    pub fn new(kv: KvDb) -> Self {
        Self { kv }
    }
}

fn state_byte(s: AggregateQueueState) -> u8 {
    match s {
        AggregateQueueState::Active => 0,
        AggregateQueueState::Quarantined => 1,
        AggregateQueueState::DrainingDLQ => 2,
    }
}

#[async_trait]
impl QueueStateStore for KvQueueState {
    async fn apply(&self, queue: &str, changes: Vec<QueueStateChange>) -> Result<(), StorageError> {
        if changes.is_empty() {
            return Ok(());
        }
        let q = queue.to_string();
        self.kv
            .run(move |db| {
                let q = q.as_str();
                let tx = db.begin_write().map_err(kv_err)?;
                {
                    let mut cursors = tx.open_table(Q_CURSORS).map_err(kv_err)?;
                    let mut retries = tx.open_table(Q_RETRIES).map_err(kv_err)?;
                    let mut states = tx.open_table(Q_STATES).map_err(kv_err)?;
                    let mut dlq = tx.open_table(Q_DLQ).map_err(kv_err)?;
                    let mut checkpoints = tx.open_table(Q_CHECKPOINTS).map_err(kv_err)?;
                    for c in &changes {
                        match c {
                            QueueStateChange::Ack {
                                exchange,
                                aggregate_id,
                                offset,
                            } => {
                                let key = (q, exchange.as_str(), aggregate_id.as_str());
                                let cur = cursors
                                    .get(key)
                                    .map_err(kv_err)?
                                    .map(|v| v.value())
                                    .unwrap_or(0);
                                cursors.insert(key, cur.max(*offset)).map_err(kv_err)?;
                                retries
                                    .remove((q, exchange.as_str(), *offset))
                                    .map_err(kv_err)?;
                            }
                            QueueStateChange::Retry {
                                exchange,
                                offset,
                                count,
                            } => {
                                if *count == 0 {
                                    retries
                                        .remove((q, exchange.as_str(), *offset))
                                        .map_err(kv_err)?;
                                } else {
                                    retries
                                        .insert((q, exchange.as_str(), *offset), *count)
                                        .map_err(kv_err)?;
                                }
                            }
                            QueueStateChange::AggregateState {
                                aggregate_id,
                                state,
                            } => {
                                if *state == AggregateQueueState::Active {
                                    states.remove((q, aggregate_id.as_str())).map_err(kv_err)?;
                                } else {
                                    states
                                        .insert((q, aggregate_id.as_str()), state_byte(*state))
                                        .map_err(kv_err)?;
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
                                retries
                                    .remove((q, exchange.as_str(), *offset))
                                    .map_err(kv_err)?;
                                let rec = DlqRecord {
                                    aggregate_id: aggregate_id.clone(),
                                    entry: DlqEntry {
                                        exchange: exchange.clone(),
                                        offset: *offset,
                                        version: *version,
                                        reason: reason.clone(),
                                        retry_count: *retry_count,
                                        copied: false,
                                    },
                                };
                                let bytes = postcard::to_stdvec(&rec).map_err(codec_err)?;
                                dlq.insert((q, exchange.as_str(), *offset), bytes.as_slice())
                                    .map_err(kv_err)?;
                            }
                            QueueStateChange::DeadLetterCopied { exchange, offset } => {
                                let key = (q, exchange.as_str(), *offset);
                                let existing =
                                    dlq.get(key).map_err(kv_err)?.map(|v| v.value().to_vec());
                                if let Some(bytes) = existing {
                                    let mut rec: DlqRecord =
                                        postcard::from_bytes(&bytes).map_err(codec_err)?;
                                    rec.entry.copied = true;
                                    let bytes = postcard::to_stdvec(&rec).map_err(codec_err)?;
                                    dlq.insert(key, bytes.as_slice()).map_err(kv_err)?;
                                }
                            }
                            QueueStateChange::DlqEntryDone {
                                exchange, offset, ..
                            } => {
                                dlq.remove((q, exchange.as_str(), *offset))
                                    .map_err(kv_err)?;
                            }
                            QueueStateChange::Checkpoint { exchange, offset } => {
                                let key = (q, exchange.as_str());
                                let cp = checkpoints
                                    .get(key)
                                    .map_err(kv_err)?
                                    .map(|v| v.value())
                                    .unwrap_or(0)
                                    .max(*offset);
                                checkpoints.insert(key, cp).map_err(kv_err)?;
                                // Cursors below the checkpoint are never needed
                                // again (see `prune_cursors`). Keys of this
                                // queue and exchange sort between these bounds.
                                let ex = exchange.as_str();
                                let past = format!("{ex}\0");
                                cursors
                                    .retain_in((q, ex, "")..(q, past.as_str(), ""), |_, off| off >= cp)
                                    .map_err(kv_err)?;
                            }
                        }
                    }
                }
                tx.commit().map_err(kv_err)
            })
            .await
    }

    async fn load_recovered_state(&self, queue: &str) -> Result<QueueRecoveredState, StorageError> {
        let q = queue.to_string();
        self.kv
            .run(move |db| {
                let q = q.as_str();
                let tx = db.begin_read().map_err(kv_err)?;
                let mut st = QueueRecoveredState::default();
                for item in tx
                    .open_table(Q_CURSORS)
                    .map_err(kv_err)?
                    .iter()
                    .map_err(kv_err)?
                {
                    let (k, v) = item.map_err(kv_err)?;
                    let (qq, e, a) = k.value();
                    if qq == q {
                        st.ack_cursors
                            .insert((e.to_string(), a.to_string()), v.value());
                    }
                }
                for item in tx
                    .open_table(Q_RETRIES)
                    .map_err(kv_err)?
                    .iter()
                    .map_err(kv_err)?
                {
                    let (k, v) = item.map_err(kv_err)?;
                    let (qq, e, off) = k.value();
                    if qq == q {
                        st.retries.insert((e.to_string(), off), v.value());
                    }
                }
                for item in tx
                    .open_table(Q_STATES)
                    .map_err(kv_err)?
                    .iter()
                    .map_err(kv_err)?
                {
                    let (k, v) = item.map_err(kv_err)?;
                    let (qq, a) = k.value();
                    if qq == q {
                        let s = match v.value() {
                            1 => AggregateQueueState::Quarantined,
                            2 => AggregateQueueState::DrainingDLQ,
                            _ => continue,
                        };
                        st.aggregate_states.insert(a.to_string(), s);
                    }
                }
                let mut dlq: HashMap<String, Vec<DlqEntry>> = HashMap::new();
                for item in tx
                    .open_table(Q_DLQ)
                    .map_err(kv_err)?
                    .iter()
                    .map_err(kv_err)?
                {
                    let (k, v) = item.map_err(kv_err)?;
                    if k.value().0 == q {
                        let rec: DlqRecord = postcard::from_bytes(v.value()).map_err(codec_err)?;
                        dlq.entry(rec.aggregate_id).or_default().push(rec.entry);
                    }
                }
                for list in dlq.values_mut() {
                    list.sort_by_key(|e| (e.version, e.offset));
                }
                st.dlq_entries = dlq;
                for item in tx
                    .open_table(Q_CHECKPOINTS)
                    .map_err(kv_err)?
                    .iter()
                    .map_err(kv_err)?
                {
                    let (k, v) = item.map_err(kv_err)?;
                    let (qq, e) = k.value();
                    if qq == q {
                        st.checkpoints.insert(e.to_string(), v.value());
                    }
                }
                Ok(st)
            })
            .await
    }

    async fn delete_queue(&self, queue: &str) -> Result<(), StorageError> {
        let q = queue.to_string();
        self.kv
            .run(move |db| {
                let q = q.as_str();
                let tx = db.begin_write().map_err(kv_err)?;
                tx.open_table(Q_CURSORS)
                    .map_err(kv_err)?
                    .retain(|(qq, _, _), _| qq != q)
                    .map_err(kv_err)?;
                tx.open_table(Q_RETRIES)
                    .map_err(kv_err)?
                    .retain(|(qq, _, _), _| qq != q)
                    .map_err(kv_err)?;
                tx.open_table(Q_STATES)
                    .map_err(kv_err)?
                    .retain(|(qq, _), _| qq != q)
                    .map_err(kv_err)?;
                tx.open_table(Q_DLQ)
                    .map_err(kv_err)?
                    .retain(|(qq, _, _), _| qq != q)
                    .map_err(kv_err)?;
                tx.open_table(Q_CHECKPOINTS)
                    .map_err(kv_err)?
                    .retain(|(qq, _), _| qq != q)
                    .map_err(kv_err)?;
                tx.commit().map_err(kv_err)
            })
            .await
    }
}

/// `TopologyStore` over redb.
pub struct KvTopology {
    kv: KvDb,
}

impl KvTopology {
    pub fn new(kv: KvDb) -> Self {
        Self { kv }
    }
}

#[async_trait]
impl TopologyStore for KvTopology {
    async fn load(&self) -> Result<TopologySnapshot, StorageError> {
        self.kv
            .run(|db| {
                let tx = db.begin_read().map_err(kv_err)?;
                let t = tx.open_table(TOPOLOGY).map_err(kv_err)?;
                match t.get("snapshot").map_err(kv_err)? {
                    None => Ok(TopologySnapshot::default()),
                    Some(v) => serde_json::from_slice(v.value()).map_err(codec_err),
                }
            })
            .await
    }

    async fn save(&self, snapshot: &TopologySnapshot) -> Result<(), StorageError> {
        let bytes = serde_json::to_vec(snapshot).map_err(codec_err)?;
        self.kv
            .run(move |db| {
                let tx = db.begin_write().map_err(kv_err)?;
                tx.open_table(TOPOLOGY)
                    .map_err(kv_err)?
                    .insert("snapshot", bytes.as_slice())
                    .map_err(kv_err)?;
                tx.commit().map_err(kv_err)
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::connectors::fs_log::conformance::run_event_log_suite;

    #[tokio::test]
    async fn embedded_kv_passes_conformance_suite() {
        let d = tempfile::tempdir().unwrap();
        let kv = KvDb::open(d.path()).unwrap();
        run_event_log_suite(&KvEventLog::new(kv)).await;
    }

    #[tokio::test]
    async fn legacy_message_ids_are_replaced_by_a_window_backfill() {
        use crate::storage::connectors::fs_log::conformance::ev;
        use crate::storage::traits::now_ms;
        let d = tempfile::tempdir().unwrap();
        let key = |a: Option<&str>, m: &str| MessageKey {
            aggregate_id: a.map(str::to_string),
            message_id: m.to_string(),
        };
        let at = |agg: &str, v: u64, m: &str, ts: u64| {
            let mut e = ev(agg, v, "k");
            e.message_id = Some(m.into());
            e.timestamp_ms = ts;
            e
        };
        {
            let store = KvEventLog::new(KvDb::open(d.path()).unwrap());
            store
                .open_exchange("x", ExchangeStorageOptions::default())
                .await
                .unwrap();
            let old = now_ms() - 7_200_000;
            store
                .append("x", vec![at("a", 1, "old", old), at("a", 2, "new", now_ms())])
                .await
                .unwrap();
            // Same id on the aggregate again: no longer a storage error.
            store
                .append("x", vec![at("a", 3, "new", now_ms())])
                .await
                .unwrap();
        }
        // Rewind to the pre-window layout: unbounded legacy table, no backfill mark.
        {
            let db = Database::open(d.path().join("guaramq.redb")).unwrap();
            let tx = db.begin_write().unwrap();
            tx.delete_table(MSG_IDS).unwrap();
            tx.delete_table(MSG_BY_TIME).unwrap();
            tx.open_table(MSG_READY).unwrap().remove("x").unwrap();
            tx.open_table(TableDefinition::<(&str, &str, &str), u64>::new("message_ids"))
                .unwrap()
                .insert(("x", "a", "old"), 1)
                .unwrap();
            tx.commit().unwrap();
        }
        let store = KvEventLog::new(KvDb::open(d.path()).unwrap());
        store
            .open_exchange("x", ExchangeStorageOptions::default())
            .await
            .unwrap();
        let hits = store
            .find_message_ids("x", &[key(Some("a"), "new"), key(Some("a"), "old")], 3_600_000)
            .await
            .unwrap();
        assert_eq!(hits[0].map(|h| (h.global_offset, h.version)), Some((3, Some(3))));
        assert!(hits[1].is_none(), "outside the window: not backfilled");
        let tx = store.kv.db.begin_read().unwrap();
        assert!(tx
            .open_table(TableDefinition::<(&str, &str, &str), u64>::new("message_ids"))
            .is_err(), "legacy table dropped");
    }

    #[tokio::test]
    async fn queue_state_and_topology_survive_reopen() {
        let d = tempfile::tempdir().unwrap();
        {
            let kv = KvDb::open(d.path()).unwrap();
            let qs = KvQueueState::new(kv.clone());
            qs.apply(
                "q",
                vec![
                    QueueStateChange::Ack {
                        exchange: "e".into(),
                        aggregate_id: "a".into(),
                        offset: 4,
                    },
                    QueueStateChange::Retry {
                        exchange: "e".into(),
                        offset: 9,
                        count: 3,
                    },
                    QueueStateChange::AggregateState {
                        aggregate_id: "b".into(),
                        state: AggregateQueueState::DrainingDLQ,
                    },
                    QueueStateChange::DeadLettered {
                        aggregate_id: "b".into(),
                        exchange: "e".into(),
                        offset: 7,
                        version: 2,
                        reason: "ack_timeout".into(),
                        retry_count: 5,
                    },
                    QueueStateChange::DeadLetterCopied {
                        exchange: "e".into(),
                        offset: 7,
                    },
                    QueueStateChange::Ack {
                        exchange: "e".into(),
                        aggregate_id: format!("{}e:3", crate::queue::LANE_PREFIX),
                        offset: 3,
                    },
                    QueueStateChange::Ack {
                        exchange: "e".into(),
                        aggregate_id: "z".into(),
                        offset: 8,
                    },
                    QueueStateChange::Ack {
                        exchange: "e2".into(),
                        aggregate_id: "y".into(),
                        offset: 1,
                    },
                    QueueStateChange::Checkpoint {
                        exchange: "e".into(),
                        offset: 5,
                    },
                ],
            )
            .await
            .unwrap();
            qs.apply(
                "other",
                vec![QueueStateChange::Retry {
                    exchange: "e".into(),
                    offset: 1,
                    count: 1,
                }],
            )
            .await
            .unwrap();
            let mut snap = TopologySnapshot::default();
            snap.queues.push(crate::storage::traits::QueueDef {
                name: "q".into(),
                durable: true,
                exclusive: false,
                auto_delete: false,
                arguments: Default::default(),
            });
            KvTopology::new(kv).save(&snap).await.unwrap();
        }
        let kv = KvDb::open(d.path()).unwrap();
        let st = KvQueueState::new(kv.clone())
            .load_recovered_state("q")
            .await
            .unwrap();
        // Below the checkpoint of `e` (5): "a"@4 and the lane are pruned;
        // "z"@8 and the other exchange's cursor stay.
        assert_eq!(st.ack_cursors.len(), 2);
        assert_eq!(st.ack_cursors[&("e".to_string(), "z".to_string())], 8);
        assert_eq!(st.ack_cursors[&("e2".to_string(), "y".to_string())], 1);
        assert_eq!(st.retries.len(), 1);
        assert_eq!(st.aggregate_states["b"], AggregateQueueState::DrainingDLQ);
        assert!(st.dlq_entries["b"][0].copied);
        assert_eq!(st.checkpoints["e"], 5);
        assert_eq!(
            KvTopology::new(kv.clone())
                .load()
                .await
                .unwrap()
                .queues
                .len(),
            1
        );
        KvQueueState::new(kv.clone())
            .delete_queue("q")
            .await
            .unwrap();
        assert_eq!(
            KvQueueState::new(kv.clone())
                .load_recovered_state("q")
                .await
                .unwrap(),
            QueueRecoveredState::default()
        );
        assert_eq!(
            KvQueueState::new(kv)
                .load_recovered_state("other")
                .await
                .unwrap()
                .retries
                .len(),
            1
        );
    }
}
