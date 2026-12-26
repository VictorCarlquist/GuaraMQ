//! On-disk aggregate index for the `fs_log` connector
//! (`exchanges/{x}/aggregate_idx/index.redb`).
//!
//! It keeps `AggregateId -> current version`, `(AggregateId, version) ->
//! global_offset` (for `ReadAggregate`) and the latest snapshot per aggregate,
//! so neither RAM nor boot time grow with the number of historical aggregates.
//!
//! It also holds the persistent idempotency index: `x-message-id`s (scoped
//! to their aggregate, or to the exchange when aggregate-less) written within
//! the exchange's `x-idempotency-window-ms`, pruned in time order — so its
//! size follows throughput x window, never the size of the log.
//!
//! Retention deletes the index rows of the events it deletes
//! ([`AggregateIndex::prune_aggregates`]): only the current versions stay for
//! good (the version guard needs them), so the index follows the retained log
//! instead of every event ever written. The page cache is bounded by
//! [`configure_cache`] (32 MiB by default).
//!
//! Durability: the log is fsynced first, then the index is updated with a
//! lazy (non-durable) commit; `indexed_upto` records the last offset covered.
//! After a crash redb rolls back to its last durable commit and the segment
//! manager replays the log from `indexed_upto + 1` — the index can lag behind
//! the log, never run ahead of it.

use crate::storage::traits::{
    AggregateSnapshot, MessageHit, MessageKey, StorageError, StoredEvent, within_window,
};

/// Index data of one persisted, non-copy event.
#[derive(Clone, Debug, PartialEq)]
pub struct IndexEntry {
    pub aggregate_id: Option<String>,
    pub version: Option<u64>,
    pub message_id: Option<String>,
    pub global_offset: u64,
    pub timestamp_ms: u64,
}

impl IndexEntry {
    /// `None` when the event contributes nothing to the index.
    pub fn of(
        aggregate_id: Option<&String>,
        version: Option<u64>,
        message_id: Option<&String>,
        global_offset: u64,
        timestamp_ms: u64,
        dead_letter_copy: bool,
    ) -> Option<Self> {
        let versioned = aggregate_id.is_some() && version.is_some();
        if dead_letter_copy || (!versioned && message_id.is_none()) {
            return None;
        }
        Some(Self {
            aggregate_id: aggregate_id.cloned(),
            version,
            message_id: message_id.cloned(),
            global_offset,
            timestamp_ms,
        })
    }
}

/// Extracts index entries from stored records.
pub fn entries_of(records: &[StoredEvent]) -> Vec<IndexEntry> {
    records
        .iter()
        .filter_map(|e| {
            IndexEntry::of(
                e.aggregate_id.as_ref(),
                e.version,
                e.message_id.as_ref(),
                e.global_offset,
                e.timestamp_ms,
                e.dead_letter_copy,
            )
        })
        .collect()
}
use redb::{Database, Durability, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition, WriteTransaction};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

const VERSIONS: TableDefinition<&str, u64> = TableDefinition::new("versions");
const EVENTS: TableDefinition<(&str, u64), u64> = TableDefinition::new("aggregate_events");
const SNAPSHOTS: TableDefinition<&str, &[u8]> = TableDefinition::new("snapshots");
const META: TableDefinition<&str, u64> = TableDefinition::new("meta");
/// `(scope, message_id) -> (global_offset, version or 0, timestamp_ms)`;
/// scope is `"a" + aggregate_id`, or `""` for aggregate-less events.
const MSG_IDS: TableDefinition<(&str, &str), (u64, u64, u64)> =
    TableDefinition::new("message_ids_v3");
/// `(timestamp_ms, global_offset) -> (scope, message_id)`: pruning order.
const MSG_BY_TIME: TableDefinition<(u64, u64), (&str, &str)> =
    TableDefinition::new("message_ids_by_time_v3");
/// Coarse aggregate index built from segment summaries:
/// `(aggregate_id, first_version) -> (segment base, last_version)`. Used by
/// `ReadAggregate` for offsets the fine index does not cover (`fine_from`).
const COARSE: TableDefinition<(&str, u64), (u64, u64)> = TableDefinition::new("aggregate_segments");
/// Tables of earlier layouts, dropped on upgrade.
const LEGACY_TABLES: [&str; 3] = [
    "aggregate_message_ids",
    "lane_message_ids",
    "lane_message_time",
];
/// Index layout version. Layouts 1-2 are upgraded in place on open (the
/// aggregate tables are kept; only the idempotency tables are recreated from
/// the log tail inside the window).
pub const SCHEMA_VERSION: u64 = 3;
/// Message-id pruning runs every this many commits.
pub const PRUNE_EVERY: u64 = 256;
const PRUNE_BATCH: usize = 100_000;
const DURABLE_EVERY: u64 = 64;
/// Page cache of each exchange's index unless [`configure_cache`] says otherwise.
pub const DEFAULT_INDEX_CACHE_BYTES: usize = 32 * 1024 * 1024;
const MIN_INDEX_CACHE_BYTES: usize = 1024 * 1024;
static INDEX_CACHE_BYTES: AtomicUsize = AtomicUsize::new(DEFAULT_INDEX_CACHE_BYTES);
/// Rows [`AggregateIndex::prune_aggregates`] deletes per commit: each
/// commit holds the index's single writer, so appends wait at most this long.
pub const PRUNE_RETIRED_BATCH: usize = 4096;
/// Aggregates per page of a walk over every aggregate (one commit each).
pub const PRUNE_SCAN_PAGE: usize = 4096;

/// Sets the page cache of the indexes opened from now on (`--index-cache-bytes`).
/// The cache is per exchange and fills up to this size without ever giving
/// memory back, so it is the index's share of the broker's resident memory.
/// 0 keeps the default; anything below 1 MiB is raised to 1 MiB.
pub fn configure_cache(bytes: u64) {
    if bytes > 0 {
        let bytes = usize::try_from(bytes).unwrap_or(usize::MAX).max(MIN_INDEX_CACHE_BYTES);
        INDEX_CACHE_BYTES.store(bytes, Ordering::Relaxed);
    }
}

fn kv_err(e: impl std::fmt::Display) -> StorageError {
    StorageError::Io(format!("aggregate_idx: {e}"))
}

pub struct AggregateIndex {
    db: Database,
    commits: AtomicU64,
    /// Commits may be durable on their own (every [`DURABLE_EVERY`]th index
    /// update, and the other writes). Off when the log is synced lazily: no
    /// commit is durable then until [`Self::flush`], which runs after the
    /// log's `fsync`, so the index never gets durable ahead of the log.
    auto_durable: AtomicBool,
}

impl AggregateIndex {
    pub fn open(dir: &Path) -> Result<Self, StorageError> {
        std::fs::create_dir_all(dir)?;
        // Bounded page cache: RAM must not grow with the number of aggregates.
        let cache = INDEX_CACHE_BYTES.load(Ordering::Relaxed);
        let db = crate::storage::connectors::redb_file::open_or_create(&dir.join("index.redb"), cache).map_err(kv_err)?;
        let tx = db.begin_write().map_err(kv_err)?;
        {
            tx.open_table(VERSIONS).map_err(kv_err)?;
            tx.open_table(EVENTS).map_err(kv_err)?;
            tx.open_table(SNAPSHOTS).map_err(kv_err)?;
            tx.open_table(MSG_IDS).map_err(kv_err)?;
            tx.open_table(MSG_BY_TIME).map_err(kv_err)?;
            tx.open_table(COARSE).map_err(kv_err)?;
            let mut meta = tx.open_table(META).map_err(kv_err)?;
            // A brand-new index starts at the current layout.
            if meta.get("indexed_upto").map_err(kv_err)?.is_none()
                && meta.get("schema").map_err(kv_err)?.is_none()
            {
                meta.insert("schema", SCHEMA_VERSION).map_err(kv_err)?;
            }
        }
        tx.commit().map_err(kv_err)?;
        Ok(Self {
            db,
            commits: AtomicU64::new(0),
            auto_durable: AtomicBool::new(true),
        })
    }

    /// Last `global_offset` already reflected in the index.
    pub fn indexed_upto(&self) -> Result<u64, StorageError> {
        let tx = self.db.begin_read().map_err(kv_err)?;
        let t = tx.open_table(META).map_err(kv_err)?;
        Ok(t.get("indexed_upto")
            .map_err(kv_err)?
            .map(|v| v.value())
            .unwrap_or(0))
    }

    /// Layout version of this index (1 = before the idempotency tables).
    pub fn schema(&self) -> Result<u64, StorageError> {
        let tx = self.db.begin_read().map_err(kv_err)?;
        let t = tx.open_table(META).map_err(kv_err)?;
        Ok(t.get("schema").map_err(kv_err)?.map(|v| v.value()).unwrap_or(1))
    }

    /// Persistent idempotency lookup (see `EventLogStore::find_message_ids`).
    pub fn find_message_ids(
        &self,
        keys: &[MessageKey],
        window_ms: u64,
        now_ms: u64,
    ) -> Result<Vec<Option<MessageHit>>, StorageError> {
        let tx = self.db.begin_read().map_err(kv_err)?;
        let ids = tx.open_table(MSG_IDS).map_err(kv_err)?;
        keys.iter()
            .map(|k| {
                let scope = scope_of(k.aggregate_id.as_deref());
                Ok(ids
                    .get((scope.as_str(), k.message_id.as_str()))
                    .map_err(kv_err)?
                    .map(|g| g.value())
                    .filter(|&(_, _, ts)| within_window(ts, window_ms, now_ms))
                    .map(|(off, v, ts)| MessageHit {
                        global_offset: off,
                        version: (v > 0).then_some(v),
                        timestamp_ms: ts,
                    }))
            })
            .collect()
    }

    /// Prepares the upgrade of a layout 1-2 index: drops the old idempotency
    /// tables and empties the new ones. The caller then backfills the window
    /// with [`Self::record_message_ids`] and finishes with
    /// [`Self::mark_current_schema`]; a crash in between just repeats it.
    pub fn begin_upgrade(&self) -> Result<(), StorageError> {
        let tx = self.write()?;
        for name in LEGACY_TABLES {
            tx.delete_table(redb::TableDefinition::<&str, u64>::new(name))
                .map_err(kv_err)?;
        }
        tx.open_table(MSG_IDS)
            .map_err(kv_err)?
            .retain(|_, _| false)
            .map_err(kv_err)?;
        tx.open_table(MSG_BY_TIME)
            .map_err(kv_err)?
            .retain(|_, _| false)
            .map_err(kv_err)?;
        tx.commit().map_err(kv_err)
    }

    pub fn mark_current_schema(&self) -> Result<(), StorageError> {
        let tx = self.write()?;
        tx.open_table(META)
            .map_err(kv_err)?
            .insert("schema", SCHEMA_VERSION)
            .map_err(kv_err)?;
        tx.commit().map_err(kv_err)
    }

    /// Indexes only the message ids of `entries` (upgrade backfill, fed
    /// newest first: an id already indexed keeps its latest write).
    pub fn record_message_ids(
        &self,
        entries: &[IndexEntry],
        window_ms: u64,
        now_ms: u64,
    ) -> Result<(), StorageError> {
        let tx = self.write()?;
        {
            let mut ids = tx.open_table(MSG_IDS).map_err(kv_err)?;
            let mut by_time = tx.open_table(MSG_BY_TIME).map_err(kv_err)?;
            for e in entries {
                insert_message_id(&mut ids, &mut by_time, e, window_ms, now_ms, true)?;
            }
        }
        tx.commit().map_err(kv_err)
    }

    /// First offset from which the fine `(aggregate, version) -> offset`
    /// index is complete (1 unless the index was rebuilt from summaries).
    pub fn fine_from(&self) -> Result<u64, StorageError> {
        let tx = self.db.begin_read().map_err(kv_err)?;
        let t = tx.open_table(META).map_err(kv_err)?;
        Ok(t.get("fine_from")
            .map_err(kv_err)?
            .map(|v| v.value())
            .unwrap_or(1))
    }

    /// Applies closed-segment summaries (in log order): current versions and
    /// coarse ranges. `fine_from`/`upto` move the index markers forward.
    pub fn apply_summaries(
        &self,
        summaries: &[&super::summary::SegmentSummary],
        fine_from: Option<u64>,
        upto: Option<u64>,
    ) -> Result<(), StorageError> {
        let tx = self.write()?;
        {
            let mut versions = tx.open_table(VERSIONS).map_err(kv_err)?;
            let mut coarse = tx.open_table(COARSE).map_err(kv_err)?;
            for s in summaries {
                for r in &s.aggregates {
                    let a = r.aggregate_id.as_str();
                    let cur = versions.get(a).map_err(kv_err)?.map(|g| g.value()).unwrap_or(0);
                    if r.last_version > cur {
                        versions.insert(a, r.last_version).map_err(kv_err)?;
                    }
                    coarse
                        .insert((a, r.first_version), (s.base_offset, r.last_version))
                        .map_err(kv_err)?;
                }
            }
            let mut meta = tx.open_table(META).map_err(kv_err)?;
            if let Some(f) = fine_from {
                meta.insert("fine_from", f).map_err(kv_err)?;
            }
            if let Some(u) = upto {
                let prev = meta
                    .get("indexed_upto")
                    .map_err(kv_err)?
                    .map(|g| g.value())
                    .unwrap_or(0);
                meta.insert("indexed_upto", u.max(prev)).map_err(kv_err)?;
            }
        }
        tx.commit().map_err(kv_err)
    }

    /// Raises aggregates' current versions (retired by retention).
    pub fn apply_versions(&self, versions: &std::collections::BTreeMap<String, u64>) -> Result<(), StorageError> {
        if versions.is_empty() {
            return Ok(());
        }
        let tx = self.write()?;
        {
            let mut t = tx.open_table(VERSIONS).map_err(kv_err)?;
            for (a, &v) in versions {
                let cur = t.get(a.as_str()).map_err(kv_err)?.map(|g| g.value()).unwrap_or(0);
                if v > cur {
                    t.insert(a.as_str(), v).map_err(kv_err)?;
                }
            }
        }
        tx.commit().map_err(kv_err)
    }

    /// Current version of every aggregate.
    pub fn all_versions(&self) -> Result<std::collections::BTreeMap<String, u64>, StorageError> {
        let tx = self.db.begin_read().map_err(kv_err)?;
        let t = tx.open_table(VERSIONS).map_err(kv_err)?;
        let mut out = std::collections::BTreeMap::new();
        for item in t.iter().map_err(kv_err)? {
            let (k, v) = item.map_err(kv_err)?;
            out.insert(k.value().to_string(), v.value());
        }
        Ok(out)
    }

    /// Coarse ranges of an aggregate ending at or after `from_version`:
    /// `(first_version, last_version, segment base)` in version order.
    pub fn coarse_ranges(
        &self,
        aggregate_id: &str,
        from_version: u64,
    ) -> Result<Vec<(u64, u64, u64)>, StorageError> {
        let tx = self.db.begin_read().map_err(kv_err)?;
        let t = tx.open_table(COARSE).map_err(kv_err)?;
        let mut out = Vec::new();
        for item in t
            .range((aggregate_id, 0)..=(aggregate_id, u64::MAX))
            .map_err(kv_err)?
        {
            let (k, v) = item.map_err(kv_err)?;
            let (first, (base, last)) = (k.value().1, v.value());
            if last >= from_version {
                out.push((first, last, base));
            }
        }
        Ok(out)
    }

    pub fn latest_version(&self, aggregate_id: &str) -> Result<Option<u64>, StorageError> {
        let tx = self.db.begin_read().map_err(kv_err)?;
        let t = tx.open_table(VERSIONS).map_err(kv_err)?;
        Ok(t.get(aggregate_id).map_err(kv_err)?.map(|v| v.value()))
    }

    /// Records the events of a persisted batch (`upto` = its last offset).
    /// Message ids older than `window_ms` are pruned periodically
    /// (0 = none are kept).
    pub fn record(
        &self,
        entries: &[IndexEntry],
        upto: u64,
        force_durable: bool,
        window_ms: u64,
        now_ms: u64,
    ) -> Result<(), StorageError> {
        let mut tx = self.db.begin_write().map_err(kv_err)?;
        let n = self.commits.fetch_add(1, Ordering::Relaxed) + 1;
        let durable = force_durable || (self.auto_durable.load(Ordering::Relaxed) && n.is_multiple_of(DURABLE_EVERY));
        tx.set_durability(if durable {
            Durability::Immediate
        } else {
            Durability::None
        })
        .map_err(kv_err)?;
        {
            let mut versions = tx.open_table(VERSIONS).map_err(kv_err)?;
            let mut evs = tx.open_table(EVENTS).map_err(kv_err)?;
            let mut ids = tx.open_table(MSG_IDS).map_err(kv_err)?;
            let mut by_time = tx.open_table(MSG_BY_TIME).map_err(kv_err)?;
            for e in entries {
                if let (Some(a), Some(v)) = (&e.aggregate_id, e.version) {
                    let cur = versions
                        .get(a.as_str())
                        .map_err(kv_err)?
                        .map(|g| g.value())
                        .unwrap_or(0);
                    if v > cur {
                        versions.insert(a.as_str(), v).map_err(kv_err)?;
                    }
                    evs.insert((a.as_str(), v), e.global_offset)
                        .map_err(kv_err)?;
                }
                insert_message_id(&mut ids, &mut by_time, e, window_ms, now_ms, false)?;
            }
            if n.is_multiple_of(PRUNE_EVERY) || force_durable {
                prune_message_ids(&mut ids, &mut by_time, window_ms, now_ms)?;
            }
            let mut meta = tx.open_table(META).map_err(kv_err)?;
            let prev = meta
                .get("indexed_upto")
                .map_err(kv_err)?
                .map(|g| g.value())
                .unwrap_or(0);
            meta.insert("indexed_upto", upto.max(prev))
                .map_err(kv_err)?;
        }
        tx.commit().map_err(kv_err)
    }

    /// Deletes the fine `(aggregate, version) -> offset` rows and the coarse
    /// ranges of the given aggregates' events below `log_start` (deleted by
    /// retention), at most `budget` rows in one commit. Returns the rows
    /// deleted and how many of `aggregates` are done: the caller resumes from
    /// there. The current versions stay: the version guard still needs them.
    ///
    /// One aggregate's versions only grow along the log, so in both tables
    /// its rows are in offset order and the scan stops at its first kept row:
    /// a call costs the rows it deletes plus one read per aggregate it names.
    pub fn prune_aggregates<S: AsRef<str>>(
        &self,
        aggregates: &[S],
        log_start: u64,
        budget: usize,
    ) -> Result<(usize, usize), StorageError> {
        let tx = self.write()?;
        let mut deleted = 0usize;
        let mut done = 0usize;
        {
            let mut evs = tx.open_table(EVENTS).map_err(kv_err)?;
            let mut coarse = tx.open_table(COARSE).map_err(kv_err)?;
            for a in aggregates {
                let a = a.as_ref();
                let limit = budget.saturating_sub(deleted);
                if limit == 0 {
                    break;
                }
                let mut fine = Vec::new();
                for item in evs.range((a, 0)..=(a, u64::MAX)).map_err(kv_err)? {
                    let (k, off) = item.map_err(kv_err)?;
                    if off.value() >= log_start || fine.len() >= limit {
                        break;
                    }
                    fine.push(k.value().1);
                }
                for &v in &fine {
                    evs.remove((a, v)).map_err(kv_err)?;
                }
                // A coarse range names a whole segment, and retention deletes
                // whole segments: one starting below `log_start` is gone.
                let mut ranges = Vec::new();
                for item in coarse.range((a, 0)..=(a, u64::MAX)).map_err(kv_err)? {
                    let (k, v) = item.map_err(kv_err)?;
                    if v.value().0 >= log_start || fine.len() + ranges.len() >= limit {
                        break;
                    }
                    ranges.push(k.value().1);
                }
                for &first in &ranges {
                    coarse.remove((a, first)).map_err(kv_err)?;
                }
                let n = fine.len() + ranges.len();
                deleted += n;
                if n >= limit {
                    // Budget spent: this aggregate may have rows left.
                    break;
                }
                done += 1;
            }
        }
        tx.commit().map_err(kv_err)?;
        Ok((deleted, done))
    }

    /// Up to `n` aggregate ids after `after` (from the first when `None`),
    /// in key order: pages of a walk over every aggregate.
    pub fn aggregate_page(&self, after: Option<&str>, n: usize) -> Result<Vec<String>, StorageError> {
        let tx = self.db.begin_read().map_err(kv_err)?;
        let t = tx.open_table(VERSIONS).map_err(kv_err)?;
        use std::ops::Bound;
        let lo: Bound<&str> = after.map_or(Bound::Unbounded, Bound::Excluded);
        let iter = t.range((lo, Bound::<&str>::Unbounded)).map_err(kv_err)?;
        let mut out = Vec::with_capacity(n.min(4096));
        for item in iter.take(n) {
            out.push(item.map_err(kv_err)?.0.value().to_string());
        }
        Ok(out)
    }

    /// Offset below which the aggregate tables are known to hold no rows
    /// (0 when unknown: an index from a broker that did not record it).
    pub fn pruned_below(&self) -> Result<u64, StorageError> {
        let tx = self.db.begin_read().map_err(kv_err)?;
        let t = tx.open_table(META).map_err(kv_err)?;
        Ok(t.get("pruned_below").map_err(kv_err)?.map(|v| v.value()).unwrap_or(0))
    }

    /// Records that no aggregate row lies below `start`. Committed after the
    /// deletes it vouches for: a crash rolls back the marker with them (or
    /// keeps the deletes without it), never the other way round.
    pub fn set_pruned_below(&self, start: u64) -> Result<(), StorageError> {
        let tx = self.write()?;
        tx.open_table(META)
            .map_err(kv_err)?
            .insert("pruned_below", start)
            .map_err(kv_err)?;
        tx.commit().map_err(kv_err)
    }

    /// Empties the fine and the coarse aggregate tables (every event is
    /// gone after a reset) and records that nothing lies below `start`.
    /// Dropping the trees frees their pages without visiting each row.
    pub fn clear_aggregate_rows(&self, start: u64) -> Result<(), StorageError> {
        let tx = self.write()?;
        tx.delete_table(EVENTS).map_err(kv_err)?;
        tx.delete_table(COARSE).map_err(kv_err)?;
        tx.open_table(EVENTS).map_err(kv_err)?;
        tx.open_table(COARSE).map_err(kv_err)?;
        tx.open_table(META)
            .map_err(kv_err)?
            .insert("pruned_below", start)
            .map_err(kv_err)?;
        tx.commit().map_err(kv_err)
    }

    /// Gives the pages freed by a large prune back to the
    /// file system (redb otherwise only reuses them, and the file never
    /// shrinks). Returns false when there was nothing left to compact.
    pub fn compact(&mut self) -> Result<bool, StorageError> {
        self.db.compact(redb::CompactionMode::Balanced).map_err(kv_err)
    }

    /// Rows of the fine and the coarse aggregate tables.
    pub fn aggregate_rows(&self) -> Result<(u64, u64), StorageError> {
        let tx = self.db.begin_read().map_err(kv_err)?;
        let evs = tx.open_table(EVENTS).map_err(kv_err)?;
        let coarse = tx.open_table(COARSE).map_err(kv_err)?;
        Ok((evs.len().map_err(kv_err)?, coarse.len().map_err(kv_err)?))
    }

    /// See `auto_durable`.
    pub fn set_auto_durable(&self, on: bool) {
        self.auto_durable.store(on, Ordering::Relaxed);
    }

    /// A write transaction: durable, or not at all while `auto_durable` is off.
    fn write(&self) -> Result<WriteTransaction, StorageError> {
        let mut tx = self.db.begin_write().map_err(kv_err)?;
        if !self.auto_durable.load(Ordering::Relaxed) {
            tx.set_durability(Durability::None).map_err(kv_err)?;
        }
        Ok(tx)
    }

    /// Makes every previous lazy commit durable.
    pub fn flush(&self) -> Result<(), StorageError> {
        let tx = self.db.begin_write().map_err(kv_err)?;
        tx.commit().map_err(kv_err)
    }

    /// Offsets of the aggregate's events with `version >= from_version`.
    pub fn offsets(
        &self,
        aggregate_id: &str,
        from_version: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StorageError> {
        let tx = self.db.begin_read().map_err(kv_err)?;
        let t = tx.open_table(EVENTS).map_err(kv_err)?;
        let mut out = Vec::new();
        for item in t
            .range((aggregate_id, from_version)..=(aggregate_id, u64::MAX))
            .map_err(kv_err)?
        {
            let (_, off) = item.map_err(kv_err)?;
            out.push(off.value());
            if out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }

    pub fn save_snapshot(
        &self,
        aggregate_id: &str,
        snap: &AggregateSnapshot,
    ) -> Result<(), StorageError> {
        let bytes = postcard::to_stdvec(snap).map_err(kv_err)?;
        let tx = self.write()?;
        {
            let mut t = tx.open_table(SNAPSHOTS).map_err(kv_err)?;
            t.insert(aggregate_id, bytes.as_slice()).map_err(kv_err)?;
        }
        tx.commit().map_err(kv_err)
    }

    pub fn load_snapshot(
        &self,
        aggregate_id: &str,
    ) -> Result<Option<AggregateSnapshot>, StorageError> {
        let tx = self.db.begin_read().map_err(kv_err)?;
        let t = tx.open_table(SNAPSHOTS).map_err(kv_err)?;
        match t.get(aggregate_id).map_err(kv_err)? {
            None => Ok(None),
            Some(v) => Ok(Some(postcard::from_bytes(v.value()).map_err(kv_err)?)),
        }
    }
}

fn scope_of(aggregate_id: Option<&str>) -> String {
    aggregate_id.map(|a| format!("a{a}")).unwrap_or_default()
}

type IdTable<'t> = redb::Table<'t, (&'static str, &'static str), (u64, u64, u64)>;
type TimeTable<'t> = redb::Table<'t, (u64, u64), (&'static str, &'static str)>;

/// Indexes the message id of `e` if it is still inside the window.
fn insert_message_id(
    ids: &mut IdTable<'_>,
    by_time: &mut TimeTable<'_>,
    e: &IndexEntry,
    window_ms: u64,
    now_ms: u64,
    keep_existing: bool,
) -> Result<(), StorageError> {
    let Some(m) = &e.message_id else {
        return Ok(());
    };
    if e.aggregate_id.is_some() && e.version.is_none() {
        return Ok(()); // not produced by the actor
    }
    if !within_window(e.timestamp_ms, window_ms, now_ms) {
        return Ok(());
    }
    let scope = scope_of(e.aggregate_id.as_deref());
    if keep_existing && ids.get((scope.as_str(), m.as_str())).map_err(kv_err)?.is_some() {
        return Ok(());
    }
    let value = (e.global_offset, e.version.unwrap_or(0), e.timestamp_ms);
    let old = ids
        .insert((scope.as_str(), m.as_str()), value)
        .map_err(kv_err)?
        .map(|g| g.value());
    if let Some((old_off, _, old_ts)) = old {
        by_time.remove((old_ts, old_off)).map_err(kv_err)?;
    }
    by_time
        .insert((e.timestamp_ms, e.global_offset), (scope.as_str(), m.as_str()))
        .map_err(kv_err)?;
    Ok(())
}

/// Removes every message id written before `now - window`.
fn prune_message_ids(
    ids: &mut IdTable<'_>,
    by_time: &mut TimeTable<'_>,
    window_ms: u64,
    now_ms: u64,
) -> Result<(), StorageError> {
    let cutoff = if window_ms == 0 {
        u64::MAX
    } else {
        now_ms.saturating_sub(window_ms)
    };
    let expired: Vec<((u64, u64), (String, String))> = by_time
        .range(..(cutoff, 0))
        .map_err(kv_err)?
        // Bounded per commit; a large backlog drains over several commits.
        .take(PRUNE_BATCH)
        .map(|r| {
            r.map(|(k, v)| {
                let (scope, m) = v.value();
                (k.value(), (scope.to_string(), m.to_string()))
            })
            .map_err(kv_err)
        })
        .collect::<Result<_, _>>()?;
    for ((ts, off), (scope, m)) in expired {
        by_time.remove((ts, off)).map_err(kv_err)?;
        let current = ids
            .get((scope.as_str(), m.as_str()))
            .map_err(kv_err)?
            .map(|g| g.value());
        if current.is_some_and(|(o, _, t)| (o, t) == (off, ts)) {
            ids.remove((scope.as_str(), m.as_str())).map_err(kv_err)?;
        }
    }
    Ok(())
}
