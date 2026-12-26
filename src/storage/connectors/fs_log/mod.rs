//! **`fs_log`** connector (Local Files) — default since v0.1.
//!
//! On-disk layout:
//!
//! ```text
//! data/
//! ├── cluster/local_epoch.meta, topology.json
//! ├── exchanges/{exchange}/segments/{base}.log|.idx
//! ├── exchanges/.s3-deletes/   (S3 objects still to delete, see `tier_objects`)
//! └── queues/{queue}/wal/queue_state.wal, snapshots/snapshot.bin
//! ```

pub mod batch_cache;
pub mod cold_cache;
pub mod aggregate_idx;
pub mod master_log;
pub mod offset_index;
pub mod queue_wal;
pub mod segment_manager;
pub mod summary;
pub mod tier_objects;

pub use queue_wal::FsQueueStateStore;
use segment_manager::{ExchangeLog, MAX_SEGMENT_BYTES, MIN_SEGMENT_BYTES, SegmentConfig};

use crate::storage::fs_name;
use crate::storage::io_lanes::{self, Lane};
use crate::storage::traits::{
    AggregateSnapshot, AppendReceipt, EventLogStore, ExchangeStorageOptions, MessageHit,
    MessageKey, NewEvent, StorageError, StoredEvent, TopologySnapshot, TopologyStore,
};
use async_trait::async_trait;
use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

#[derive(Clone, Debug)]
pub struct FsLogConfig {
    /// Default `x-segment-max-bytes` (64 MB).
    pub default_segment_max_bytes: u64,
    /// `x-max-open-segments-per-exchange` (default 128).
    pub max_open_segments: usize,
    /// `x-max-batch-raw-bytes` (default 16 MB).
    pub max_batch_raw_bytes: u32,
    /// Tiered storage of closed segments on S3.
    pub tiering: Option<TieringConfig>,
    /// `fsync` every append before acknowledging it (default). The Raft
    /// state machine turns it off: its Raft log is already durable, so it
    /// makes appends durable in periodic checkpoints ([`EventLogStore::sync_all`])
    /// and replays the Raft log past the last one after a crash.
    pub sync_appends: bool,
}

#[derive(Clone, Debug)]
pub struct TieringConfig {
    pub s3: crate::storage::s3::S3Config,
    pub keep_local: usize,
}

impl Default for FsLogConfig {
    fn default() -> Self {
        Self {
            default_segment_max_bytes: 64 * 1024 * 1024,
            max_open_segments: 128,
            max_batch_raw_bytes: crate::storage::compression::DEFAULT_MAX_BATCH_RAW_BYTES,
            tiering: None,
            sync_appends: true,
        }
    }
}

/// `EventLogStore` over local segments.
pub struct FsLogStore {
    root: PathBuf,
    cfg: FsLogConfig,
    logs: RwLock<HashMap<String, Arc<ExchangeLog>>>,
    /// Background rounds so far: each one starts at another exchange.
    rounds: AtomicUsize,
}

impl FsLogStore {
    pub fn new(root: impl Into<PathBuf>, cfg: FsLogConfig) -> Result<Self, StorageError> {
        let root = root.into();
        fs::create_dir_all(&root)?;
        Ok(Self {
            root,
            cfg,
            logs: RwLock::new(HashMap::new()),
            rounds: AtomicUsize::new(0),
        })
    }

    fn log(&self, exchange: &str) -> Result<Arc<ExchangeLog>, StorageError> {
        self.logs
            .read()
            .unwrap()
            .get(exchange)
            .cloned()
            .ok_or_else(|| StorageError::ExchangeNotFound(exchange.to_string()))
    }

    fn exchange_dir(&self, exchange: &str) -> PathBuf {
        self.root.join(fs_name(exchange))
    }

    /// Deletes in the background what retention or a deleted exchange left to
    /// delete in S3. What fails is tried again in the next round.
    fn spawn_s3_deletes(&self) {
        let Some(t) = &self.cfg.tiering else { return };
        let (root, s3) = (self.root.clone(), t.s3.clone());
        tokio::task::spawn_blocking(move || {
            if let Err(e) = tier_objects::run_deletes(&root, &crate::storage::s3::S3Client::new(s3)) {
                tracing::warn!(error = %e, "S3 deletes failed; they will be retried");
            }
        });
    }

    /// Number of segments and open handles (observability/tests).
    pub fn segment_stats(&self, exchange: &str) -> Option<(usize, usize)> {
        let log = self.log(exchange).ok()?;
        Some((log.segment_count(), log.open_segment_handles()))
    }
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, StorageError> + Send + 'static,
) -> Result<T, StorageError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| StorageError::Io(format!("tarefa de I/O falhou: {e}")))?
}

/// Writes run on the dedicated write threads (see `io_lanes`).
async fn write<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, StorageError> + Send + 'static,
) -> Result<T, StorageError> {
    io_lanes::write(f).await.map_err(|e| StorageError::Io(e.to_string()))?
}

/// Reads wait for a permit of their lane (see `io_lanes`).
async fn read<T: Send + 'static>(
    lane: Lane,
    f: impl FnOnce() -> Result<T, StorageError> + Send + 'static,
) -> Result<T, StorageError> {
    io_lanes::read(lane, f).await.map_err(|e| StorageError::Io(e.to_string()))?
}

/// Aggregate reads up to this many events are point lookups (the publish
/// path reads one event to check idempotency): they use the tail lane.
const SMALL_AGGREGATE_READ: usize = 16;

#[async_trait]
impl EventLogStore for FsLogStore {
    async fn sync_all(&self) -> Result<(), StorageError> {
        if self.cfg.sync_appends {
            return Ok(());
        }
        let logs: Vec<Arc<ExchangeLog>> = self.logs.read().unwrap().values().cloned().collect();
        write(move || logs.iter().try_for_each(|l| l.sync())).await
    }

    async fn open_exchange(
        &self,
        exchange: &str,
        options: ExchangeStorageOptions,
    ) -> Result<(), StorageError> {
        if self.logs.read().unwrap().contains_key(exchange) {
            return Ok(());
        }
        let seg = if options.segment_max_bytes == 0 {
            self.cfg.default_segment_max_bytes
        } else {
            options.segment_max_bytes
        };
        let cfg = SegmentConfig {
            segment_max_bytes: seg.clamp(MIN_SEGMENT_BYTES, MAX_SEGMENT_BYTES),
            max_open_segments: self.cfg.max_open_segments,
            max_batch_raw_bytes: self.cfg.max_batch_raw_bytes,
            sync_appends: self.cfg.sync_appends,
            compression: options.compression,
            idempotency_window_ms: options.idempotency_window(),
            tiering: self.cfg.tiering.as_ref().map(|t| {
                Arc::new(segment_manager::Tiering {
                    client: crate::storage::s3::S3Client::new(t.s3.clone()),
                    prefix: fs_name(exchange),
                    // Recovery reads the transaction log before the broker
                    // starts: it never depends on S3.
                    keep_local: if exchange == crate::core::broker::TX_LOG { usize::MAX } else { t.keep_local },
                })
            }),
        };
        let dir = self.exchange_dir(exchange).join("segments");
        let name = exchange.to_string();
        let (log, report) = blocking(move || ExchangeLog::open(&dir, cfg)).await?;
        tracing::info!(
            exchange = %name,
            segments = report.segments,
            next_offset = report.next_offset,
            truncated_bytes = report.truncated_bytes,
            "log da exchange aberto"
        );
        let log = self
            .logs
            .write()
            .unwrap()
            .entry(exchange.to_string())
            .or_insert_with(|| Arc::new(log))
            .clone();
        if log.health().summaries_pending > 0 {
            // Legacy closed segments: summaries are generated in the
            // background, never on the boot path.
            let name = exchange.to_string();
            tokio::task::spawn_blocking(move || match log.backfill_summaries() {
                Ok(n) => tracing::info!(exchange = %name, generated = n, "segment summaries backfilled"),
                Err(e) => tracing::warn!(exchange = %name, error = %e, "segment summary backfill failed"),
            });
        }
        Ok(())
    }

    async fn configure(
        &self,
        exchange: &str,
        options: ExchangeStorageOptions,
    ) -> Result<(), StorageError> {
        let log = self.log(exchange)?;
        let seg = if options.segment_max_bytes == 0 {
            self.cfg.default_segment_max_bytes
        } else {
            options.segment_max_bytes
        };
        log.set_options(
            seg.clamp(MIN_SEGMENT_BYTES, MAX_SEGMENT_BYTES),
            options.compression,
        );
        log.set_idempotency_window(options.idempotency_window());
        Ok(())
    }

    async fn compact_cold(&self, max_segments: usize) -> Result<usize, StorageError> {
        let mut logs: Vec<(String, Arc<ExchangeLog>)> =
            self.logs.read().unwrap().iter().map(|(n, l)| (n.clone(), l.clone())).collect();
        self.spawn_s3_deletes();
        if logs.is_empty() {
            return Ok(0);
        }
        // Taking turns: a busy exchange may use the whole budget of a round.
        logs.sort_by(|a, b| a.0.cmp(&b.0));
        let first = self.rounds.fetch_add(1, Ordering::Relaxed) % logs.len();
        logs.rotate_left(first);
        let mut total = 0;
        let mut s3_up = true;
        for (name, log) in logs {
            if total >= max_segments {
                break;
            }
            let budget = max_segments - total;
            // Bulk background work: it takes a historical permit, so it
            // competes with replays and never with the write path.
            // Cold layer first (Zstd), then tiering of old segments to S3.
            // An error stays with its exchange, and does not keep the
            // segments that are ready from going to S3.
            let l = log.clone();
            let compacted = read(Lane::Historical, move || l.compact_cold(budget)).await.unwrap_or_else(|e| {
                tracing::error!(exchange = %name, error = %e, "cold compaction failed");
                0
            });
            total += compacted;
            if !s3_up {
                continue;
            }
            let budget = budget.saturating_sub(compacted).max(1);
            match read(Lane::Historical, move || log.tier_segments(budget)).await {
                Ok(n) => total += n,
                Err(e) => {
                    // S3 fails for every exchange alike: next round.
                    s3_up = !matches!(e, StorageError::Unavailable(_));
                    tracing::error!(exchange = %name, error = %e, "S3 tiering failed; segments stay local");
                }
            }
        }
        Ok(total)
    }

    async fn delete_exchange(&self, exchange: &str) -> Result<(), StorageError> {
        let log = self.logs.write().unwrap().remove(exchange);
        let dir = self.exchange_dir(exchange);
        blocking(move || {
            if let Some(log) = log {
                log.drop_objects();
            }
            match fs::remove_dir_all(&dir) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(e.into()),
            }
        })
        .await?;
        self.spawn_s3_deletes();
        Ok(())
    }

    async fn append(
        &self,
        exchange: &str,
        batch: Vec<NewEvent>,
    ) -> Result<Vec<AppendReceipt>, StorageError> {
        let log = self.log(exchange)?;
        write(move || log.append(batch)).await
    }

    async fn read_from(
        &self,
        exchange: &str,
        from_offset: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError> {
        let log = self.log(exchange)?;
        let lane = if log.reads_tail(from_offset) { Lane::Tail } else { Lane::Historical };
        read(lane, move || log.read_from(from_offset, limit)).await
    }

    async fn read_many(&self, exchange: &str, offsets: &[u64]) -> Vec<Result<Option<StoredEvent>, StorageError>> {
        let log = match self.log(exchange) {
            Ok(log) => log,
            Err(e) => return offsets.iter().map(|_| Err(e.clone())).collect(),
        };
        let Some(&first) = offsets.first() else {
            return Vec::new();
        };
        // One permit and one blocking task for the whole call, so it only
        // serves the leading offsets that belong to the same lane.
        let floor = log.tail_floor();
        let tail = first >= floor;
        let wanted: Vec<u64> = offsets.iter().copied().take_while(|&o| (o >= floor) == tail).collect();
        let lane = if tail { Lane::Tail } else { Lane::Historical };
        match read(lane, move || Ok(log.read_many(&wanted))).await {
            Ok(events) => events,
            Err(e) => vec![Err(e)],
        }
    }

    async fn latest_version(
        &self,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<Option<u64>, StorageError> {
        let log = self.log(exchange)?;
        let agg = aggregate_id.to_string();
        read(Lane::Tail, move || log.latest_version(&agg)).await
    }

    async fn latest_global_offset(&self, exchange: &str) -> Result<u64, StorageError> {
        Ok(self.log(exchange)?.latest_offset())
    }

    async fn truncate_before(&self, exchange: &str, before: u64) -> Result<u64, StorageError> {
        let log = self.log(exchange)?;
        let old = log.log_start();
        let start = write(move || log.truncate_before(before)).await?;
        if start > old {
            self.spawn_s3_deletes();
        }
        Ok(start)
    }

    async fn log_start(&self, exchange: &str) -> Result<u64, StorageError> {
        Ok(self.log(exchange)?.log_start())
    }

    async fn reset_log(&self, exchange: &str, start: u64) -> Result<(), StorageError> {
        let log = self.log(exchange)?;
        write(move || log.reset(start)).await
    }

    async fn segment_sizes(&self, exchange: &str) -> Result<Vec<(u64, u64, u64)>, StorageError> {
        Ok(self.log(exchange)?.segment_sizes())
    }

    async fn retired_versions(&self, exchange: &str) -> Result<Vec<(String, u64)>, StorageError> {
        Ok(self.log(exchange)?.retired_versions().into_iter().collect())
    }

    async fn seed_versions(&self, exchange: &str, versions: &[(String, u64)]) -> Result<(), StorageError> {
        let log = self.log(exchange)?;
        let versions = versions.to_vec();
        write(move || log.seed_versions(&versions)).await
    }

    async fn storage_health(
        &self,
        exchange: &str,
    ) -> Result<Option<crate::storage::traits::StorageHealth>, StorageError> {
        Ok(Some(self.log(exchange)?.health()))
    }

    async fn accept_data_loss(
        &self,
        exchange: &str,
    ) -> Result<crate::storage::traits::StorageHealth, StorageError> {
        let log = self.log(exchange)?;
        write(move || log.accept_data_loss()).await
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
        let log = self.log(exchange)?;
        let keys = keys.to_vec();
        read(Lane::Tail, move || log.find_message_ids(&keys, window_ms)).await
    }

    async fn read_aggregate(
        &self,
        exchange: &str,
        aggregate_id: &str,
        from_version: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError> {
        let log = self.log(exchange)?;
        let agg = aggregate_id.to_string();
        let lane = if limit <= SMALL_AGGREGATE_READ { Lane::Tail } else { Lane::Historical };
        read(lane, move || log.read_aggregate(&agg, from_version, limit)).await
    }

    async fn save_snapshot(
        &self,
        exchange: &str,
        aggregate_id: &str,
        snapshot: AggregateSnapshot,
    ) -> Result<(), StorageError> {
        let log = self.log(exchange)?;
        let agg = aggregate_id.to_string();
        write(move || log.save_snapshot(&agg, &snapshot)).await
    }

    async fn load_snapshot(
        &self,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<Option<AggregateSnapshot>, StorageError> {
        let log = self.log(exchange)?;
        let agg = aggregate_id.to_string();
        read(Lane::Tail, move || log.load_snapshot(&agg)).await
    }
}

/// Topology persisted in `data/cluster/topology.json` (tmp + fsync + rename).
pub struct FsTopologyStore {
    path: PathBuf,
}

impl FsTopologyStore {
    pub fn new(cluster_dir: impl Into<PathBuf>) -> Result<Self, StorageError> {
        let dir = cluster_dir.into();
        fs::create_dir_all(&dir)?;
        Ok(Self {
            path: dir.join("topology.json"),
        })
    }
}

#[async_trait]
impl TopologyStore for FsTopologyStore {
    async fn load(&self) -> Result<TopologySnapshot, StorageError> {
        match fs::read(&self.path) {
            Ok(b) => serde_json::from_slice(&b).map_err(|e| StorageError::Codec(e.to_string())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(TopologySnapshot::default()),
            Err(e) => Err(e.into()),
        }
    }

    async fn save(&self, snapshot: &TopologySnapshot) -> Result<(), StorageError> {
        let bytes =
            serde_json::to_vec_pretty(snapshot).map_err(|e| StorageError::Codec(e.to_string()))?;
        let path = self.path.clone();
        blocking(move || {
            let tmp = path.with_extension("json.tmp");
            {
                let mut f = fs::File::create(&tmp)?;
                f.write_all(&bytes)?;
                f.sync_all()?;
            }
            fs::rename(&tmp, &path)?;
            if let Some(dir) = path.parent() {
                fs::File::open(dir)?.sync_all()?;
            }
            Ok(())
        })
        .await
    }
}

/// *Storage Traits* conformance suite: every future connector
/// (`postgres`, `embedded_kv`, `hybrid`) must pass exactly the same
/// scenarios.
#[cfg(test)]
pub mod conformance {
    use super::*;
    use crate::core::message::MessageProperties;
    use crate::core::value::FieldValue;

    pub fn ev(agg: &str, v: u64, rk: &str) -> NewEvent {
        let mut p = MessageProperties::default();
        p.headers.insert("regiao".into(), FieldValue::str("br"));
        NewEvent {
            timestamp_ms: crate::storage::traits::now_ms(),
            aggregate_id: Some(agg.into()),
            version: Some(v),
            message_id: Some(format!("{agg}-{v}")),
            routing_key: rk.into(),
            properties: p,
            payload: format!("{agg}:{v}").into_bytes().into(),
            dead_letter_copy: false,
        }
    }

    pub async fn run_event_log_suite(store: &dyn EventLogStore) {
        store
            .open_exchange("conf", ExchangeStorageOptions::default())
            .await
            .unwrap();
        assert_eq!(store.latest_global_offset("conf").await.unwrap(), 0);
        assert!(store.read_from("conf", 0, 10).await.unwrap().is_empty());

        let r = store
            .append("conf", vec![ev("a", 1, "x"), ev("b", 1, "y")])
            .await
            .unwrap();
        assert_eq!(
            r.iter().map(|r| r.global_offset).collect::<Vec<_>>(),
            vec![1, 2]
        );
        store.append("conf", vec![ev("a", 2, "x")]).await.unwrap();
        assert_eq!(store.latest_global_offset("conf").await.unwrap(), 3);
        assert_eq!(store.latest_version("conf", "a").await.unwrap(), Some(2));
        assert_eq!(store.latest_version("conf", "zzz").await.unwrap(), None);

        // A version conflict does not change the log.
        assert!(matches!(
            store.append("conf", vec![ev("a", 2, "x")]).await,
            Err(StorageError::VersionConflict { .. })
        ));
        assert_eq!(store.latest_global_offset("conf").await.unwrap(), 3);

        // Reading preserves routing_key, headers, message_id and payload.
        let all = store.read_from("conf", 0, 100).await.unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[1].routing_key, "y");
        assert_eq!(all[1].message_id.as_deref(), Some("b-1"));
        assert_eq!(&all[1].payload[..], b"b:1");
        assert_eq!(
            all[1].properties.headers.get("regiao"),
            Some(&FieldValue::str("br"))
        );
        let page = store.read_from("conf", 2, 1).await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].global_offset, 2);

        // ReadAggregate returns only that aggregate, in version order.
        let a = store.read_aggregate("conf", "a", 1, 100).await.unwrap();
        assert_eq!(
            a.iter().map(|e| e.version).collect::<Vec<_>>(),
            vec![Some(1), Some(2)]
        );
        let a2 = store.read_aggregate("conf", "a", 2, 100).await.unwrap();
        assert_eq!(a2.len(), 1);
        assert_eq!(a2[0].global_offset, 3);

        // Snapshots per AggregateId.
        let snap = AggregateSnapshot {
            version: 2,
            content_type: Some("application/json".into()),
            payload: b"{\"total\":2}".to_vec(),
        };
        store
            .save_snapshot("conf", "a", snap.clone())
            .await
            .unwrap();
        assert_eq!(store.load_snapshot("conf", "a").await.unwrap(), Some(snap));
        assert_eq!(store.load_snapshot("conf", "b").await.unwrap(), None);

        // Persistent idempotency index.
        let key = |a: Option<&str>, m: &str| MessageKey {
            aggregate_id: a.map(str::to_string),
            message_id: m.to_string(),
        };
        let hits = store
            .find_message_ids(
                "conf",
                &[key(Some("a"), "a-2"), key(Some("a"), "zzz"), key(Some("b"), "a-2")],
                1_000,
            )
            .await
            .unwrap();
        assert_eq!(
            hits[0].map(|h| (h.global_offset, h.version)),
            Some((3, Some(2)))
        );
        assert!(hits[1].is_none() && hits[2].is_none());
        let now = crate::storage::traits::now_ms();
        let lane = |m: &str, ts: u64| NewEvent {
            timestamp_ms: ts,
            aggregate_id: None,
            version: None,
            message_id: Some(m.into()),
            routing_key: "lane".into(),
            properties: Default::default(),
            payload: bytes::Bytes::from_static(b"l"),
            dead_letter_copy: false,
        };
        let mut dl = ev("a", 1, "x");
        dl.message_id = Some("dl-1".into());
        dl.dead_letter_copy = true;
        store
            .append("conf", vec![lane("l-1", now), lane("l-old", now - 10_000), dl])
            .await
            .unwrap();
        let hits = store
            .find_message_ids(
                "conf",
                &[
                    key(None, "l-1"),
                    key(None, "l-old"),
                    key(None, "a-2"),
                    key(Some("a"), "dl-1"),
                ],
                5_000,
            )
            .await
            .unwrap();
        assert_eq!(hits[0].map(|h| (h.global_offset, h.version)), Some((4, None)));
        assert!(hits[1].is_none(), "outside the window");
        assert!(hits[2].is_none(), "aggregate-scoped id is not an aggregate-less one");
        assert!(hits[3].is_none(), "dead-letter copies never match");
        let off = store
            .find_message_ids("conf", &[key(None, "l-1")], 0)
            .await
            .unwrap();
        assert!(off[0].is_none(), "window 0 disables aggregate-less dedup");

        // Retention (connectors that support it): deleted events are gone,
        // versions stay, offsets keep counting.
        match store.truncate_before("conf", 3).await {
            Ok(start) => {
                assert!((1..=3).contains(&start), "start {start}");
                assert_eq!(store.log_start("conf").await.unwrap(), start);
                let left = store.read_from("conf", 1, 100).await.unwrap();
                assert!(left.iter().all(|e| e.global_offset >= start));
                assert_eq!(store.latest_version("conf", "a").await.unwrap(), Some(2));
                assert_eq!(store.latest_version("conf", "b").await.unwrap(), Some(1));
                assert!(matches!(
                    store.append("conf", vec![ev("b", 1, "y")]).await,
                    Err(StorageError::VersionConflict { .. })
                ), "a deleted version is never reused");
                let head = store.latest_global_offset("conf").await.unwrap();
                let r = store.append("conf", vec![ev("b", 2, "y")]).await.unwrap();
                assert_eq!(r[0].global_offset, head + 1);
            }
            Err(StorageError::Unsupported(_)) => {}
            Err(e) => panic!("truncate_before: {e}"),
        }

        // Size-based retention: just enough goes, and never the newest event.
        store.open_exchange("conf-size", ExchangeStorageOptions::default()).await.unwrap();
        let sized = |v| NewEvent { payload: vec![7u8; 1000].into(), ..ev("s", v, "e") };
        for v in 1..=10 {
            store.append("conf-size", vec![sized(v)]).await.unwrap();
        }
        let first = |max, until| store.first_within_size("conf-size", max, until);
        assert_eq!(first(1 << 20, u64::MAX).await.unwrap(), 1);
        if store.segment_sizes("conf-size").await.unwrap().is_empty() {
            // One unit per event, of a bit more than 1000 bytes.
            assert_eq!(first(5_000, u64::MAX).await.unwrap(), 7);
            assert_eq!(first(5_000, 4).await.unwrap(), 4);
            assert_eq!(first(0, u64::MAX).await.unwrap(), 10);
            // The size is kept up to date by appends and truncations.
            assert_eq!(store.truncate_before("conf-size", 7).await.unwrap(), 7);
            assert_eq!(first(5_000, u64::MAX).await.unwrap(), 7);
            store.append("conf-size", vec![sized(11), sized(12)]).await.unwrap();
            assert_eq!(first(5_000, u64::MAX).await.unwrap(), 9);
            // Truncated past what was counted, and restarted.
            store.append("conf-size", vec![sized(13), sized(14)]).await.unwrap();
            assert_eq!(store.truncate_before("conf-size", 14).await.unwrap(), 14);
            assert_eq!(first(500, u64::MAX).await.unwrap(), 14);
            assert_eq!(store.truncate_before("conf-size", 15).await.unwrap(), 15);
            assert_eq!(first(0, u64::MAX).await.unwrap(), 15);
            store.reset_log("conf-size", 15).await.unwrap();
            store.append("conf-size", vec![sized(15), sized(16)]).await.unwrap();
            assert_eq!(first(1_500, u64::MAX).await.unwrap(), 16);
        } else {
            assert_eq!(first(0, u64::MAX).await.unwrap(), 1, "the only segment stays");
        }

        // Restore path (connectors with reset_log): a log restarted at a
        // later offset keeps its retired versions, and an empty log seeded
        // with them continues the same version sequence.
        store.open_exchange("conf-src", ExchangeStorageOptions::default()).await.unwrap();
        store
            .append("conf-src", vec![ev("a", 1, "x"), ev("a", 2, "x"), ev("b", 1, "x")])
            .await
            .unwrap();
        match store.reset_log("conf-src", 10).await {
            Ok(()) => {
                assert_eq!(store.log_start("conf-src").await.unwrap(), 10);
                assert_eq!(store.latest_global_offset("conf-src").await.unwrap(), 9);
                let mut retired = store.retired_versions("conf-src").await.unwrap();
                retired.sort();
                assert_eq!(retired, vec![("a".to_string(), 2), ("b".to_string(), 1)]);

                store.open_exchange("conf-dst", ExchangeStorageOptions::default()).await.unwrap();
                store.reset_log("conf-dst", 4).await.unwrap();
                store.seed_versions("conf-dst", &retired).await.unwrap();
                assert_eq!(store.latest_version("conf-dst", "a").await.unwrap(), Some(2));
                assert!(matches!(
                    store.append("conf-dst", vec![ev("a", 1, "y")]).await,
                    Err(StorageError::VersionConflict { .. })
                ), "a seeded version is never reused");
                let r = store.append("conf-dst", vec![ev("a", 3, "y"), ev("c", 1, "y")]).await.unwrap();
                assert_eq!(r[0].global_offset, 4, "offsets continue at the log start");
                let mut retired = store.retired_versions("conf-dst").await.unwrap();
                retired.sort();
                assert_eq!(retired, vec![("a".to_string(), 2), ("b".to_string(), 1)]);
                store.delete_exchange("conf-dst").await.unwrap();
            }
            Err(StorageError::Unsupported(_)) => {}
            Err(e) => panic!("reset_log: {e}"),
        }
        store.delete_exchange("conf-src").await.unwrap();

        // Missing exchange.
        assert!(store.read_from("nope", 0, 1).await.is_err());

        store.delete_exchange("conf").await.unwrap();
        assert!(store.latest_global_offset("conf").await.is_err());
    }

    #[tokio::test]
    async fn fs_log_passes_conformance_suite() {
        let d = tempfile::tempdir().unwrap();
        let store = FsLogStore::new(d.path(), FsLogConfig::default()).unwrap();
        run_event_log_suite(&store).await;
    }

    #[tokio::test]
    async fn topology_roundtrip() {
        let d = tempfile::tempdir().unwrap();
        let t = FsTopologyStore::new(d.path()).unwrap();
        assert_eq!(t.load().await.unwrap(), TopologySnapshot::default());
        let mut snap = TopologySnapshot::default();
        snap.queues.push(crate::storage::traits::QueueDef {
            name: "q".into(),
            durable: true,
            exclusive: false,
            auto_delete: false,
            arguments: [("x-max-retries".to_string(), FieldValue::I32(3))].into(),
        });
        t.save(&snap).await.unwrap();
        assert_eq!(t.load().await.unwrap(), snap);
    }
}
