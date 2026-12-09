//! Raft storage adapters over the local connectors (Phase 3):
//!
//! - [`RaftLog`]: `RaftLogStorage` on redb (`raft/log.redb`), every append
//!   committed with fsync before `IOFlushed` is signalled. Entries are
//!   binary ([`super::wire`]); JSON entries written by older versions are
//!   still read.
//! - [`StoreStateMachine`]: `RaftStateMachine` that applies replicated
//!   [`Command`]s to this node's own `EventLogStore` / `QueueStateStore` /
//!   `TopologyStore` (fs_log, embedded_kv...). Application is deterministic and
//!   idempotent, so replaying entries after a crash never duplicates events:
//!   appends carry the `expected_first` offset computed by the leader, and all
//!   queue transitions are idempotent by construction.
//!
//! Durability is written once, in the Raft log. The local stores take
//! appends without `fsync` and are made durable in periodic checkpoints;
//! only then is the applied index recorded (`applied.json`). After a crash
//! the node resumes from the last checkpoint and replays the rest of the
//! Raft log, which is never purged past a checkpoint (snapshots checkpoint
//! first). So the applied index on disk never runs ahead of durable data.

use super::raft_node::{Command, CommandResult, TypeConfig};
use crate::storage::traits::{
    EventLogStore, ExchangeStorageOptions, NewEvent, QueueRecoveredState, QueueStateStore,
    StorageError, StoredEvent, TopologySnapshot, TopologyStore,
};
use futures::{Stream, TryStreamExt};
use openraft::alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
    RaftStateMachine,
};
use openraft::{EntryPayload, OptionalSend};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use std::io::{self, Cursor};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock};

/// Entries applied between two checkpoints of the local stores, at most.
const CHECKPOINT_ENTRIES: u64 = 8192;
/// Time between two checkpoints while entries are being applied, at most.
const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(1);

const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_log");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_meta");

fn io_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

/// Raft log on redb.
#[derive(Clone)]
pub struct RaftLog {
    db: Arc<Database>,
}

impl RaftLog {
    pub fn open(dir: &Path) -> io::Result<Self> {
        Self::open_with_cache(dir, 32 * 1024 * 1024)
    }

    pub fn open_with_cache(dir: &Path, cache_bytes: usize) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let db = Database::builder()
            .set_cache_size(cache_bytes.max(1024 * 1024))
            .create(dir.join("log.redb"))
            .map_err(io_err)?;
        let tx = db.begin_write().map_err(io_err)?;
        {
            tx.open_table(LOG).map_err(io_err)?;
            tx.open_table(META).map_err(io_err)?;
        }
        tx.commit().map_err(io_err)?;
        Ok(Self { db: Arc::new(db) })
    }

    fn get_meta<T: for<'de> Deserialize<'de>>(&self, key: &str) -> io::Result<Option<T>> {
        let tx = self.db.begin_read().map_err(io_err)?;
        let t = tx.open_table(META).map_err(io_err)?;
        match t.get(key).map_err(io_err)? {
            None => Ok(None),
            Some(v) => Ok(Some(serde_json::from_slice(v.value()).map_err(io_err)?)),
        }
    }

    fn put_meta<T: Serialize>(&self, key: &str, value: &T) -> io::Result<()> {
        let bytes = serde_json::to_vec(value).map_err(io_err)?;
        let tx = self.db.begin_write().map_err(io_err)?;
        tx.open_table(META)
            .map_err(io_err)?
            .insert(key, bytes.as_slice())
            .map_err(io_err)?;
        tx.commit().map_err(io_err)
    }

    async fn blocking<T: Send + 'static>(
        &self,
        f: impl FnOnce(&RaftLog) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let me = self.clone();
        tokio::task::spawn_blocking(move || f(&me))
            .await
            .map_err(io_err)?
    }

    /// Log writes (append, truncate, purge, vote) run on the dedicated write
    /// threads, never behind reads on the shared blocking pool.
    async fn write<T: Send + 'static>(
        &self,
        f: impl FnOnce(&RaftLog) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let me = self.clone();
        crate::storage::io_lanes::write(move || f(&me))
            .await
            .map_err(|e| io::Error::other(e.to_string()))?
    }
}

impl RaftLogReader<TypeConfig> for RaftLog {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<TypeConfig>>, io::Error> {
        let start = match range.start_bound() {
            std::ops::Bound::Included(s) => *s,
            std::ops::Bound::Excluded(s) => s + 1,
            std::ops::Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            std::ops::Bound::Included(e) => e.saturating_add(1),
            std::ops::Bound::Excluded(e) => *e,
            std::ops::Bound::Unbounded => u64::MAX,
        };
        self.blocking(move |me| {
            let tx = me.db.begin_read().map_err(io_err)?;
            let t = tx.open_table(LOG).map_err(io_err)?;
            let mut out = Vec::new();
            if start >= end {
                return Ok(out);
            }
            for item in t.range(start..end).map_err(io_err)? {
                let (_, v) = item.map_err(io_err)?;
                out.push(super::wire::decode(v.value())?);
            }
            Ok(out)
        })
        .await
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<TypeConfig>>, io::Error> {
        self.blocking(|me| me.get_meta("vote")).await
    }
}

impl RaftLogStorage<TypeConfig> for RaftLog {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        self.blocking(|me| {
            let purged: Option<LogIdOf<TypeConfig>> = me.get_meta("purged")?;
            let tx = me.db.begin_read().map_err(io_err)?;
            let t = tx.open_table(LOG).map_err(io_err)?;
            let last = match t.last().map_err(io_err)? {
                Some((_, v)) => {
                    let e: EntryOf<TypeConfig> = super::wire::decode(v.value())?;
                    Some(e.log_id())
                }
                None => purged,
            };
            Ok(LogState {
                last_purged_log_id: purged,
                last_log_id: last,
            })
        })
        .await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> Result<(), io::Error> {
        let vote = *vote;
        self.write(move |me| me.put_meta("vote", &vote)).await
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        self.write(move |me| me.put_meta("committed", &committed))
            .await
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<TypeConfig>>, io::Error> {
        self.blocking(|me| {
            Ok(me
                .get_meta::<Option<LogIdOf<TypeConfig>>>("committed")?
                .flatten())
        })
        .await
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + OptionalSend,
    {
        let encoded: Vec<(u64, Vec<u8>)> = entries
            .into_iter()
            .map(|e| Ok((e.index(), super::wire::encode(&e)?)))
            .collect::<io::Result<_>>()?;
        let res = self
            .write(move |me| {
                // Immediate durability: fsync before acknowledging the append.
                let tx = me.db.begin_write().map_err(io_err)?;
                {
                    let mut t = tx.open_table(LOG).map_err(io_err)?;
                    for (i, bytes) in &encoded {
                        t.insert(*i, bytes.as_slice()).map_err(io_err)?;
                    }
                }
                tx.commit().map_err(io_err)
            })
            .await;
        match res {
            Ok(()) => {
                callback.io_completed(Ok(()));
                Ok(())
            }
            Err(e) => {
                callback.io_completed(Err(io::Error::new(e.kind(), e.to_string())));
                Err(e)
            }
        }
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        let from = last_log_id.map(|l| l.index() + 1).unwrap_or(0);
        self.write(move |me| {
            let tx = me.db.begin_write().map_err(io_err)?;
            tx.open_table(LOG)
                .map_err(io_err)?
                .retain_in(from.., |_, _| false)
                .map_err(io_err)?;
            tx.commit().map_err(io_err)
        })
        .await
    }

    async fn purge(&mut self, log_id: LogIdOf<TypeConfig>) -> Result<(), io::Error> {
        self.write(move |me| {
            me.put_meta("purged", &Some(log_id))?;
            let tx = me.db.begin_write().map_err(io_err)?;
            tx.open_table(LOG)
                .map_err(io_err)?
                .retain_in(..=log_id.index(), |_, _| false)
                .map_err(io_err)?;
            tx.commit().map_err(io_err)
        })
        .await
    }
}

/// This node's local connectors (the replicated state machine).
#[derive(Clone)]
pub struct LocalStores {
    pub events: Arc<dyn EventLogStore>,
    pub queues: Arc<dyn QueueStateStore>,
    pub topology: Arc<dyn TopologyStore>,
}

/// Writes `bytes` to `path` atomically and durably (temp file, `fsync`,
/// rename, directory `fsync`).
fn write_durably(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let tmp = path.with_extension("tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    std::fs::rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

#[derive(Serialize, Deserialize, Default, Clone)]
pub struct AppliedMeta {
    last_applied: Option<LogIdOf<TypeConfig>>,
    membership: StoredMembershipOf<TypeConfig>,
}

/// Raft snapshot **by reference**: topology, queue states and the head of
/// every exchange log — never the events. Exchange logs are immutable and
/// identical (same events at the same offsets) on every replica, so a
/// lagging follower installing the snapshot pulls only the offsets it is
/// missing, in bounded chunks, from the node that built it. Snapshot memory
/// is O(topology + queue state) instead of O(log size).
#[derive(Serialize, Deserialize, Default)]
struct StateManifest {
    /// Node that built the snapshot (holds every referenced event).
    source: u64,
    topology: TopologySnapshot,
    exchanges: Vec<(String, ExchangeStorageOptions, u64)>,
    queues: Vec<(String, QueueRecoveredState)>,
    /// First stored offset of each exchange (retention).
    starts: Vec<(String, u64)>,
    /// Aggregate versions below each log start (seeded after `reset_log`).
    retired: Vec<(String, Vec<(String, u64)>)>,
}

/// Pulls committed events of a group from a peer (snapshot install).
#[async_trait::async_trait]
pub trait EventFetcher: Send + Sync {
    fn me(&self) -> u64;
    fn peers(&self) -> Vec<u64>;
    async fn fetch(
        &self,
        peer: u64,
        exchange: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, String>;
    /// First offset `peer` still stores for `exchange` and the version floors
    /// of the aggregates whose earlier events its retention deleted.
    async fn log_floor(&self, peer: u64, exchange: &str) -> Result<(u64, Vec<(String, u64)>), String>;
}

/// Events pulled per request while installing a snapshot.
const FETCH_CHUNK: usize = 1024;

type CurrentSnapshot = (SnapshotMetaOf<TypeConfig>, Vec<u8>);

#[derive(Clone)]
pub struct StoreStateMachine {
    stores: LocalStores,
    meta_path: PathBuf,
    meta: Arc<RwLock<AppliedMeta>>,
    snapshot: Arc<RwLock<Option<CurrentSnapshot>>>,
    /// Storage options of every exchange (needed to rebuild from a snapshot).
    options: Arc<RwLock<std::collections::HashMap<String, ExchangeStorageOptions>>>,
    fetcher: Option<Arc<dyn EventFetcher>>,
    checkpoints: Arc<Mutex<Checkpoints>>,
}

/// Progress of the durable checkpoints (see the module docs).
struct Checkpoints {
    /// Applied index recorded by the last checkpoint.
    durable: Option<LogIdOf<TypeConfig>>,
    /// Entries applied since then.
    pending: u64,
    last: Instant,
}

impl StoreStateMachine {
    pub fn open(dir: &Path, stores: LocalStores) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let meta_path = dir.join("applied.json");
        let meta = match std::fs::read(&meta_path) {
            Ok(b) => serde_json::from_slice(&b).map_err(io_err)?,
            Err(_) => AppliedMeta::default(),
        };
        let durable = meta.last_applied;
        Ok(Self {
            stores,
            meta_path,
            meta: Arc::new(RwLock::new(meta)),
            snapshot: Arc::new(RwLock::new(None)),
            options: Arc::new(RwLock::new(Default::default())),
            fetcher: None,
            checkpoints: Arc::new(Mutex::new(Checkpoints { durable, pending: 0, last: Instant::now() })),
        })
    }

    pub fn with_fetcher(mut self, f: Arc<dyn EventFetcher>) -> Self {
        self.fetcher = Some(f);
        self
    }

    pub fn stores(&self) -> &LocalStores {
        &self.stores
    }

    /// Reopens every exchange of the local topology (boot). Connectors only
    /// know the exchanges opened in this process: without this a restarted
    /// replica would fail to apply appends, report no storage health and
    /// build snapshots missing those exchanges.
    pub async fn reopen_exchanges(&self) -> io::Result<usize> {
        let topo = self.stores.topology.load().await.map_err(io_err)?;
        let mut opts = self.options.write().await;
        let mut n = 0;
        for def in topo.exchanges.iter().filter(|d| crate::core::broker::partition_count(d) == 1) {
            let o = crate::core::broker::exchange_options(def);
            self.stores.events.open_exchange(&def.name, o.clone()).await.map_err(io_err)?;
            opts.insert(def.name.clone(), o);
            n += 1;
        }
        Ok(n)
    }

    /// Opens `exchange` on demand (an append replayed after a restart whose
    /// `OpenExchange` entry was applied before it).
    async fn ensure_open(&self, exchange: &str) -> Result<(), StorageError> {
        let known = self.options.read().await.get(exchange).cloned();
        let options = match known {
            Some(o) => o,
            None => {
                let topo = self.stores.topology.load().await?;
                topo.exchanges
                    .iter()
                    .find(|d| d.name == exchange)
                    .map(crate::core::broker::exchange_options)
                    .unwrap_or_default()
            }
        };
        self.stores.events.open_exchange(exchange, options.clone()).await?;
        self.options.write().await.insert(exchange.to_string(), options);
        Ok(())
    }

    /// Makes the local stores durable up to the entries applied so far,
    /// then records that position as the applied index a restart resumes
    /// from. Returns the recorded position.
    pub async fn checkpoint(&self) -> io::Result<AppliedMeta> {
        let mut c = self.checkpoints.lock().await;
        // Read before syncing: everything applied up to here is covered.
        let target = self.meta.read().await.clone();
        self.stores.events.sync_all().await.map_err(io_err)?;
        self.stores.queues.sync_all().await.map_err(io_err)?;
        if target.last_applied != c.durable {
            let bytes = serde_json::to_vec(&target).map_err(io_err)?;
            let path = self.meta_path.clone();
            tokio::task::spawn_blocking(move || write_durably(&path, &bytes))
                .await
                .map_err(io_err)??;
            c.durable = target.last_applied;
        }
        c.pending = 0;
        c.last = Instant::now();
        Ok(target)
    }

    /// Counts `applied` entries and checkpoints when one is due.
    async fn note_applied(&self, applied: u64) -> io::Result<()> {
        let due = {
            let mut c = self.checkpoints.lock().await;
            c.pending += applied;
            c.pending >= CHECKPOINT_ENTRIES || c.last.elapsed() >= CHECKPOINT_INTERVAL
        };
        if due {
            self.checkpoint().await?;
        }
        Ok(())
    }

    /// Applies one replicated command to the local connectors.
    pub async fn exec(&self, cmd: Command) -> CommandResult {
        let s = &self.stores;
        let r: Result<CommandResult, StorageError> = async {
            match cmd {
                Command::Noop => Ok(CommandResult::Ok),
                Command::OpenExchange { exchange, options } => {
                    s.events.open_exchange(&exchange, options.clone()).await?;
                    self.options.write().await.insert(exchange, options);
                    Ok(CommandResult::Ok)
                }
                Command::Configure { exchange, options } => {
                    s.events.configure(&exchange, options.clone()).await?;
                    self.options.write().await.insert(exchange, options);
                    Ok(CommandResult::Ok)
                }
                Command::DeleteExchange { exchange } => {
                    match s.events.delete_exchange(&exchange).await {
                        Ok(()) | Err(StorageError::ExchangeNotFound(_)) => {}
                        Err(e) => return Err(e),
                    }
                    self.options.write().await.remove(&exchange);
                    Ok(CommandResult::Ok)
                }
                Command::Append { exchange, expected_first, events } => {
                    let n = events.len() as u64;
                    let latest = match s.events.latest_global_offset(&exchange).await {
                        Err(StorageError::ExchangeNotFound(_)) => {
                            self.ensure_open(&exchange).await?;
                            s.events.latest_global_offset(&exchange).await?
                        }
                        r => r?,
                    };
                    if n > 0 && latest >= expected_first + n - 1 {
                        // Replay of an entry already applied before a crash.
                        return Ok(CommandResult::Appended((expected_first..expected_first + n).collect()));
                    }
                    if latest + 1 < expected_first {
                        return Err(StorageError::Io(format!(
                            "raft append gap on {exchange}: local head {latest}, expected first {expected_first}"
                        )));
                    }
                    // Partial overlap (events already pulled by a snapshot
                    // install): append only the missing tail.
                    let skip = (latest + 1 - expected_first) as usize;
                    let tail: Vec<NewEvent> = events.into_iter().skip(skip).collect();
                    s.events.append(&exchange, tail).await?;
                    Ok(CommandResult::Appended((expected_first..expected_first + n).collect()))
                }
                Command::SaveSnapshot { exchange, aggregate_id, snapshot } => {
                    s.events.save_snapshot(&exchange, &aggregate_id, snapshot).await?;
                    Ok(CommandResult::Ok)
                }
                Command::QueueApply { queue, changes } => {
                    s.queues.apply(&queue, changes).await?;
                    Ok(CommandResult::Ok)
                }
                Command::QueueDelete { queue } => {
                    s.queues.delete_queue(&queue).await?;
                    Ok(CommandResult::Ok)
                }
                Command::TruncateBefore { exchange, before } => {
                    Ok(CommandResult::Offset(s.events.truncate_before(&exchange, before).await?))
                }
                Command::ResetLog { exchange, start } => {
                    s.events.reset_log(&exchange, start).await?;
                    Ok(CommandResult::Ok)
                }
                Command::SeedVersions { exchange, versions } => {
                    s.events.seed_versions(&exchange, &versions).await?;
                    Ok(CommandResult::Ok)
                }
                Command::TopologySave { snapshot } => {
                    s.topology.save(&snapshot).await?;
                    Ok(CommandResult::Ok)
                }
            }
        }
        .await;
        r.unwrap_or_else(CommandResult::Err)
    }

    async fn export(&self) -> io::Result<Vec<u8>> {
        let s = &self.stores;
        let topology = s.topology.load().await.map_err(io_err)?;
        let mut exchanges = Vec::new();
        let mut starts = Vec::new();
        let mut retired = Vec::new();
        for e in &topology.exchanges {
            let head = match s.events.latest_global_offset(&e.name).await {
                Ok(h) => h,
                Err(StorageError::ExchangeNotFound(_)) => continue,
                Err(err) => return Err(io_err(err)),
            };
            exchanges.push((e.name.clone(), crate::core::broker::exchange_options(e), head));
            let start = s.events.log_start(&e.name).await.unwrap_or(1);
            starts.push((e.name.clone(), start));
            if start > 1 {
                retired.push((e.name.clone(), s.events.retired_versions(&e.name).await.map_err(io_err)?));
            }
        }
        let mut queues = Vec::new();
        for q in &topology.queues {
            queues.push((
                q.name.clone(),
                s.queues
                    .load_recovered_state(&q.name)
                    .await
                    .map_err(io_err)?,
            ));
        }
        postcard::to_stdvec(&StateManifest {
            source: self.fetcher.as_ref().map(|f| f.me()).unwrap_or(0),
            topology,
            exchanges,
            queues,
            starts,
            retired,
        })
        .map_err(io_err)
    }

    /// Brings `exchange` from its local head up to `head`, pulling the
    /// missing committed events from the snapshot source (or any peer).
    async fn catch_up(
        &self,
        exchange: &str,
        head: u64,
        start: u64,
        retired: &[(String, u64)],
        source: u64,
    ) -> io::Result<u64> {
        let s = &self.stores;
        let mut local = s.events.latest_global_offset(exchange).await.map_err(io_err)?;
        if local + 1 < start {
            // The missing events were deleted by retention on the leader:
            // restart this replica's log at the leader's log start, with the
            // leader's version floors (a fresh replica knows none of them).
            s.events.reset_log(exchange, start).await.map_err(io_err)?;
            s.events.seed_versions(exchange, retired).await.map_err(io_err)?;
            local = start - 1;
            tracing::warn!(exchange, start, "snapshot: local log restarted at the leader's log start");
        }
        if local >= head {
            return Ok(0);
        }
        let fetcher = self.fetcher.as_ref().ok_or_else(|| {
            io_err(format!("snapshot needs events {}..={head} of {exchange} but no fetcher is configured", local + 1))
        })?;
        let mut candidates = vec![source];
        candidates.extend(fetcher.peers().into_iter().filter(|p| *p != source && *p != fetcher.me()));
        let mut pulled = 0;
        while local < head {
            let want = ((head - local) as usize).min(FETCH_CHUNK);
            let mut got = None;
            let mut restart = None;
            let mut last_err = String::new();
            for &peer in &candidates {
                match fetcher.fetch(peer, exchange, local + 1, want).await {
                    Ok(evs) if evs.first().map(|e| e.global_offset) == Some(local + 1) => {
                        got = Some(evs);
                        break;
                    }
                    // Retention kept running after the snapshot was built and
                    // the peer no longer has `local + 1`: restart at its log
                    // start. Its floors cover only events before that start,
                    // so they are exact as long as the start is within the
                    // snapshot (events after `head` arrive through the Raft
                    // log and must find the versions as of `head`).
                    Ok(evs) if evs.first().is_some_and(|e| e.global_offset > local + 1) => {
                        match fetcher.log_floor(peer, exchange).await {
                            Ok((start, floors)) if start > local + 1 && start <= head + 1 => {
                                restart = Some((start, floors));
                                break;
                            }
                            Ok((start, _)) if start > head + 1 => {
                                last_err = format!(
                                    "peer {peer} already deleted every event before {start}, past the snapshot head {head}"
                                )
                            }
                            Ok(_) => last_err = format!("peer {peer} returned an unexpected range"),
                            Err(e) => last_err = e,
                        }
                    }
                    Ok(_) => last_err = format!("peer {peer} returned an unexpected range"),
                    Err(e) => last_err = e,
                }
            }
            if let Some((start, floors)) = restart {
                // A read racing with a truncation can see floors a step
                // ahead of the start; the append below then fails, the
                // install is retried, and the next attempt restarts at the
                // finished truncation's start, where the floors match.
                s.events.reset_log(exchange, start).await.map_err(io_err)?;
                s.events.seed_versions(exchange, &floors).await.map_err(io_err)?;
                local = start - 1;
                tracing::warn!(exchange, start, "snapshot: retention moved past the snapshot's log start; local log restarted");
                continue;
            }
            let evs = got.ok_or_else(|| io_err(format!("snapshot catch-up of {exchange} failed at {}: {last_err}", local + 1)))?;
            let evs: Vec<StoredEvent> = evs.into_iter().filter(|e| e.global_offset <= head).collect();
            let n = evs.len() as u64;
            let batch = evs
                .into_iter()
                .map(|e| NewEvent {
                    timestamp_ms: e.timestamp_ms,
                    aggregate_id: e.aggregate_id,
                    version: e.version,
                    message_id: e.message_id,
                    routing_key: e.routing_key,
                    properties: e.properties,
                    payload: e.payload,
                    dead_letter_copy: e.dead_letter_copy,
                })
                .collect();
            s.events.append(exchange, batch).await.map_err(io_err)?;
            local += n;
            pulled += n;
        }
        Ok(pulled)
    }

    async fn import(&self, data: &[u8]) -> io::Result<()> {
        let st: StateManifest = postcard::from_bytes(data).map_err(io_err)?;
        let s = &self.stores;
        let current = s.topology.load().await.map_err(io_err)?;
        let keep: std::collections::HashSet<&str> =
            st.exchanges.iter().map(|(n, _, _)| n.as_str()).collect();
        for e in &current.exchanges {
            if !keep.contains(e.name.as_str()) {
                let _ = s.events.delete_exchange(&e.name).await;
            }
        }
        for q in &current.queues {
            s.queues.delete_queue(&q.name).await.map_err(io_err)?;
        }
        let mut opts = self.options.write().await;
        opts.clear();
        let mut pulled = 0;
        for (name, options, head) in &st.exchanges {
            s.events
                .open_exchange(name, options.clone())
                .await
                .map_err(io_err)?;
            opts.insert(name.clone(), options.clone());
            let start = st.starts.iter().find(|(n, _)| n == name).map(|(_, s)| *s).unwrap_or(1);
            let retired = st.retired.iter().find(|(n, _)| n == name).map(|(_, r)| r.as_slice()).unwrap_or(&[]);
            pulled += self.catch_up(name, *head, start, retired, st.source).await?;
        }
        drop(opts);
        tracing::info!(exchanges = st.exchanges.len(), pulled, source = st.source, "snapshot manifest applied (events pulled by reference)");
        for (name, q) in st.queues {
            let changes = q.into_changes();
            s.queues.apply(&name, changes).await.map_err(io_err)?;
        }
        s.topology.save(&st.topology).await.map_err(io_err)
    }
}

impl RaftSnapshotBuilder<TypeConfig> for StoreStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<TypeConfig, Cursor<Vec<u8>>>, io::Error> {
        // Checkpoint first: the Raft log is purged up to the snapshot, so it
        // must not cover entries a crash could still take back. The manifest
        // may then reference more events than it covers, which replays skip
        // (idempotent appends).
        let m = self.checkpoint().await?;
        let data = self.export().await?;
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: m.last_applied,
            last_membership: m.membership,
        };
        *self.snapshot.write().await = Some((meta.clone(), data.clone()));
        tracing::info!(bytes = data.len(), "raft snapshot built");
        Ok(SnapshotOf::<TypeConfig, Cursor<Vec<u8>>> {
            meta,
            snapshot: Cursor::new(data),
        })
    }
}

impl RaftStateMachine<TypeConfig> for StoreStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>), io::Error> {
        let m = self.meta.read().await;
        Ok((m.last_applied, m.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>> + Unpin + OptionalSend,
    {
        let mut applied = 0;
        while let Some((entry, responder)) = entries.try_next().await? {
            applied += 1;
            let log_id = entry.log_id;
            let response = match entry.payload {
                EntryPayload::Blank => CommandResult::Ok,
                EntryPayload::Normal(cmd) => self.exec(cmd).await,
                EntryPayload::Membership(m) => {
                    self.meta.write().await.membership =
                        StoredMembershipOf::<TypeConfig>::new(Some(log_id), m);
                    CommandResult::Ok
                }
            };
            self.meta.write().await.last_applied = Some(log_id);
            if let Some(r) = responder {
                r.send(response);
            }
        }
        self.note_applied(applied).await
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let data = snapshot.into_inner();
        self.import(&data).await?;
        {
            let mut m = self.meta.write().await;
            m.last_applied = meta.last_log_id;
            m.membership = meta.last_membership.clone();
        }
        self.checkpoint().await?;
        *self.snapshot.write().await = Some((meta.clone(), data));
        tracing::info!("raft snapshot installed");
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<TypeConfig, Self::SnapshotData>>, io::Error> {
        Ok(self
            .snapshot
            .read()
            .await
            .as_ref()
            .map(|(meta, data)| SnapshotOf::<TypeConfig, Cursor<Vec<u8>>> {
                meta: meta.clone(),
                snapshot: Cursor::new(data.clone()),
            }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::connectors::fs_log::conformance::ev;
    use crate::storage::connectors::fs_log::{FsLogConfig, FsLogStore, FsQueueStateStore, FsTopologyStore};
    use openraft::alias::LeaderIdOf;
    use openraft::vote::RaftLeaderIdExt;

    /// The Raft node's local stores: appends are durable only in checkpoints.
    fn lazy_stores(dir: &Path) -> LocalStores {
        LocalStores {
            events: Arc::new(
                FsLogStore::new(dir.join("exchanges"), FsLogConfig { sync_appends: false, ..Default::default() })
                    .unwrap(),
            ),
            queues: Arc::new(FsQueueStateStore::new(dir.join("queues"), 1000).unwrap().with_lazy_appends()),
            topology: Arc::new(FsTopologyStore::new(dir.join("cluster")).unwrap()),
        }
    }

    fn entry(index: u64, cmd: Command) -> EntryResponder<TypeConfig> {
        let leader = LeaderIdOf::<TypeConfig>::new_committed(1, 1);
        (EntryOf::<TypeConfig>::new_normal(LogIdOf::<TypeConfig>::new(leader, index), cmd), None)
    }

    /// Entry 1 opens `ex`; entries 2..=n append 5 events each of aggregate `a`.
    fn entries(range: std::ops::RangeInclusive<u64>) -> Vec<EntryResponder<TypeConfig>> {
        range
            .map(|i| {
                let cmd = if i == 1 {
                    Command::OpenExchange { exchange: "ex".into(), options: ExchangeStorageOptions::default() }
                } else {
                    let first = (i - 2) * 5 + 1;
                    Command::Append {
                        exchange: "ex".into(),
                        expected_first: first,
                        events: (first..first + 5).map(|v| ev("a", v, "k")).collect(),
                    }
                };
                entry(i, cmd)
            })
            .collect()
    }

    async fn apply(sm: &mut StoreStateMachine, batch: Vec<EntryResponder<TypeConfig>>) {
        sm.apply(futures::stream::iter(batch.into_iter().map(Ok))).await.unwrap();
    }

    fn applied_index(sm_dir: &Path) -> Option<u64> {
        let m: AppliedMeta = serde_json::from_slice(&std::fs::read(sm_dir.join("applied.json")).ok()?).unwrap();
        m.last_applied.map(|l| l.index())
    }

    fn active_segment(dir: &Path) -> PathBuf {
        let segs = dir.join("exchanges").join("ex").join("segments");
        let mut logs: Vec<PathBuf> = std::fs::read_dir(segs)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "log"))
            .collect();
        logs.sort();
        logs.pop().unwrap()
    }

    #[tokio::test]
    async fn a_crash_after_a_checkpoint_is_repaired_by_replaying_the_raft_log() {
        let d = tempfile::tempdir().unwrap();
        let sm_dir = d.path().join("raft");
        let synced_len;
        {
            let mut sm = StoreStateMachine::open(&sm_dir, lazy_stores(d.path())).unwrap();
            apply(&mut sm, entries(1..=11)).await;
            sm.checkpoint().await.unwrap();
            synced_len = std::fs::metadata(active_segment(d.path())).unwrap().len();
            apply(&mut sm, entries(12..=21)).await;
            assert_eq!(sm.stores().events.latest_global_offset("ex").await.unwrap(), 100);
            // The applied index on disk stays at the checkpoint.
            assert_eq!(applied_index(&sm_dir), Some(11));
        }
        // Crash: the page cache loses everything written since the checkpoint.
        let seg = active_segment(d.path());
        assert!(std::fs::metadata(&seg).unwrap().len() > synced_len);
        std::fs::OpenOptions::new().write(true).open(&seg).unwrap().set_len(synced_len).unwrap();

        let mut sm = StoreStateMachine::open(&sm_dir, lazy_stores(d.path())).unwrap();
        let (applied, _) = sm.applied_state().await.unwrap();
        assert_eq!(applied.map(|l| l.index()), Some(11), "resumes from the checkpoint");
        // Boot reopens the exchanges of the saved topology.
        let events = &sm.stores().events.clone();
        events.open_exchange("ex", ExchangeStorageOptions::default()).await.unwrap();
        assert_eq!(events.latest_global_offset("ex").await.unwrap(), 50);

        // openraft replays the entries after the checkpoint; replaying more
        // than that (all of them) changes nothing.
        apply(&mut sm, entries(12..=21)).await;
        apply(&mut sm, entries(1..=21)).await;
        let all = events.read_from("ex", 1, 1000).await.unwrap();
        assert_eq!(all.iter().map(|e| e.global_offset).collect::<Vec<_>>(), (1..=100).collect::<Vec<_>>());
        assert_eq!(all.iter().map(|e| e.version.unwrap()).collect::<Vec<_>>(), (1..=100).collect::<Vec<_>>());
        let agg = events.read_aggregate("ex", "a", 1, 1000).await.unwrap();
        assert_eq!(agg.len(), 100);
    }

    #[tokio::test]
    async fn snapshots_checkpoint_before_they_let_the_raft_log_be_purged() {
        let d = tempfile::tempdir().unwrap();
        let sm_dir = d.path().join("raft");
        let mut sm = StoreStateMachine::open(&sm_dir, lazy_stores(d.path())).unwrap();
        apply(&mut sm, entries(1..=6)).await;
        assert_eq!(applied_index(&sm_dir), None);
        let snap = sm.build_snapshot().await.unwrap();
        assert_eq!(snap.meta.last_log_id.map(|l| l.index()), Some(6));
        assert_eq!(applied_index(&sm_dir), Some(6), "the snapshot never covers more than the checkpoint");
    }

    #[tokio::test]
    async fn checkpoints_follow_the_applied_entries() {
        let d = tempfile::tempdir().unwrap();
        let sm_dir = d.path().join("raft");
        let mut sm = StoreStateMachine::open(&sm_dir, lazy_stores(d.path())).unwrap();
        apply(&mut sm, entries(1..=3)).await;
        sm.checkpoints.lock().await.last = Instant::now() - CHECKPOINT_INTERVAL;
        apply(&mut sm, entries(4..=5)).await;
        assert_eq!(applied_index(&sm_dir), Some(5), "a checkpoint is due after the interval");
    }

    /// A log written by an older node (JSON entries) keeps reading after the
    /// upgrade, with new binary entries appended after it.
    #[tokio::test]
    async fn the_raft_log_reads_legacy_json_entries_next_to_binary_ones() {
        let d = tempfile::tempdir().unwrap();
        let mut log = RaftLog::open(d.path()).unwrap();
        let all: Vec<EntryOf<TypeConfig>> = entries(1..=6).into_iter().map(|(e, _)| e).collect();
        let tx = log.db.begin_write().unwrap();
        {
            let mut t = tx.open_table(LOG).unwrap();
            for (n, e) in all.iter().enumerate() {
                let bytes = if n < 3 {
                    super::super::wire::encode_json(e).unwrap()
                } else {
                    super::super::wire::encode(e).unwrap()
                };
                assert_eq!(super::super::wire::is_binary(&bytes), n >= 3);
                t.insert(e.index(), bytes.as_slice()).unwrap();
            }
        }
        tx.commit().unwrap();
        let back = log.try_get_log_entries(1..=6).await.unwrap();
        assert_eq!(serde_json::to_value(&back).unwrap(), serde_json::to_value(&all).unwrap());
        assert_eq!(log.get_log_state().await.unwrap().last_log_id.map(|l| l.index()), Some(6));
    }
}
