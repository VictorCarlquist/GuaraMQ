//! Raft storage adapters over the local connectors (Phase 3):
//!
//! - [`RaftLog`]: `RaftLogStorage` on redb (`raft/log.redb`), every append
//!   committed with fsync before `IOFlushed` is signalled.
//! - [`StoreStateMachine`]: `RaftStateMachine` that applies replicated
//!   [`Command`]s to this node's own `EventLogStore` / `QueueStateStore` /
//!   `TopologyStore` (fs_log, embedded_kv...). Application is deterministic and
//!   idempotent, so replaying entries after a crash never duplicates events:
//!   appends carry the `expected_first` offset computed by the leader, and all
//!   queue transitions are idempotent by construction.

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
use tokio::sync::RwLock;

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
                out.push(serde_json::from_slice(v.value()).map_err(io_err)?);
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
                    let e: EntryOf<TypeConfig> =
                        serde_json::from_slice(v.value()).map_err(io_err)?;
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
        self.blocking(move |me| me.put_meta("vote", &vote)).await
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        self.blocking(move |me| me.put_meta("committed", &committed))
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
            .map(|e| Ok((e.index(), serde_json::to_vec(&e).map_err(io_err)?)))
            .collect::<io::Result<_>>()?;
        let res = self
            .blocking(move |me| {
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
        self.blocking(move |me| {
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
        self.blocking(move |me| {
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

#[derive(Serialize, Deserialize, Default, Clone)]
struct AppliedMeta {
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
}

impl StoreStateMachine {
    pub fn open(dir: &Path, stores: LocalStores) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let meta_path = dir.join("applied.json");
        let meta = match std::fs::read(&meta_path) {
            Ok(b) => serde_json::from_slice(&b).map_err(io_err)?,
            Err(_) => AppliedMeta::default(),
        };
        Ok(Self {
            stores,
            meta_path,
            meta: Arc::new(RwLock::new(meta)),
            snapshot: Arc::new(RwLock::new(None)),
            options: Arc::new(RwLock::new(Default::default())),
            fetcher: None,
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

    async fn persist_meta(&self) -> io::Result<()> {
        // Lazy (no fsync): replays after a crash are idempotent.
        let bytes = serde_json::to_vec(&*self.meta.read().await).map_err(io_err)?;
        let tmp = self.meta_path.with_extension("tmp");
        tokio::fs::write(&tmp, bytes).await?;
        tokio::fs::rename(&tmp, &self.meta_path).await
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
            let mut last_err = String::new();
            for &peer in &candidates {
                match fetcher.fetch(peer, exchange, local + 1, want).await {
                    Ok(evs) if evs.first().map(|e| e.global_offset) == Some(local + 1) => {
                        got = Some(evs);
                        break;
                    }
                    Ok(_) => last_err = format!("peer {peer} returned an unexpected range"),
                    Err(e) => last_err = e,
                }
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
        // Applied position first: the manifest may then reference more
        // events than it covers, which replays skip (idempotent appends).
        let m = self.meta.read().await.clone();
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
        while let Some((entry, responder)) = entries.try_next().await? {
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
        self.persist_meta().await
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
        self.persist_meta().await?;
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
