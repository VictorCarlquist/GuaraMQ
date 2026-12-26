//! `Broker`: core facade. Receives protocol-neutral `CoreCommand`s from the
//! protocol adapters, serializes topology changes, performs boot *recovery*
//! and forwards publishing/consuming to the actors.

use super::command::{
    ConnectionId, ConsumerId, ConsumerSpec, CoreCommand, CoreReply, ExchangeKind, ExchangeSpec,
    LockToken, PublishRequest, QueueSpec,
};
use super::error::CoreError;
use super::value::{FieldValue, HeaderMap, arg_bool, arg_string, arg_u64};
use crate::cluster::{ClusterMode, LeadershipCoordinator};
use crate::exchange::router::BindingFilter;
use crate::exchange::{self, AttachedBinding, ExchangeHandle, ExchangeMsg, ExchangeOptions};
use crate::queue::dlq::ExchangeResolver;
use crate::queue::replay::{ReplayKey, ReplaySource};
use crate::queue::in_flight::FencingTokens;
use crate::queue::metrics::{QueueMetrics, QueueMetricsSnapshot};
use crate::queue::{
    self, ConsumerIds, QueueDefaults, QueueEntry, QueueMsg, QueueRuntime, QueueSender,
};
use crate::storage::DiskGuard;
use crate::storage::compression::{
    Codec, CompressionPolicy, DEFAULT_MIN_BATCH_BYTES, DEFAULT_ZSTD_LEVEL,
};
use crate::storage::connectors::validate_backend;
use crate::storage::traits::{
    AggregateSnapshot, BindingDef, EventLogStore, ExchangeDef, ExchangeStorageOptions, QueueDef,
    QueueRecoveredState, QueueStateStore, StorageError, StorageHealth, StoredEvent,
    TopologySnapshot, TopologyStore,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, oneshot};

pub const DEFAULT_EXCHANGE: &str = "";
/// Separator of physical partition names (`{exchange}~p{index}`).
pub const PARTITION_SEP: &str = "~p";
pub const MAX_PARTITIONS: u64 = 256;
const SCAN_PAGE: usize = 1024;

/// `x-partitions` of a logical exchange (1 = not partitioned).
pub fn partition_count(def: &ExchangeDef) -> usize {
    arg_u64(&def.arguments, "x-partitions")
        .ok()
        .flatten()
        .filter(|n| *n > 1)
        .map(|n| n.min(MAX_PARTITIONS) as usize)
        .unwrap_or(1)
}

pub fn partition_name(logical: &str, index: usize) -> String {
    format!("{logical}{PARTITION_SEP}{index}")
}

/// Logical exchange name of a physical partition (identity otherwise).
pub fn logical_name(physical: &str) -> &str {
    match physical.rfind(PARTITION_SEP) {
        Some(i)
            if !physical[i + PARTITION_SEP.len()..].is_empty()
                && physical[i + PARTITION_SEP.len()..]
                    .bytes()
                    .all(|b| b.is_ascii_digit()) =>
        {
            &physical[..i]
        }
        _ => physical,
    }
}

/// The physical partition definitions of a partitioned logical exchange.
fn partition_defs(def: &ExchangeDef) -> Vec<ExchangeDef> {
    (0..partition_count(def))
        .map(|i| {
            let mut p = def.clone();
            p.name = partition_name(&def.name, i);
            p.internal = true;
            p.arguments.remove("x-partitions");
            p
        })
        .collect()
}

/// Partitions are reachable only through their logical exchange: an
/// operation addressing one by name could leave the logical exchange with a
/// missing partition (every aggregate hashing to it would fail).
fn refuse_partition_name(name: &str) -> Result<(), CoreError> {
    if logical_name(name) != name {
        return Err(CoreError::AccessRefused(format!(
            "'{name}' é uma partição; use a exchange lógica '{}'",
            logical_name(name)
        )));
    }
    Ok(())
}

/// Partition of a key: an aggregate always lands on the same partition, so
/// its ordering and optimistic version control are preserved.
pub fn partition_of(key: &str, partitions: usize) -> usize {
    (crate::queue::engine::fnv1a(key.as_bytes()) % partitions as u64) as usize
}

#[derive(Clone, Debug)]
pub struct BrokerSettings {
    /// Identity of this node (reported by `/admin/cluster`).
    pub node_id: String,
    pub queue_defaults: QueueDefaults,
    pub sweeper_interval: Duration,
    pub version_cache_capacity: usize,
    pub idempotency_capacity: usize,
    /// `x-replay-io-limit-mbps` (0 = unlimited).
    pub replay_io_limit_mbps: u64,
    /// How often retention policies (`x-retention-ms` / `-bytes`) run.
    pub retention_interval: Duration,
    /// Root of `POST /admin/backup` (`None` = endpoint disabled).
    pub backup_dir: Option<std::path::PathBuf>,
}

impl Default for BrokerSettings {
    fn default() -> Self {
        Self {
            node_id: "local".into(),
            queue_defaults: QueueDefaults::default(),
            sweeper_interval: Duration::from_millis(500),
            version_cache_capacity: 100_000,
            idempotency_capacity: 100_000,
            replay_io_limit_mbps: 0,
            retention_interval: Duration::from_secs(30),
            backup_dir: None,
        }
    }
}

#[derive(Clone)]
struct QueueHandle {
    def: QueueDef,
    tx: QueueSender,
    metrics: Arc<QueueMetrics>,
    owner: Option<ConnectionId>,
}

#[derive(Default)]
struct Registry {
    exchanges: RwLock<HashMap<String, ExchangeHandle>>,
    queues: RwLock<HashMap<String, QueueHandle>>,
    /// Logical partitioned exchanges: name -> (partitions, internal).
    partitions: RwLock<HashMap<String, (usize, bool)>>,
    /// Round-robin cursor for events without AggregateId.
    lane_rr: AtomicU64,
}

impl Registry {
    /// Physical exchange that receives an event of `aggregate_id`.
    /// Aggregate-less events are placed by their `x-message-id` when they
    /// have one (a producer retry must reach the partition whose
    /// idempotency index knows it), round-robin otherwise.
    fn physical(
        &self,
        exchange: &str,
        aggregate_id: Option<&str>,
        message_id: Option<&str>,
    ) -> String {
        match self.partitions.read().unwrap().get(exchange) {
            Some(&(n, _)) => {
                let idx = match (aggregate_id, message_id) {
                    (Some(a), _) => partition_of(a, n),
                    (None, Some(m)) => partition_of(m, n),
                    (None, None) => {
                        (self.lane_rr.fetch_add(1, Ordering::Relaxed) % n as u64) as usize
                    }
                };
                partition_name(exchange, idx)
            }
            None => exchange.to_string(),
        }
    }

    fn partitions_of(&self, exchange: &str) -> Option<usize> {
        self.partitions.read().unwrap().get(exchange).map(|p| p.0)
    }
}

struct Inner {
    settings: BrokerSettings,
    events: Arc<dyn EventLogStore>,
    queue_state: Arc<dyn QueueStateStore>,
    topology_store: Arc<dyn TopologyStore>,
    disk: Arc<DiskGuard>,
    registry: Arc<Registry>,
    /// Persisted copy of the topology; the mutex serializes mutations.
    topology: Mutex<TopologySnapshot>,
    runtime: QueueRuntime,
    consumer_ids: ConsumerIds,
    cluster_mode: ClusterMode,
    leader_epoch: u64,
    name_seq: AtomicU64,
    /// Set when the Raft group leadership is lost (Multi-Raft): every
    /// command fails with `NotLeader` and no actor keeps running.
    fenced: std::sync::atomic::AtomicBool,
    /// Transactions: intents being applied (log offsets), single writer of
    /// the intent log, id sequence.
    tx_open: std::sync::Mutex<std::collections::BTreeSet<u64>>,
    tx_log_lock: tokio::sync::Mutex<()>,
    tx_seq: AtomicU64,
    /// Stream consumers and consumer groups (exchange logs read directly).
    streams: streams::StreamHub,
    /// Head of each log as of the last retention pass (see `retain_log`).
    retention_heads: std::sync::Mutex<HashMap<String, u64>>,
}

#[derive(Clone)]
pub struct Broker {
    inner: Arc<Inner>,
}

/// Exchange arguments that `PATCH /admin/exchanges/{x}/config` may change at
/// runtime. A redeclaration keeps their current value instead of refusing,
/// so an application that redeclares with its original arguments still starts
/// after an operator tuned them.
const RUNTIME_EXCHANGE_ARGS: [&str; 8] = [
    "x-compression-codec",
    "x-compression-min-batch-bytes",
    "x-cold-compression-codec",
    "x-cold-compression-level",
    "x-segment-max-bytes",
    "x-retention-ms",
    "x-retention-bytes",
    "x-retention-force",
];

/// Argument equality across client encodings: `4` sent as a short or as a
/// long, or `"true"` vs `true`, mean the same thing.
fn same_arg(a: &FieldValue, b: &FieldValue) -> bool {
    if a == b {
        return true;
    }
    // Numbers first: `as_bool` reads any non-zero integer as true, so 2 and
    // 4 must never reach it.
    if let (Some(x), Some(y)) = (a.as_u64(), b.as_u64()) {
        return x == y;
    }
    if let (Some(x), Some(y)) = (a.as_bool(), b.as_bool()) {
        return x == y;
    }
    a.as_string().is_some_and(|x| b.as_string() == Some(x))
}

/// Names of the arguments that differ between `current` and `requested`,
/// limited to those accepted by `filter`.
fn differing_args(current: &HeaderMap, requested: &HeaderMap, filter: impl Fn(&str) -> bool) -> Vec<String> {
    let mut keys: Vec<&String> = current.keys().chain(requested.keys()).filter(|k| filter(k)).collect();
    keys.sort();
    keys.dedup();
    keys.into_iter()
        .filter(|k| match (current.get(*k), requested.get(*k)) {
            (Some(a), Some(b)) => !same_arg(a, b),
            _ => true,
        })
        .cloned()
        .collect()
}

fn strip_control_args(args: &HeaderMap) -> HeaderMap {
    args.iter()
        .filter(|(k, _)| k.as_str() != "x-replay-from")
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

pub fn exchange_options(def: &ExchangeDef) -> ExchangeStorageOptions {
    let a = &def.arguments;
    let codec = |k: &str| {
        arg_string(a, k)
            .ok()
            .flatten()
            .and_then(|s| Codec::parse(&s))
            .unwrap_or_default()
    };
    ExchangeStorageOptions {
        segment_max_bytes: arg_u64(a, "x-segment-max-bytes")
            .ok()
            .flatten()
            .unwrap_or(0),
        backend: arg_string(a, "x-storage-backend")
            .ok()
            .flatten()
            .unwrap_or_default(),
        idempotency_window_ms: arg_u64(a, "x-idempotency-window-ms").ok().flatten(),
        compression: CompressionPolicy {
            hot: codec("x-compression-codec"),
            min_batch_bytes: arg_u64(a, "x-compression-min-batch-bytes")
                .ok()
                .flatten()
                .map(|v| v.min(u32::MAX as u64) as u32)
                .unwrap_or(DEFAULT_MIN_BATCH_BYTES),
            cold: codec("x-cold-compression-codec"),
            zstd_level: arg_u64(a, "x-cold-compression-level")
                .ok()
                .flatten()
                .map(|v| v.clamp(1, 19) as i32)
                .unwrap_or(DEFAULT_ZSTD_LEVEL),
        },
    }
}

/// Validates the storage-related exchange arguments (declare and runtime config).
fn validate_storage_args(a: &HeaderMap) -> Result<(), CoreError> {
    let pf = CoreError::PreconditionFailed;
    for key in ["x-compression-codec", "x-cold-compression-codec"] {
        if let Some(c) = arg_string(a, key).map_err(pf)?
            && Codec::parse(&c).is_none()
        {
            return Err(pf(format!("{key} inválido: '{c}' (use none, lz4 ou zstd)")));
        }
    }
    arg_u64(a, "x-compression-min-batch-bytes").map_err(pf)?;
    arg_u64(a, "x-cold-compression-level").map_err(pf)?;
    arg_u64(a, "x-idempotency-window-ms").map_err(pf)?;
    arg_u64(a, "x-retention-ms").map_err(pf)?;
    arg_u64(a, "x-retention-bytes").map_err(pf)?;
    crate::core::value::arg_bool(a, "x-retention-force").map_err(pf)?;
    if let Some(seg) = arg_u64(a, "x-segment-max-bytes").map_err(pf)?
        && !(4096..=u32::MAX as u64).contains(&seg)
    {
        return Err(pf(format!(
            "x-segment-max-bytes fora do intervalo [4096, 4294967295]: {seg}"
        )));
    }
    Ok(())
}

/// First offset in `[start, head]` whose event was written at or after
/// `ts` (binary search: logs are append-only, timestamps non-decreasing up
/// to clock adjustments); `head + 1` if every event is older.
pub async fn offset_at_time(
    store: &dyn EventLogStore,
    exchange: &str,
    ts: u64,
    start: u64,
    head: u64,
) -> Result<u64, StorageError> {
    let (mut lo, mut hi) = (start.max(1), head + 1);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        match store.read_from(exchange, mid, 1).await {
            Ok(page) => match page.first() {
                Some(e) if e.timestamp_ms < ts => lo = e.global_offset + 1,
                _ => hi = mid,
            },
            Err(StorageError::DataLoss { to, .. }) => lo = to + 1,
            Err(e) => return Err(e),
        }
    }
    Ok(lo)
}

fn default_exchange_def() -> ExchangeDef {
    ExchangeDef {
        name: DEFAULT_EXCHANGE.into(),
        kind: ExchangeKind::Direct,
        durable: true,
        auto_delete: false,
        internal: false,
        arguments: HeaderMap::new(),
    }
}

#[path = "tx.rs"]
mod tx;
#[path = "streams.rs"]
mod streams;
pub use streams::{STREAM_PREFIX, StartAt};
pub use tx::{TX_LOG, TxBatch, TxPublish, tx_log_def};

impl Broker {
    /// Full recovery and actor startup. Must finish before the TCP ports
    /// are opened.
    pub async fn start(
        settings: BrokerSettings,
        events: Arc<dyn EventLogStore>,
        queue_state: Arc<dyn QueueStateStore>,
        topology_store: Arc<dyn TopologyStore>,
        coordinator: &dyn LeadershipCoordinator,
        disk: Arc<DiskGuard>,
    ) -> Result<Self, CoreError> {
        let mut snap = topology_store.load().await?;

        // Non-durable/exclusive queues do not survive a restart.
        let dropped: Vec<String> = snap
            .queues
            .iter()
            .filter(|q| !q.durable || q.exclusive)
            .map(|q| q.name.clone())
            .collect();
        for q in &dropped {
            queue_state.delete_queue(q).await?;
        }
        snap.queues.retain(|q| !dropped.contains(&q.name));
        if !snap.exchanges.iter().any(|e| e.name == DEFAULT_EXCHANGE) {
            snap.exchanges.insert(0, default_exchange_def());
        }
        if !snap.exchanges.iter().any(|e| e.name == TX_LOG) {
            snap.exchanges.push(tx_log_def());
        }
        // A partitioned exchange is served only with every partition: one
        // missing from the topology (older versions, partial restores) is
        // recreated (empty log) rather than failing its aggregates forever.
        let missing: Vec<ExchangeDef> = snap
            .exchanges
            .iter()
            .filter(|e| partition_count(e) > 1)
            .flat_map(partition_defs)
            .filter(|p| !snap.exchanges.iter().any(|e| e.name == p.name))
            .collect();
        for p in missing {
            tracing::warn!(partition = %p.name, "partição ausente na topologia: recriada");
            snap.exchanges.push(p);
        }
        let exchange_names: Vec<String> = snap.exchanges.iter().map(|e| e.name.clone()).collect();
        let queue_names: Vec<String> = snap.queues.iter().map(|q| q.name.clone()).collect();
        snap.bindings
            .retain(|b| queue_names.contains(&b.queue) && exchange_names.contains(&b.exchange));
        topology_store.save(&snap).await?;

        let registry = Arc::new(Registry::default());
        let resolver: ExchangeResolver = {
            let reg = registry.clone();
            Arc::new(move |name: &str, agg: Option<&str>| {
                let physical = reg.physical(name, agg, None);
                reg.exchanges
                    .read()
                    .unwrap()
                    .get(&physical)
                    .map(|h| h.tx.clone())
            })
        };
        let leader_epoch = coordinator.leader_epoch();
        let runtime = QueueRuntime {
            events: events.clone(),
            state: queue_state.clone(),
            tokens: FencingTokens::new(leader_epoch),
            resolver,
            sweeper_interval: settings.sweeper_interval,
            replay_throttle: crate::storage::IoThrottle::new(settings.replay_io_limit_mbps),
        };

        for e in &snap.exchanges {
            if partition_count(e) > 1 {
                // Logical exchange: its partitions are regular (internal) exchanges.
                registry
                    .partitions
                    .write()
                    .unwrap()
                    .insert(e.name.clone(), (partition_count(e), e.internal));
                continue;
            }
            events.open_exchange(&e.name, exchange_options(e)).await?;
        }

        // 1) Queue channels (no actors yet).
        let mut channels = HashMap::new();
        for q in &snap.queues {
            channels.insert(q.name.clone(), queue::channel());
        }
        // 2) Exchanges with their existing bindings.
        for e in snap.exchanges.iter().filter(|e| partition_count(e) == 1) {
            let attached = snap
                .bindings
                .iter()
                .filter(|b| b.exchange == e.name)
                .map(|b| AttachedBinding {
                    queue: b.queue.clone(),
                    binding_key: b.binding_key.clone(),
                    arguments: b.arguments.clone(),
                    queue_tx: channels[&b.queue].0.clone(),
                })
                .collect();
            let h = exchange::spawn(
                e.clone(),
                events.clone(),
                disk.clone(),
                attached,
                ExchangeOptions {
                    version_cache_capacity: settings.version_cache_capacity,
                    idempotency_capacity: settings.idempotency_capacity,
                    ..Default::default()
                },
            )?;
            registry
                .exchanges
                .write()
                .unwrap()
                .insert(e.name.clone(), h);
        }
        // 3) Queues: WAL state + log scan starting at the checkpoint.
        for q in &snap.queues {
            let cfg = queue::queue_config(q, &settings.queue_defaults)?;
            let recovered = queue_state.load_recovered_state(&q.name).await?;
            let initial = scan_pending(
                &*events,
                &snap,
                q,
                &recovered,
                settings.queue_defaults.resident_limit,
            )
            .await?;
            tracing::info!(
                queue = %q.name,
                loaded = initial.entries.len(),
                in_log = initial.paged_out.iter().map(|p| p.count).sum::<u64>(),
                quarantined = recovered.aggregate_states.len(),
                "queue recovered"
            );
            let ch = channels.remove(&q.name).unwrap();
            let spawned = queue::spawn(cfg, recovered, initial, &runtime, ch);
            registry.queues.write().unwrap().insert(
                q.name.clone(),
                QueueHandle {
                    def: q.clone(),
                    tx: spawned.tx,
                    metrics: spawned.metrics,
                    owner: None,
                },
            );
        }

        let broker = Self {
            inner: Arc::new(Inner {
                settings,
                events,
                queue_state,
                topology_store,
                disk,
                registry,
                topology: Mutex::new(snap),
                runtime,
                consumer_ids: ConsumerIds::default(),
                cluster_mode: coordinator.cluster_mode(),
                leader_epoch,
                name_seq: AtomicU64::new(0),
                fenced: std::sync::atomic::AtomicBool::new(false),
                tx_open: Default::default(),
                tx_log_lock: tokio::sync::Mutex::new(()),
                tx_seq: AtomicU64::new(0),
                streams: Default::default(),
                retention_heads: Default::default(),
            }),
        };
        let recovered = broker.recover_transactions().await?;
        if recovered > 0 {
            tracing::warn!(transactions = recovered, "transações pendentes concluídas na recuperação");
        }
        // Retention runs only where the broker runs (the leader); a
        // replicated store applies the same truncation on every replica.
        let weak = Arc::downgrade(&broker.inner);
        let every = broker.inner.settings.retention_interval;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(inner) = weak.upgrade() else { break };
                let b = Broker { inner };
                if b.is_fenced() {
                    break;
                }
                b.apply_retention().await;
                b.compact_tx_log().await;
            }
        });
        Ok(broker)
    }

    /// Retention pass over every exchange with `x-retention-ms` or
    /// `x-retention-bytes`. Returns `(physical exchange, new log start)` for
    /// each log that was truncated.
    pub async fn apply_retention(&self) -> Vec<(String, u64)> {
        if self.is_fenced() {
            return Vec::new();
        }
        let defs: Vec<ExchangeDef> = self
            .inner
            .topology
            .lock()
            .await
            .exchanges
            .iter()
            .filter(|e| !e.name.contains('~'))
            .cloned()
            .collect();
        let mut done = Vec::new();
        for def in defs {
            let a = &def.arguments;
            let ms = arg_u64(a, "x-retention-ms").ok().flatten().filter(|v| *v > 0);
            let bytes = arg_u64(a, "x-retention-bytes").ok().flatten().filter(|v| *v > 0);
            if ms.is_none() && bytes.is_none() {
                continue;
            }
            let force = crate::core::value::arg_bool(a, "x-retention-force").ok().flatten().unwrap_or(false);
            for physical in self.physical_names(&def.name) {
                match self.retain_log(&physical, ms, bytes, force).await {
                    Ok(Some(start)) => done.push((physical, start)),
                    Ok(None) => {}
                    Err(e) => tracing::warn!(exchange = %physical, error = %e, "retention pass failed"),
                }
            }
        }
        done
    }

    async fn retain_log(
        &self,
        physical: &str,
        ms: Option<u64>,
        bytes: Option<u64>,
        force: bool,
    ) -> Result<Option<u64>, CoreError> {
        let store = &self.inner.events;
        let head = store.latest_global_offset(physical).await?;
        let start = store.log_start(physical).await?;
        if force && start > 1 {
            // Each pass: covers a cut whose notice a crash or a leader change
            // lost.
            self.drop_pointers_below(physical, start);
        }
        if head < start {
            return Ok(None);
        }
        // Nothing was published since the last pass, so every event reached
        // its queues, which can tell whether they still need it. Otherwise
        // the newest one stays: it may still be on its way.
        let quiet = self.inner.retention_heads.lock().unwrap().insert(physical.to_string(), head) == Some(head);
        let mut cutoff = start;
        if let Some(ms) = ms {
            let threshold = crate::storage::traits::now_ms().saturating_sub(ms);
            cutoff = cutoff.max(offset_at_time(&**store, physical, threshold, start, head).await?);
        }
        if let Some(max) = bytes {
            // Only a hint, to not search what a queue holds back on every
            // pass: what counts is the answer below, after the search.
            let until = if force { None } else { self.oldest_needed(physical).await };
            cutoff = cutoff.max(store.first_within_size(physical, max, until.unwrap_or(u64::MAX)).await?);
        }
        cutoff = cutoff.min(if quiet { head + 1 } else { head });
        if !force {
            // Safe mode: never delete what a queue still needs.
            if let Some(oldest) = self.oldest_needed(physical).await {
                cutoff = cutoff.min(oldest);
            }
        }
        if cutoff <= start {
            return Ok(None);
        }
        let new_start = store.truncate_before(physical, cutoff).await?;
        if force && new_start > start {
            self.drop_pointers_below(physical, new_start);
        }
        if new_start > start {
            tracing::info!(exchange = %physical, from = start, to = new_start, force, "retention: events deleted");
            Ok(Some(new_start))
        } else {
            Ok(None)
        }
    }

    /// Oldest event of the log that some queue still needs.
    async fn oldest_needed(&self, physical: &str) -> Option<u64> {
        let queues: Vec<QueueSender> =
            self.inner.registry.queues.read().unwrap().values().map(|q| q.tx.clone()).collect();
        let mut oldest = None;
        for tx in queues {
            let (reply, rx) = tokio::sync::oneshot::channel();
            let msg = QueueMsg::OldestReferenced { exchange: physical.to_string(), reply };
            if tx.send(msg).is_ok()
                && let Ok(Some(o)) = rx.await
            {
                oldest = Some(oldest.map_or(o, |m: u64| m.min(o)));
            }
        }
        oldest
    }

    /// Tells every queue that forced retention deleted the events of
    /// `physical` below `before`.
    fn drop_pointers_below(&self, physical: &str, before: u64) {
        for q in self.inner.registry.queues.read().unwrap().values() {
            let _ = q.tx.send(QueueMsg::DropBelow {
                exchange: physical.to_string(),
                before,
            });
        }
    }

    pub fn node_id(&self) -> &str {
        &self.inner.settings.node_id
    }

    pub(crate) fn cluster_mode(&self) -> ClusterMode {
        self.inner.cluster_mode
    }

    pub fn leader_epoch(&self) -> u64 {
        self.inner.leader_epoch
    }

    /// The stores backing this broker (backup).
    pub fn backup_stores(&self) -> crate::backup::Stores {
        crate::backup::Stores {
            events: self.inner.events.clone(),
            queues: self.inner.queue_state.clone(),
            topology: self.inner.topology_store.clone(),
        }
    }

    /// Incremental backup into `<backup_dir>/<name>`.
    pub async fn backup(&self, name: &str) -> Result<crate::backup::BackupReport, CoreError> {
        let root = self.inner.settings.backup_dir.as_ref().ok_or_else(|| {
            CoreError::PreconditionFailed("backups desativados: inicie o broker com --backup-dir <diretório>".into())
        })?;
        if !crate::backup::valid_name(name) {
            return Err(CoreError::PreconditionFailed(format!("nome de backup inválido: {name:?} (use letras, dígitos, '-', '_' e '.')")));
        }
        crate::backup::backup(&self.backup_stores(), &root.join(name), &self.inner.settings.node_id, None)
            .await
            .map_err(CoreError::Internal)
    }

    /// Backups under the backup root.
    pub fn list_backups(&self) -> Result<Vec<serde_json::Value>, CoreError> {
        let root = self.inner.settings.backup_dir.as_ref().ok_or_else(|| {
            CoreError::PreconditionFailed("backups desativados: inicie o broker com --backup-dir <diretório>".into())
        })?;
        Ok(crate::backup::list(root))
    }

    /// See [`EventLogStore::confirm_reads`].
    pub async fn confirm_reads(&self) -> Result<u64, CoreError> {
        self.ensure_leader()?;
        self.inner.events.confirm_reads().await.map_err(|e| match e {
            StorageError::NotLeader => {
                CoreError::NotLeader("the leader could not confirm the read with a majority of the nodes".into())
            }
            e => e.into(),
        })
    }

    pub fn event_store(&self) -> Arc<dyn EventLogStore> {
        self.inner.events.clone()
    }

    pub fn disk_guard(&self) -> Arc<DiskGuard> {
        self.inner.disk.clone()
    }

    /// Single entry point for protocol adapters.
    /// Stops serving after the loss of the Raft group leadership: consumers
    /// receive `ConsumerFenced`, queue and exchange actors stop, and every
    /// later command fails with `NotLeader`. Persisted state is untouched —
    /// the new leader recovers it from the replicated log. Safety does not
    /// depend on this (a non-leader cannot commit); it stops stale
    /// deliveries from the old leader.
    pub fn fence(&self) {
        if self.inner.fenced.swap(true, Ordering::SeqCst) {
            return;
        }
        self.stop_streams();
        let queues: Vec<QueueHandle> = self
            .inner
            .registry
            .queues
            .write()
            .unwrap()
            .drain()
            .map(|(_, q)| q)
            .collect();
        for q in &queues {
            let _ = q.tx.send(QueueMsg::Fence);
        }
        self.inner.registry.exchanges.write().unwrap().clear();
        tracing::warn!(node = %self.inner.settings.node_id, queues = queues.len(), "broker fenced: raft leadership lost");
    }

    pub fn is_fenced(&self) -> bool {
        self.inner.fenced.load(Ordering::SeqCst)
    }

    /// Every entry point that writes calls this first: a fenced broker
    /// (leadership lost) must not write as a node that cannot prove it is
    /// the leader, whether the call comes from a protocol adapter, the admin
    /// API or a background task.
    fn ensure_leader(&self) -> Result<(), CoreError> {
        if self.is_fenced() {
            return Err(CoreError::NotLeader("broker fenced".into()));
        }
        Ok(())
    }

    pub async fn handle(&self, cmd: CoreCommand) -> Result<CoreReply, CoreError> {
        self.ensure_leader()?;
        match cmd {
            CoreCommand::DeclareExchange { spec, passive } => self
                .declare_exchange(spec, passive)
                .await
                .map(|_| CoreReply::Done),
            CoreCommand::DeleteExchange { name, if_unused } => self
                .delete_exchange(&name, if_unused)
                .await
                .map(|_| CoreReply::Done),
            CoreCommand::DeclareQueue {
                spec,
                passive,
                connection_id,
            } => self.declare_queue(spec, passive, connection_id).await,
            CoreCommand::DeleteQueue {
                name,
                if_unused,
                if_empty,
                connection_id,
            } => self
                .delete_queue(&name, if_unused, if_empty, Some(connection_id))
                .await
                .map(CoreReply::Count),
            CoreCommand::PurgeQueue {
                name,
                connection_id,
            } => self
                .purge_queue(&name, connection_id)
                .await
                .map(CoreReply::Count),
            CoreCommand::Bind {
                queue,
                exchange,
                binding_key,
                arguments,
                connection_id,
            } => self
                .bind(&queue, &exchange, &binding_key, arguments, connection_id)
                .await
                .map(|_| CoreReply::Done),
            CoreCommand::Unbind {
                queue,
                exchange,
                binding_key,
                arguments,
                connection_id,
            } => self
                .unbind(&queue, &exchange, &binding_key, arguments, connection_id)
                .await
                .map(|_| CoreReply::Done),
            CoreCommand::Publish(req) => self.publish(req).await.map(CoreReply::PublishPending),
            CoreCommand::Consume { queue, spec } => self.consume(&queue, spec).await,
            CoreCommand::Cancel { queue, consumer_id } => {
                self.cancel(&queue, consumer_id, false).await;
                Ok(CoreReply::Done)
            }
            CoreCommand::ConsumerGone { queue, consumer_id } => {
                self.cancel(&queue, consumer_id, true).await;
                Ok(CoreReply::Done)
            }
            CoreCommand::Ack { queue, token } => {
                self.ack(&queue, token);
                Ok(CoreReply::Done)
            }
            CoreCommand::Nack {
                queue,
                token,
                requeue,
            } => {
                self.nack(&queue, token, requeue);
                Ok(CoreReply::Done)
            }
            CoreCommand::ConnectionClosed { connection_id } => {
                self.connection_closed(connection_id).await;
                Ok(CoreReply::Done)
            }
            CoreCommand::CommitTx(batch) => self.commit_tx(batch).await.map(CoreReply::TxCommitted),
        }
    }

    fn queue(&self, name: &str) -> Option<QueueHandle> {
        self.inner
            .registry
            .queues
            .read()
            .unwrap()
            .get(name)
            .cloned()
    }

    fn exchange(&self, name: &str) -> Option<ExchangeHandle> {
        self.inner
            .registry
            .exchanges
            .read()
            .unwrap()
            .get(name)
            .cloned()
    }

    /// Exists as a physical exchange or as a logical partitioned one.
    pub fn exchange_exists(&self, name: &str) -> bool {
        self.exchange(name).is_some() || self.inner.registry.partitions_of(name).is_some()
    }

    fn send_queue(&self, name: &str, msg: QueueMsg) {
        if let Some(q) = self.queue(name) {
            let _ = q.tx.send(msg);
        }
    }

    fn check_owner(q: &QueueHandle, conn: Option<ConnectionId>) -> Result<(), CoreError> {
        match (q.owner, conn) {
            (Some(owner), Some(c)) if owner != c => Err(CoreError::ResourceLocked(format!(
                "não é possível acessar a fila exclusiva '{}' declarada por outra conexão",
                q.def.name
            ))),
            _ => Ok(()),
        }
    }

    fn generated_name(&self, prefix: &str) -> String {
        let n = self.inner.name_seq.fetch_add(1, Ordering::Relaxed);
        let t = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        format!("{prefix}{:x}{:04x}{n:x}", t, self.inner.leader_epoch)
    }

    async fn save(&self, snap: &TopologySnapshot) -> Result<(), CoreError> {
        // Re-checked at the write itself: the broker may have been fenced
        // while the operation was running.
        self.ensure_leader()?;
        self.inner
            .topology_store
            .save(snap)
            .await
            .map_err(Into::into)
    }

    // ------------------------------------------------------------------
    // Exchanges
    // ------------------------------------------------------------------

    pub async fn declare_exchange(
        &self,
        spec: ExchangeSpec,
        passive: bool,
    ) -> Result<(), CoreError> {
        self.ensure_leader()?;
        let mut snap = self.inner.topology.lock().await;
        if let Some(existing) = snap.exchanges.iter().find(|e| e.name == spec.name) {
            if passive {
                return Ok(());
            }
            if existing.kind != spec.kind {
                return Err(CoreError::PreconditionFailed(format!(
                    "inequivalent arg 'type' for exchange '{}': received '{}' but current is '{}'",
                    spec.name, spec.kind, existing.kind
                )));
            }
            // `durable` and `auto_delete` are not compared: every exchange is
            // a durable log (see the creation below).
            let fixed = differing_args(&existing.arguments, &spec.arguments, |k| {
                !RUNTIME_EXCHANGE_ARGS.contains(&k)
            });
            if !fixed.is_empty() {
                return Err(CoreError::PreconditionFailed(format!(
                    "inequivalent args for exchange '{}': {}",
                    spec.name,
                    fixed.join(", ")
                )));
            }
            // Runtime arguments: only those the client sent; leaving one
            // out means "whatever it is now".
            let tuned = differing_args(&existing.arguments, &spec.arguments, |k| {
                RUNTIME_EXCHANGE_ARGS.contains(&k) && spec.arguments.contains_key(k)
            });
            if !tuned.is_empty() {
                tracing::warn!(
                    exchange = %spec.name,
                    args = %tuned.join(", "),
                    "redeclared with different runtime arguments: current values kept \
                     (change them with PATCH /admin/exchanges/{{name}}/config)"
                );
            }
            return Ok(());
        }
        if passive {
            return Err(CoreError::NotFound(format!("no exchange '{}'", spec.name)));
        }
        if spec.name.is_empty() || spec.name.starts_with("amq.") {
            return Err(CoreError::AccessRefused(format!(
                "nome de exchange reservado: '{}'",
                spec.name
            )));
        }
        if logical_name(&spec.name) != spec.name {
            return Err(CoreError::AccessRefused(format!(
                "nome reservado para partições: '{}'",
                spec.name
            )));
        }
        let pf = CoreError::PreconditionFailed;
        let a = &spec.arguments;
        if let Some(b) = arg_string(a, "x-storage-backend").map_err(pf)? {
            validate_backend(&b).map_err(CoreError::PreconditionFailed)?;
        }
        arg_bool(a, "x-require-aggregate-id").map_err(pf)?;
        validate_storage_args(a)?;
        if let Some(n) = arg_u64(a, "x-partitions").map_err(pf)?
            && !(1..=MAX_PARTITIONS).contains(&n)
        {
            return Err(pf(format!(
                "x-partitions deve estar em 1..={MAX_PARTITIONS}: {n}"
            )));
        }
        if crate::exchange::router::router_for(spec.kind).is_none() {
            return Err(CoreError::NotImplemented(format!(
                "exchange do tipo '{}' não suportada",
                spec.kind
            )));
        }
        // An exchange is a log that durable queues point into: dropping it on
        // restart (durable=false) or with its last binding (auto_delete)
        // would delete events still referenced. Every exchange is stored as
        // durable; the flags are accepted, since most clients send
        // durable=false by default, and recorded as what actually happens.
        if !spec.durable || spec.auto_delete {
            tracing::debug!(
                exchange = %spec.name,
                durable = spec.durable,
                auto_delete = spec.auto_delete,
                "exchanges are always durable; durable=false / auto_delete ignored"
            );
        }
        let def = ExchangeDef {
            name: spec.name.clone(),
            kind: spec.kind,
            durable: true,
            auto_delete: false,
            internal: spec.internal,
            arguments: spec.arguments,
        };
        let partitions = partition_count(&def);
        if partitions > 1 {
            // Each partition is an independent log + ExchangeActor (parallel
            // writes); clients only see the logical exchange.
            let physical = partition_defs(&def);
            for p in &physical {
                self.spawn_exchange(p).await?;
            }
            self.inner
                .registry
                .partitions
                .write()
                .unwrap()
                .insert(def.name.clone(), (partitions, def.internal));
            snap.exchanges.push(def);
            snap.exchanges.extend(physical);
        } else {
            self.spawn_exchange(&def).await?;
            snap.exchanges.push(def);
        }
        self.save(&snap).await?;
        tracing::info!(exchange = %spec.name, kind = %spec.kind, partitions, "exchange declarada");
        Ok(())
    }

    async fn spawn_exchange(&self, def: &ExchangeDef) -> Result<(), CoreError> {
        self.inner
            .events
            .open_exchange(&def.name, exchange_options(def))
            .await?;
        let h = exchange::spawn(
            def.clone(),
            self.inner.events.clone(),
            self.inner.disk.clone(),
            vec![],
            ExchangeOptions {
                version_cache_capacity: self.inner.settings.version_cache_capacity,
                idempotency_capacity: self.inner.settings.idempotency_capacity,
                ..Default::default()
            },
        )?;
        self.inner
            .registry
            .exchanges
            .write()
            .unwrap()
            .insert(def.name.clone(), h);
        Ok(())
    }

    /// Physical exchanges behind a (possibly partitioned) exchange name.
    /// Physical logs behind a (possibly partitioned) exchange, in partition order.
    pub fn physical_exchanges(&self, exchange: &str) -> Vec<String> {
        self.physical_names(exchange)
    }

    /// Physical log holding an aggregate's events.
    pub fn physical_for_aggregate(&self, exchange: &str, aggregate_id: &str) -> String {
        self.inner.registry.physical(exchange, Some(aggregate_id), None)
    }

    /// Read-only snapshot of a queue (admin dashboard).
    pub async fn inspect_queue(
        &self,
        name: &str,
        limit: usize,
    ) -> Result<crate::queue::inspect::QueueInspection, CoreError> {
        let q = self
            .queue(name)
            .ok_or_else(|| CoreError::NotFound(format!("no queue '{name}'")))?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        q.tx.send(QueueMsg::Inspect { limit, reply: tx })
            .map_err(|_| CoreError::Internal("queue stopped".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("queue stopped".into()))
    }

    /// Pending pointers of a queue, paged (admin dashboard).
    pub async fn queue_pending(
        &self,
        name: &str,
        aggregate: Option<String>,
        skip: usize,
        limit: usize,
    ) -> Result<crate::queue::inspect::PendingPage, CoreError> {
        let q = self
            .queue(name)
            .ok_or_else(|| CoreError::NotFound(format!("no queue '{name}'")))?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        q.tx.send(QueueMsg::Pending {
            aggregate,
            skip,
            limit,
            reply: tx,
        })
        .map_err(|_| CoreError::Internal("queue stopped".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("queue stopped".into()))
    }

    fn physical_names(&self, exchange: &str) -> Vec<String> {
        match self.inner.registry.partitions_of(exchange) {
            Some(n) => (0..n).map(|i| partition_name(exchange, i)).collect(),
            None => vec![exchange.to_string()],
        }
    }

    /// Runtime reconfiguration (`PATCH /admin/exchanges/{name}/config`):
    /// codec toggle, Adaptive Bypass threshold, cold codec and segment size.
    /// Affects only new batches; history is never rewritten.
    pub async fn configure_exchange(
        &self,
        name: &str,
        changes: HeaderMap,
    ) -> Result<ExchangeDef, CoreError> {
        self.ensure_leader()?;
        refuse_partition_name(name)?;
        if let Some(k) = changes
            .keys()
            .find(|k| !RUNTIME_EXCHANGE_ARGS.contains(&k.as_str()))
        {
            return Err(CoreError::PreconditionFailed(format!(
                "argumento não configurável em runtime: {k}"
            )));
        }
        validate_storage_args(&changes)?;
        let mut snap = self.inner.topology.lock().await;
        let def = snap
            .exchanges
            .iter_mut()
            .find(|e| e.name == name)
            .ok_or_else(|| CoreError::NotFound(format!("no exchange '{name}'")))?;
        def.arguments.extend(changes.clone());
        let def = def.clone();
        for physical in self.physical_names(name) {
            let pdef = match snap.exchanges.iter_mut().find(|e| e.name == physical) {
                Some(e) => {
                    if physical != name {
                        e.arguments.extend(changes.clone());
                    }
                    e.clone()
                }
                None => continue,
            };
            self.inner
                .events
                .configure(&physical, exchange_options(&pdef))
                .await?;
            if let Some(h) = self
                .inner
                .registry
                .exchanges
                .write()
                .unwrap()
                .get_mut(&physical)
            {
                h.def = pdef;
            }
        }
        self.save(&snap).await?;
        tracing::info!(exchange = %name, args = %describe_args(&def.arguments), "exchange reconfigurada");
        Ok(def)
    }

    pub async fn delete_exchange(&self, name: &str, if_unused: bool) -> Result<(), CoreError> {
        self.ensure_leader()?;
        refuse_partition_name(name)?;
        if name.is_empty() || name.starts_with("amq.") {
            return Err(CoreError::AccessRefused(format!(
                "não é permitido remover a exchange reservada '{name}'"
            )));
        }
        let mut snap = self.inner.topology.lock().await;
        if !snap.exchanges.iter().any(|e| e.name == name) {
            return Ok(());
        }
        let physical = self.physical_names(name);
        if if_unused && snap.bindings.iter().any(|b| physical.contains(&b.exchange)) {
            return Err(CoreError::PreconditionFailed(format!(
                "exchange '{name}' em uso"
            )));
        }
        snap.bindings.retain(|b| !physical.contains(&b.exchange));
        snap.exchanges
            .retain(|e| e.name != name && !physical.contains(&e.name));
        self.inner.registry.partitions.write().unwrap().remove(name);
        for p in &physical {
            let handle = self.inner.registry.exchanges.write().unwrap().remove(p);
            if let Some(mut head) = handle.map(|h| h.head) {
                // Publishes already accepted reach the queues before the
                // deletion does.
                let ended = async { while head.changed().await.is_ok() {} };
                let _ = tokio::time::timeout(Duration::from_secs(5), ended).await;
            }
            self.inner.events.delete_exchange(p).await?;
        }
        self.save(&snap).await?;
        // With the topology still locked: nobody declares it again before the
        // queues let go of the old one. After a crash here, the boot does it.
        let queues: Vec<QueueSender> =
            self.inner.registry.queues.read().unwrap().values().map(|q| q.tx.clone()).collect();
        let mut recorded = Vec::new();
        for p in &physical {
            for q in &queues {
                let (reply, rx) = oneshot::channel();
                if q.send(QueueMsg::ExchangeDeleted { exchange: p.clone(), reply }).is_ok() {
                    recorded.push(rx);
                }
            }
        }
        for rx in recorded {
            let _ = rx.await;
        }
        tracing::info!(exchange = %name, "exchange removida");
        Ok(())
    }

    // ------------------------------------------------------------------
    // Queues
    // ------------------------------------------------------------------

    async fn queue_stats(q: &QueueHandle) -> Result<(u32, u32), CoreError> {
        let (tx, rx) = oneshot::channel();
        q.tx.send(QueueMsg::Stats { reply: tx })
            .map_err(|_| CoreError::NotFound(format!("fila '{}' encerrada", q.def.name)))?;
        let s = rx
            .await
            .map_err(|_| CoreError::NotFound(format!("fila '{}' encerrada", q.def.name)))?;
        Ok((s.messages_ready, s.consumers))
    }

    pub async fn declare_queue(
        &self,
        spec: QueueSpec,
        passive: bool,
        conn: ConnectionId,
    ) -> Result<CoreReply, CoreError> {
        self.ensure_leader()?;
        let mut snap = self.inner.topology.lock().await;
        let name = if spec.name.is_empty() {
            if passive {
                return Err(CoreError::NotFound("no queue ''".into()));
            }
            self.generated_name("amq.gen-")
        } else {
            spec.name.clone()
        };
        if let Some(q) = self.queue(&name) {
            Self::check_owner(&q, Some(conn))?;
            if !passive {
                let args = strip_control_args(&spec.arguments);
                if q.def.durable != spec.durable {
                    return Err(CoreError::PreconditionFailed(format!(
                        "inequivalent arg 'durable' for queue '{name}': recebido '{}' mas o atual é '{}'",
                        spec.durable, q.def.durable
                    )));
                }
                if args != q.def.arguments {
                    return Err(CoreError::PreconditionFailed(format!(
                        "inequivalent args for queue '{name}'"
                    )));
                }
            }
            let (messages, consumers) = Self::queue_stats(&q).await?;
            return Ok(CoreReply::QueueDeclared {
                name,
                message_count: messages,
                consumer_count: consumers,
            });
        }
        if passive {
            return Err(CoreError::NotFound(format!("no queue '{name}'")));
        }
        if !spec.name.is_empty() && spec.name.starts_with("amq.") {
            return Err(CoreError::AccessRefused(format!(
                "nome de fila reservado: '{}'",
                spec.name
            )));
        }
        let def = QueueDef {
            name: name.clone(),
            durable: spec.durable,
            exclusive: spec.exclusive,
            auto_delete: spec.auto_delete,
            arguments: strip_control_args(&spec.arguments),
        };
        let cfg = queue::queue_config(&def, &self.inner.settings.queue_defaults)?;
        // Ensure a clean state (leftovers of a deleted queue with the same name).
        self.inner.queue_state.delete_queue(&name).await?;
        let ch = queue::channel();
        let spawned = queue::spawn(
            cfg,
            QueueRecoveredState::default(),
            queue::InitialBacklog::default(),
            &self.inner.runtime,
            ch,
        );
        let handle = QueueHandle {
            def: def.clone(),
            tx: spawned.tx.clone(),
            metrics: spawned.metrics,
            owner: spec.exclusive.then_some(conn),
        };
        self.inner
            .registry
            .queues
            .write()
            .unwrap()
            .insert(name.clone(), handle);
        // Implicit binding on the default exchange (routing_key = queue name).
        let start = self
            .bind_on_actor(
                DEFAULT_EXCHANGE,
                &name,
                &name,
                HeaderMap::new(),
                None,
                spawned.tx,
            )
            .await?;
        snap.queues.push(def);
        snap.bindings.push(BindingDef {
            exchange: DEFAULT_EXCHANGE.into(),
            queue: name.clone(),
            binding_key: name.clone(),
            arguments: HeaderMap::new(),
            start_offset: start,
        });
        self.save(&snap).await?;
        tracing::info!(queue = %name, "fila declarada");
        Ok(CoreReply::QueueDeclared {
            name,
            message_count: 0,
            consumer_count: 0,
        })
    }

    pub async fn delete_queue(
        &self,
        name: &str,
        if_unused: bool,
        if_empty: bool,
        conn: Option<ConnectionId>,
    ) -> Result<u32, CoreError> {
        self.ensure_leader()?;
        let mut snap = self.inner.topology.lock().await;
        let Some(q) = self.queue(name) else {
            return Ok(0);
        };
        Self::check_owner(&q, conn)?;
        let (messages, consumers) = Self::queue_stats(&q).await?;
        if if_unused && consumers > 0 {
            return Err(CoreError::PreconditionFailed(format!(
                "fila '{name}' em uso ({consumers} consumidores)"
            )));
        }
        if if_empty && messages > 0 {
            return Err(CoreError::PreconditionFailed(format!(
                "fila '{name}' não está vazia ({messages} mensagens)"
            )));
        }
        let exchanges: Vec<String> = snap
            .bindings
            .iter()
            .filter(|b| b.queue == name)
            .map(|b| b.exchange.clone())
            .collect();
        for ex in exchanges {
            if let Some(h) = self.exchange(&ex) {
                let _ =
                    h.tx.send(ExchangeMsg::RemoveQueue {
                        queue: name.to_string(),
                    })
                    .await;
            }
        }
        snap.bindings.retain(|b| b.queue != name);
        snap.queues.retain(|d| d.name != name);
        let (tx, rx) = oneshot::channel();
        let _ = q.tx.send(QueueMsg::Shutdown { reply: tx });
        let remaining = rx.await.unwrap_or(messages);
        self.inner.registry.queues.write().unwrap().remove(name);
        self.inner.queue_state.delete_queue(name).await?;
        self.save(&snap).await?;
        tracing::info!(queue = %name, "fila removida");
        Ok(remaining)
    }

    pub async fn purge_queue(&self, name: &str, conn: ConnectionId) -> Result<u32, CoreError> {
        self.ensure_leader()?;
        let q = self
            .queue(name)
            .ok_or_else(|| CoreError::NotFound(format!("no queue '{name}'")))?;
        Self::check_owner(&q, Some(conn))?;
        let (tx, rx) = oneshot::channel();
        q.tx.send(QueueMsg::Purge { reply: tx })
            .map_err(|_| CoreError::NotFound(format!("no queue '{name}'")))?;
        rx.await
            .map_err(|_| CoreError::NotFound(format!("no queue '{name}'")))
    }

    async fn bind_on_actor(
        &self,
        exchange: &str,
        queue: &str,
        binding_key: &str,
        arguments: HeaderMap,
        replay_from: Option<u64>,
        queue_tx: QueueSender,
    ) -> Result<u64, CoreError> {
        let h = self
            .exchange(exchange)
            .ok_or_else(|| CoreError::NotFound(format!("no exchange '{exchange}'")))?;
        let (tx, rx) = oneshot::channel();
        h.tx.send(ExchangeMsg::Bind {
            queue: queue.to_string(),
            binding_key: binding_key.to_string(),
            arguments,
            replay_from,
            queue_tx,
            reply: tx,
        })
        .await
        .map_err(|_| CoreError::Internal("exchange encerrada".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("exchange não respondeu".into()))
    }

    pub async fn bind(
        &self,
        queue: &str,
        exchange: &str,
        binding_key: &str,
        arguments: HeaderMap,
        conn: ConnectionId,
    ) -> Result<(), CoreError> {
        self.ensure_leader()?;
        refuse_partition_name(exchange)?;
        if exchange.is_empty() {
            return Err(CoreError::AccessRefused(
                "operation not permitted on the default exchange".into(),
            ));
        }
        let mut snap = self.inner.topology.lock().await;
        let q = self
            .queue(queue)
            .ok_or_else(|| CoreError::NotFound(format!("no queue '{queue}'")))?;
        Self::check_owner(&q, Some(conn))?;
        if !snap.exchanges.iter().any(|e| e.name == exchange) {
            return Err(CoreError::NotFound(format!("no exchange '{exchange}'")));
        }
        let replay_from =
            arg_u64(&arguments, "x-replay-from").map_err(CoreError::PreconditionFailed)?;
        let args = strip_control_args(&arguments);
        // A partitioned exchange is bound through each of its partitions.
        let physical = self.physical_names(exchange);
        let mut changed = false;
        for p in &physical {
            if snap.bindings.iter().any(|b| {
                b.queue == queue
                    && &b.exchange == p
                    && b.binding_key == binding_key
                    && b.arguments == args
            }) {
                continue;
            }
            let start = self
                .bind_on_actor(
                    p,
                    queue,
                    binding_key,
                    args.clone(),
                    replay_from,
                    q.tx.clone(),
                )
                .await?;
            snap.bindings.push(BindingDef {
                exchange: p.clone(),
                queue: queue.to_string(),
                binding_key: binding_key.to_string(),
                arguments: args.clone(),
                start_offset: start,
            });
            changed = true;
        }
        if changed && replay_from.is_some() {
            // The queue recorded the replay before the binding is saved: a
            // binding found at boot always finds its replay.
            let (tx, rx) = oneshot::channel();
            if q.tx.send(QueueMsg::AckDescs { descs: vec![], reply: tx }).is_ok() {
                let _ = rx.await;
            }
        }
        if changed {
            self.save(&snap).await?;
            tracing::info!(%queue, %exchange, %binding_key, ?replay_from, "binding criado");
        }
        Ok(())
    }

    pub async fn unbind(
        &self,
        queue: &str,
        exchange: &str,
        binding_key: &str,
        arguments: HeaderMap,
        conn: ConnectionId,
    ) -> Result<(), CoreError> {
        self.ensure_leader()?;
        refuse_partition_name(exchange)?;
        if exchange.is_empty() {
            return Err(CoreError::AccessRefused(
                "operation not permitted on the default exchange".into(),
            ));
        }
        let mut snap = self.inner.topology.lock().await;
        if let Some(q) = self.queue(queue) {
            Self::check_owner(&q, Some(conn))?;
        }
        let args = strip_control_args(&arguments);
        let physical = self.physical_names(exchange);
        let before = snap.bindings.len();
        snap.bindings.retain(|b| {
            !(b.queue == queue
                && physical.contains(&b.exchange)
                && b.binding_key == binding_key
                && b.arguments == args)
        });
        if snap.bindings.len() == before {
            return Ok(());
        }
        for p in &physical {
            if let Some(h) = self.exchange(p) {
                let (tx, rx) = oneshot::channel();
                let _ =
                    h.tx.send(ExchangeMsg::Unbind {
                        queue: queue.to_string(),
                        binding_key: binding_key.to_string(),
                        arguments: args.clone(),
                        reply: tx,
                    })
                    .await;
                let _ = rx.await;
            }
        }
        // The queue recorded the binding, for what it still has pending,
        // before the topology forgets it.
        if let Some(q) = self.queue(queue) {
            let (tx, rx) = oneshot::channel();
            if q.tx.send(QueueMsg::AckDescs { descs: vec![], reply: tx }).is_ok() {
                let _ = rx.await;
            }
        }
        self.save(&snap).await
    }

    // ------------------------------------------------------------------
    // Publishing and consuming
    // ------------------------------------------------------------------

    pub async fn publish(
        &self,
        req: PublishRequest,
    ) -> Result<oneshot::Receiver<Result<super::command::PublishReceipt, CoreError>>, CoreError>
    {
        self.ensure_leader()?;
        let reg = &self.inner.registry;
        let partitioned = reg.partitions.read().unwrap().get(&req.exchange).copied();
        let target = match partitioned {
            Some((_, internal)) => {
                if internal {
                    return Err(CoreError::AccessRefused(format!(
                        "não é permitido publicar na exchange interna '{}'",
                        req.exchange
                    )));
                }
                reg.physical(
                    &req.exchange,
                    req.aggregate_id.as_deref(),
                    req.message_id.as_deref(),
                )
            }
            None => req.exchange.clone(),
        };
        let h = self
            .exchange(&target)
            .ok_or_else(|| CoreError::NotFound(format!("no exchange '{}'", req.exchange)))?;
        if partitioned.is_none() && h.def.internal {
            return Err(CoreError::AccessRefused(format!(
                "não é permitido publicar na exchange interna '{}'",
                req.exchange
            )));
        }
        let (tx, rx) = oneshot::channel();
        h.tx.send(ExchangeMsg::Publish { req, reply: tx })
            .await
            .map_err(|_| CoreError::NotFound("exchange encerrada".into()))?;
        Ok(rx)
    }

    pub async fn consume(
        &self,
        queue: &str,
        mut spec: ConsumerSpec,
    ) -> Result<CoreReply, CoreError> {
        self.ensure_leader()?;
        if streams::is_stream_consume(&spec.arguments) {
            return self.consume_stream(queue, spec).await;
        }
        let q = self
            .queue(queue)
            .ok_or_else(|| CoreError::NotFound(format!("no queue '{queue}'")))?;
        Self::check_owner(&q, Some(spec.connection_id))?;
        if spec.no_ack {
            return Err(CoreError::NoAckNotAllowed);
        }
        if spec.consumer_tag.is_empty() {
            spec.consumer_tag = self.generated_name("amq.ctag-");
        }
        let consumer_tag = spec.consumer_tag.clone();
        let consumer_id = self.inner.consumer_ids.next();
        let (tx, rx) = oneshot::channel();
        q.tx.send(QueueMsg::Consume {
            consumer_id,
            spec,
            reply: tx,
        })
        .map_err(|_| CoreError::NotFound(format!("no queue '{queue}'")))?;
        rx.await
            .map_err(|_| CoreError::NotFound(format!("no queue '{queue}'")))??;
        Ok(CoreReply::ConsumerRegistered {
            consumer_id,
            consumer_tag,
        })
    }

    /// `gone = true`: consumer channel/connection closed (revokes locks).
    pub async fn cancel(&self, queue: &str, consumer_id: ConsumerId, gone: bool) {
        if self.cancel_stream(consumer_id, gone).await {
            return;
        }
        let Some(q) = self.queue(queue) else {
            return;
        };
        let (tx, rx) = oneshot::channel();
        let msg = if gone {
            QueueMsg::ConsumerGone {
                consumer_id,
                reply: Some(tx),
            }
        } else {
            QueueMsg::Cancel {
                consumer_id,
                reply: tx,
            }
        };
        if q.tx.send(msg).is_err() {
            return;
        }
        if let Ok(remaining) = rx.await
            && remaining == 0
            && q.def.auto_delete
        {
            let _ = self.delete_queue(queue, false, false, None).await;
        }
    }

    pub fn ack(&self, queue: &str, token: LockToken) {
        if streams::is_stream_queue(queue) {
            return self.settle_stream(queue, token, None);
        }
        self.send_queue(queue, QueueMsg::Ack { token });
    }

    pub fn nack(&self, queue: &str, token: LockToken, requeue: bool) {
        if streams::is_stream_queue(queue) {
            return self.settle_stream(queue, token, Some(requeue));
        }
        self.send_queue(queue, QueueMsg::Nack { token, requeue });
    }

    pub fn release(&self, queue: &str, token: LockToken) {
        if streams::is_stream_queue(queue) {
            return self.settle_stream(queue, token, Some(true));
        }
        self.send_queue(queue, QueueMsg::Release { token });
    }

    pub async fn connection_closed(&self, conn: ConnectionId) {
        self.stream_connection_closed(conn).await;
        let owned: Vec<String> = self
            .inner
            .registry
            .queues
            .read()
            .unwrap()
            .values()
            .filter(|q| q.owner == Some(conn))
            .map(|q| q.def.name.clone())
            .collect();
        for q in owned {
            let _ = self.delete_queue(&q, false, false, None).await;
        }
    }

    // ------------------------------------------------------------------
    // Administration / observability
    // ------------------------------------------------------------------

    pub async fn redrive(
        &self,
        queue: &str,
        aggregate_id: Option<String>,
    ) -> Result<usize, CoreError> {
        self.ensure_leader()?;
        let q = self
            .queue(queue)
            .ok_or_else(|| CoreError::NotFound(format!("no queue '{queue}'")))?;
        let (tx, rx) = oneshot::channel();
        q.tx.send(QueueMsg::Redrive {
            aggregate_id,
            reply: tx,
        })
        .map_err(|_| CoreError::NotFound(format!("no queue '{queue}'")))?;
        rx.await
            .map_err(|_| CoreError::NotFound(format!("no queue '{queue}'")))
    }

    /// Physical integrity of an exchange's log (one entry per partition).
    pub async fn storage_health(
        &self,
        exchange: &str,
    ) -> Result<Vec<(String, Option<StorageHealth>)>, CoreError> {
        if !self.exchange_exists(exchange) {
            return Err(CoreError::NotFound(format!("no exchange '{exchange}'")));
        }
        let mut out = Vec::new();
        for physical in self.physical_names(exchange) {
            let h = self.inner.events.storage_health(&physical).await?;
            out.push((physical, h));
        }
        Ok(out)
    }

    /// Operator acknowledgement of every lost range of an exchange.
    pub async fn accept_data_loss(
        &self,
        exchange: &str,
    ) -> Result<Vec<(String, StorageHealth)>, CoreError> {
        self.ensure_leader()?;
        if !self.exchange_exists(exchange) {
            return Err(CoreError::NotFound(format!("no exchange '{exchange}'")));
        }
        let mut out = Vec::new();
        for physical in self.physical_names(exchange) {
            let h = self.inner.events.accept_data_loss(&physical).await?;
            tracing::warn!(exchange = %physical, state = %h.state, "data loss acknowledged");
            out.push((physical, h));
        }
        Ok(out)
    }

    /// Integrity of every physical exchange (metrics).
    pub async fn all_storage_health(&self) -> Vec<(String, StorageHealth)> {
        let names: Vec<String> = self
            .inner
            .registry
            .exchanges
            .read()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        let mut out = Vec::new();
        for n in names {
            if let Ok(Some(h)) = self.inner.events.storage_health(&n).await {
                out.push((n, h));
            }
        }
        out
    }

    /// `ReadAggregate`: optional latest snapshot plus the events after it
    /// (or from `from_version` when given).
    pub async fn read_aggregate(
        &self,
        exchange: &str,
        aggregate_id: &str,
        from_version: Option<u64>,
        limit: usize,
    ) -> Result<(Option<AggregateSnapshot>, Vec<StoredEvent>), CoreError> {
        if !self.exchange_exists(exchange) {
            return Err(CoreError::NotFound(format!("no exchange '{exchange}'")));
        }
        let physical = self.inner.registry.physical(exchange, Some(aggregate_id), None);
        let snapshot = match from_version {
            Some(_) => None,
            None => {
                self.inner
                    .events
                    .load_snapshot(&physical, aggregate_id)
                    .await?
            }
        };
        let from =
            from_version.unwrap_or_else(|| snapshot.as_ref().map(|s| s.version + 1).unwrap_or(1));
        let events = self
            .inner
            .events
            .read_aggregate(&physical, aggregate_id, from, limit)
            .await?;
        Ok((snapshot, events))
    }

    pub async fn save_snapshot(
        &self,
        exchange: &str,
        aggregate_id: &str,
        snapshot: AggregateSnapshot,
    ) -> Result<(), CoreError> {
        self.ensure_leader()?;
        if !self.exchange_exists(exchange) {
            return Err(CoreError::NotFound(format!("no exchange '{exchange}'")));
        }
        let physical = self.inner.registry.physical(exchange, Some(aggregate_id), None);
        let current = self
            .inner
            .events
            .latest_version(&physical, aggregate_id)
            .await?
            .unwrap_or(0);
        if snapshot.version == 0 || snapshot.version > current {
            return Err(CoreError::PreconditionFailed(format!(
                "snapshot version {} must be in 1..={current} for aggregate {aggregate_id}",
                snapshot.version
            )));
        }
        self.inner
            .events
            .save_snapshot(&physical, aggregate_id, snapshot)
            .await
            .map_err(Into::into)
    }

    pub fn queue_metrics_handle(&self, queue: &str) -> Option<Arc<QueueMetrics>> {
        self.queue(queue).map(|q| q.metrics)
    }

    pub fn queue_metrics(&self, queue: &str) -> Option<QueueMetricsSnapshot> {
        self.queue(queue).map(|q| q.metrics.snapshot(queue))
    }

    pub fn all_queue_metrics(&self) -> Vec<QueueMetricsSnapshot> {
        let mut v: Vec<_> = self
            .inner
            .registry
            .queues
            .read()
            .unwrap()
            .iter()
            .map(|(n, q)| q.metrics.snapshot(n))
            .collect();
        v.sort_by(|a, b| a.queue.cmp(&b.queue));
        v
    }

    pub async fn topology(&self) -> TopologySnapshot {
        self.inner.topology.lock().await.clone()
    }
}

/// Scans the logs of the exchanges bound to the queue, starting at the
/// checkpoint. Loads up to `limit` pending pointers (0 = all; the engine
/// drops those already covered by the ACK cursors); past it, only counts
/// what is left, which the queue reads back from the log as it drains.
async fn scan_pending(
    events: &dyn EventLogStore,
    snap: &TopologySnapshot,
    q: &QueueDef,
    recovered: &QueueRecoveredState,
    limit: usize,
) -> Result<queue::InitialBacklog, CoreError> {
    let mut by_exchange: HashMap<String, Vec<BindingFilter>> = HashMap::new();
    for b in snap.bindings.iter().filter(|b| b.queue == q.name) {
        let Some(e) = snap.exchanges.iter().find(|e| e.name == b.exchange) else {
            continue;
        };
        by_exchange
            .entry(b.exchange.clone())
            .or_default()
            .push(BindingFilter {
                kind: e.kind,
                binding_key: b.binding_key.clone(),
                arguments: b.arguments.clone(),
                start_offset: b.start_offset,
                end_offset: u64::MAX,
            });
    }
    let mut out = queue::InitialBacklog::default();
    let names: std::collections::HashSet<&String> = (recovered.checkpoints.keys())
        .chain(recovered.ack_cursors.keys().map(|(x, _)| x))
        .chain(recovered.retries.keys().map(|(x, _)| x))
        .chain(recovered.dlq_entries.values().flatten().map(|e| &e.exchange))
        .collect();
    let known: std::collections::BTreeSet<String> =
        names.into_iter().map(|x| queue::replay::reserved(x).map_or(x.to_string(), |(_, x)| x)).collect();
    // (The default exchange and `amq.*` cannot be deleted.)
    out.deleted = known
        .into_iter()
        .filter(|x| !x.is_empty() && !x.starts_with("amq.") && !snap.exchanges.iter().any(|e| e.name == *x))
        .collect();
    let restarts = ReplayKey::restarts(recovered.checkpoints.keys());
    // Bindings that were removed with events still pending.
    for k in recovered.checkpoints.keys().filter_map(|k| queue::replay::UnboundKey::parse(k)) {
        if restarts.get(&k.exchange).is_none_or(|r| k.id > r.id)
            && let Some(e) = snap.exchanges.iter().find(|e| e.name == k.exchange)
        {
            by_exchange.entry(k.exchange).or_default().push(BindingFilter {
                kind: e.kind,
                binding_key: k.binding_key,
                arguments: k.arguments,
                start_offset: k.from,
                end_offset: k.to,
            });
        }
    }
    // Replays with their own progress, each with its binding.
    let mut keys: Vec<ReplayKey> = recovered
        .checkpoints
        .keys()
        .filter_map(|k| ReplayKey::parse(k))
        .filter(|k| !k.is_restart() && restarts.get(&k.exchange).is_none_or(|r| k.id > r.id))
        .collect();
    keys.sort_by_key(|k| k.id);
    for k in keys {
        let binding = by_exchange.get(&k.exchange).into_iter().flatten().find(|f| {
            queue::replay::binding_hash(&k.exchange, &f.binding_key, &f.arguments) == k.binding
        });
        if let Some(f) = binding {
            out.replays.push(ReplaySource {
                key: Arc::from(k.to_string()),
                exchange: Arc::from(k.exchange.as_str()),
                to: k.to,
                filter: BindingFilter { start_offset: k.from, end_offset: k.to, ..f.clone() },
            });
        }
    }
    // The queue is past what these removed bindings routed.
    for (exchange, filters) in by_exchange.iter_mut() {
        let restart = restarts.get(exchange).map(|k| k.to_string());
        let done = recovered.checkpoints.get(restart.as_ref().unwrap_or(exchange)).copied().unwrap_or(0);
        filters.retain(|f| f.end_offset >= done);
    }
    // Per exchange, its replays first (their events are older), then what
    // follows the queue's own checkpoint.
    let mut sources: Vec<(&String, &Vec<BindingFilter>, u16)> = Vec::new();
    for (exchange, filters) in &by_exchange {
        for (i, r) in out.replays.iter().enumerate() {
            if *r.exchange == **exchange {
                sources.push((exchange, filters, i as u16 + 1));
            }
        }
        sources.push((exchange, filters, 0));
    }
    for (exchange, filters, replay) in sources {
        let restart = restarts.get(exchange).map(|k| k.to_string());
        let (progress, min_start, end) = match replay {
            0 => (restart.as_ref().unwrap_or(exchange).as_str(), filters.iter().map(|f| f.start_offset).min().unwrap_or(1), filters.iter().map(|f| f.end_offset).max().unwrap_or(0)),
            r => {
                let r = &out.replays[r as usize - 1];
                (&*r.key, r.filter.start_offset, r.to)
            }
        };
        let checkpoint = recovered.checkpoints.get(progress).copied().unwrap_or(0);
        let head = events.latest_global_offset(exchange).await?.min(end);
        let mut cursor = min_start.max(checkpoint).max(1);
        let shared: Arc<str> = Arc::from(exchange.as_str());
        // Nothing goes to RAM ahead of what a replay left in the log.
        let behind = out.paged_out.iter().any(|p| p.exchange == *exchange);
        let mut in_log: Option<queue::PagedOut> = None;
        while cursor <= head {
            let page = match events.read_from(exchange, cursor, SCAN_PAGE).await {
                Ok(p) => p,
                // A lost log range must not keep the broker from starting:
                // its events cannot be delivered; the rest of the log can.
                Err(StorageError::DataLoss { from, to }) => {
                    tracing::error!(queue = %q.name, %exchange, from, to, "lost log range skipped while recovering the queue");
                    cursor = to + 1;
                    continue;
                }
                // S3 is down: the rest stays in the log, and the queue reads
                // it when S3 is back, like a backlog that does not fit in RAM.
                Err(StorageError::Unavailable(e)) => {
                    tracing::error!(queue = %q.name, %exchange, from = cursor, to = head, error = %e, "S3 unavailable: the rest of the queue's backlog is read later (its size is an estimate until then)");
                    let p = in_log.get_or_insert_with(|| queue::PagedOut {
                        exchange: exchange.clone(),
                        replay,
                        from: cursor,
                        until: head,
                        count: 0,
                    });
                    p.count += head - cursor + 1;
                    break;
                }
                Err(e) => return Err(e.into()),
            };
            if page.is_empty() {
                break;
            }
            for e in page {
                cursor = e.global_offset + 1;
                let (o, key, headers) = (e.global_offset, &e.routing_key, &e.properties.headers);
                if !filters.iter().any(|f| f.matches(o, key, headers))
                    && replay == 0
                    || !queue::replay::owned_by(&out.replays, replay, exchange, o, key, headers)
                {
                    continue;
                }
                if in_log.is_none() && !behind && (limit == 0 || out.entries.len() < limit) {
                    let mut entry = QueueEntry::for_event(&shared, o, e.aggregate_id.as_deref(), e.version);
                    entry.replay = replay;
                    out.entries.push(entry);
                    continue;
                }
                // Past the limit: count what is still unacknowledged.
                let p = in_log.get_or_insert_with(|| queue::PagedOut {
                    exchange: exchange.clone(),
                    replay,
                    from: e.global_offset,
                    until: head,
                    count: 0,
                });
                // Acknowledged with its aggregate, or by itself.
                let acked = e.aggregate_id.into_iter().chain([queue::lane_key(exchange, e.global_offset)]).any(|agg| {
                    recovered
                        .ack_cursors
                        .get(&(progress.to_string(), agg))
                        .is_some_and(|&c| e.global_offset <= c)
                });
                if !acked {
                    p.count += 1;
                }
            }
        }
        // A range with nothing left unacknowledged needs no reading.
        out.paged_out.extend(in_log.filter(|p| p.count > 0));
    }
    by_exchange.retain(|_, filters| !filters.is_empty());
    out.filters = by_exchange;
    Ok(out)
}

/// Renders `FieldValue` arguments as readable text (logs/admin).
pub fn describe_args(args: &HeaderMap) -> String {
    args.iter()
        .map(|(k, v)| match v {
            FieldValue::LongStr(_) | FieldValue::Bytes(_) => {
                format!("{k}={}", v.as_string().unwrap_or_default())
            }
            other => format!("{k}={other:?}"),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::local::LocalCoordinator;
    use crate::storage::connectors::fs_log::{FsLogConfig, FsLogStore, FsQueueStateStore, FsTopologyStore};

    #[test]
    fn argument_equality_ignores_the_encoding_only() {
        use FieldValue::*;
        assert!(same_arg(&I16(4), &I64(4)));
        assert!(same_arg(&I32(4), &LongStr(b"4".to_vec())));
        assert!(same_arg(&Bool(true), &LongStr(b"true".to_vec())));
        assert!(!same_arg(&I32(2), &I32(4)), "non-zero integers are not all 'true'");
        assert!(!same_arg(&LongStr(b"fs_log".to_vec()), &LongStr(b"embedded_kv".to_vec())));
        let current: HeaderMap = [("x-partitions".to_string(), I32(2))].into();
        let missing = HeaderMap::new();
        assert_eq!(differing_args(&current, &missing, |_| true), vec!["x-partitions"]);
        assert!(differing_args(&current, &current, |_| true).is_empty());
    }

    /// A queue engine driven like the actor does, over a real log and the
    /// real boot scan, that can crash at any point.
    struct Sim {
        log: FsLogStore,
        stored: Vec<(String, String)>, // (routing key, aggregate) by offset
        snap: TopologySnapshot,
        state: QueueRecoveredState,
        engine: queue::engine::QueueEngine,
        filters: Vec<BindingFilter>,
        replays: Vec<ReplaySource>,
        limit: usize,
        epoch: u64,
        rx: Vec<tokio::sync::mpsc::Receiver<crate::core::command::OutboundEvent>>,
        /// Events that must still be delivered, and those in the DLQ.
        owed: std::collections::BTreeSet<u64>,
        dead: std::collections::BTreeSet<u64>,
    }

    impl Sim {
        async fn new(dir: &std::path::Path, limit: usize) -> Self {
            let cfg = FsLogConfig { sync_appends: false, ..Default::default() };
            let log = FsLogStore::new(dir.join("x"), cfg).unwrap();
            log.open_exchange("ex", Default::default()).await.unwrap();
            let snap = TopologySnapshot {
                exchanges: vec![ExchangeDef { name: "ex".into(), kind: ExchangeKind::Topic, ..default_exchange_def() }],
                ..Default::default()
            };
            let engine = Self::engine(limit, 1, Default::default());
            let mut s = Self {
                log, stored: vec![], snap, state: Default::default(), engine, filters: vec![], replays: vec![],
                limit, epoch: 1, rx: vec![], owed: Default::default(), dead: Default::default(),
            };
            s.consume();
            s
        }

        fn engine(limit: usize, epoch: u64, state: QueueRecoveredState) -> queue::engine::QueueEngine {
            let cfg = queue::engine::QueueConfig {
                name: "q".into(),
                dead_letter_exchange: None,
                dead_letter_routing_key: None,
                max_retries: 1000,
                ack_timeout: Duration::from_secs(3600),
                dlq_policy: queue::dlq::DlqPolicy::MessageOnly,
                default_prefetch: 100,
                dispatch_mode: queue::engine::DispatchMode::Dynamic,
                resident_limit: limit,
            };
            queue::engine::QueueEngine::new(cfg, FencingTokens::new(epoch), state)
        }

        fn consume(&mut self) {
            let (tx, rx) = tokio::sync::mpsc::channel(1000);
            let spec = ConsumerSpec {
                connection_id: 1, route: 1, consumer_tag: "c".into(), prefetch: 3, exclusive: false, no_ack: false,
                sink: tx, arguments: Default::default(),
            };
            self.engine.add_consumer(self.epoch, spec).unwrap();
            self.rx.push(rx);
        }

        /// Persists, and returns the deliveries: (offset, token).
        fn flush(&mut self) -> Vec<(u64, u64)> {
            let mut out = vec![];
            for f in self.engine.take_effects() {
                match f {
                    queue::engine::Effect::Persist(c) => self.state.apply(&c),
                    queue::engine::Effect::Deliver { delivery, .. } => out.push((delivery.global_offset, delivery.token)),
                    _ => {}
                }
            }
            out
        }

        fn entry(&self, o: u64, replay: u16) -> QueueEntry {
            let mut e = QueueEntry::new("ex", o, self.stored[o as usize - 1].1.as_str(), o);
            e.replay = replay;
            e
        }

        fn matching(&self, from: u64, to: u64, replay: u16) -> Vec<u64> {
            let none = HeaderMap::new();
            (from..=to.min(self.stored.len() as u64))
                .filter(|&o| {
                    let key = &self.stored[o as usize - 1].0;
                    (replay != 0 || self.filters.iter().any(|f| f.matches(o, key, &none)))
                        && queue::replay::owned_by(&self.replays, replay, "ex", o, key, &none)
                })
                .collect()
        }

        async fn publish(&mut self, key: &str, agg: &str) {
            let ev = crate::storage::traits::NewEvent {
                timestamp_ms: 1, aggregate_id: Some(agg.into()), version: None, message_id: None, routing_key: key.into(),
                properties: Default::default(), payload: Default::default(), dead_letter_copy: false,
            };
            let version = self.stored.iter().filter(|s| s.1 == agg).count() as u64 + 1;
            self.log.append("ex", vec![crate::storage::traits::NewEvent { version: Some(version), ..ev }]).await.unwrap();
            self.stored.push((key.into(), agg.into()));
            let o = self.stored.len() as u64;
            if self.filters.iter().any(|f| f.end_offset == u64::MAX && f.matches(o, key, &HeaderMap::new())) {
                self.engine.enqueue(self.entry(o, 0));
                self.owed.insert(o);
            }
        }

        fn unbind(&mut self, key: &str) {
            let head = self.stored.len() as u64;
            self.snap.bindings.retain(|b| b.binding_key != key);
            for f in self.filters.iter_mut().filter(|f| f.binding_key == key && f.end_offset == u64::MAX) {
                f.end_offset = head;
                self.engine.unbound("ex", f, head);
            }
        }

        /// Unbinds `key` if it is bound, and binds it with a replay.
        fn rebind(&mut self, key: &str, from: Option<u64>) {
            self.unbind(key);
            let head = self.stored.len() as u64;
            let start = from.unwrap_or(head + 1);
            let filter = BindingFilter {
                kind: ExchangeKind::Topic, binding_key: key.into(), arguments: Default::default(),
                start_offset: start, end_offset: u64::MAX,
            };
            self.filters.push(filter.clone());
            self.snap.bindings.push(crate::storage::traits::BindingDef {
                exchange: "ex".into(), queue: "q".into(), binding_key: key.into(), arguments: Default::default(), start_offset: start,
            });
            if start > head {
                return;
            }
            let hash = queue::replay::binding_hash("ex", key, &filter.arguments);
            let separate = self.engine.separate_replay("ex", start, head, hash);
            let replay = separate.as_ref().map_or(0, |s| s.0);
            if let Some((_, k)) = separate {
                let filter = BindingFilter { end_offset: head, ..filter.clone() };
                self.replays.push(ReplaySource { key: k, exchange: Arc::from("ex"), to: head, filter });
                assert_eq!(self.replays.len(), replay as usize);
            }
            let id = self.engine.begin_replay("ex", start);
            let all: Vec<u64> = (start..=head)
                .filter(|&o| filter.matches(o, &self.stored[o as usize - 1].0, &HeaderMap::new()))
                .collect();
            for page in all.chunks(3) {
                let entries = page.iter().map(|&o| self.entry(o, replay)).collect();
                self.engine.replay_batch("ex", id, entries, Some(page[page.len() - 1] + 1));
            }
            self.engine.replay_batch("ex", id, vec![], None);
            self.owed.extend(all);
        }

        fn page(&mut self) -> bool {
            let reqs = self.engine.page_requests(tokio::time::Instant::now());
            for r in &reqs {
                let mut found = self.matching(r.from, r.until, r.replay);
                let next = if found.len() >= r.want {
                    found.truncate(r.want);
                    found[r.want - 1] + 1
                } else {
                    r.until + 1
                };
                let entries = found.into_iter().map(|o| self.entry(o, r.replay)).collect();
                self.engine.paged("ex", r.replay, r.from, entries, next);
            }
            !reqs.is_empty()
        }

        /// One turn: up to three deliveries, answered by `answer`.
        fn turn(&mut self, mut answer: impl FnMut(u64) -> u8) -> usize {
            self.engine.dispatch(tokio::time::Instant::now());
            let deliveries = self.flush();
            for &(o, token) in &deliveries {
                println!("  delivered {o}");
                assert!(self.owed.contains(&o), "{o} was already acknowledged, or was never due");
                match answer(o) {
                    0 => assert!(self.engine.nack(token, true)),
                    1 => {
                        assert!(self.engine.nack(token, false));
                        self.owed.remove(&o);
                        self.dead.insert(o);
                    }
                    _ => {
                        assert!(self.engine.ack(token));
                        self.owed.remove(&o);
                    }
                }
            }
            self.page();
            self.flush();
            deliveries.len()
        }

        fn purge(&mut self) {
            self.engine.purge();
            while self.engine.discarding() {
                assert!(self.page());
            }
            self.flush();
            self.owed.clear();
        }

        /// Deletes the exchange and declares it again; `crash` = the broker
        /// stops before the queue hears of it.
        async fn recreate(&mut self, crash: bool) {
            self.log.delete_exchange("ex").await.unwrap();
            self.stored.clear();
            self.owed.clear();
            self.dead.clear();
            self.snap.bindings.clear();
            if crash {
                let def = self.snap.exchanges.remove(0);
                self.crash().await;
                self.snap.exchanges.push(def);
            } else {
                self.engine.forget_exchange("ex");
                self.replays.iter_mut().for_each(|r| r.filter.end_offset = 0);
                self.filters.clear();
                self.flush();
            }
            self.log.open_exchange("ex", Default::default()).await.unwrap();
        }

        /// What a redrive has not delivered yet is still in the DLQ too.
        async fn crash(&mut self) {
            self.flush();
            let q = QueueDef { name: "q".into(), durable: true, exclusive: false, auto_delete: false, arguments: HeaderMap::new() };
            let state = self.state.clone();
            let initial = scan_pending(&self.log, &self.snap, &q, &state, self.limit).await.unwrap();
            self.epoch += 1;
            self.engine = Self::engine(self.limit, self.epoch, state);
            for r in &initial.replays {
                self.engine.restore_replay(r.key.clone(), &r.exchange, r.to);
            }
            for x in &initial.deleted {
                self.engine.forget_exchange(x);
            }
            for p in initial.paged_out {
                self.engine.restore_paged_out(p);
            }
            for e in initial.entries {
                self.engine.enqueue_internal(e);
            }
            self.engine.finish_recovery();
            self.filters = initial.filters.into_values().flatten().collect();
            self.replays = initial.replays;
            self.consume();
            self.flush();
            // A redrive starts over, with all that is in the DLQ by now.
            let draining = |o: &u64| self.state.aggregate_states.contains_key(&self.stored[*o as usize - 1].1);
            let (back, stay) = self.dead.iter().partition(|o| draining(o));
            self.dead = stay;
            self.owed.append(&mut { back });
        }
    }

    /// #103, #104, #106, #135, #136: whatever the queue goes through, each event that is
    /// due is delivered, and none comes back after it was acknowledged.
    #[tokio::test]
    async fn no_event_is_lost_or_repeated_across_replays_and_crashes() {
        let seeds = std::env::var("GUARAMQ_SIM_SEEDS").ok().and_then(|n| n.parse().ok()).unwrap_or(150u64);
        // `GUARAMQ_SIM_FIRST` runs one part of the sequences, or a single one.
        let first = std::env::var("GUARAMQ_SIM_FIRST").ok().and_then(|n| n.parse().ok()).unwrap_or(1u64);
        for seed in first..first + seeds {
            let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut rnd = move |n: u64| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x >> 11) % n
            };
            let d = tempfile::tempdir().unwrap();
            let mut s = Sim::new(d.path(), [0, 2, 4, 8][rnd(4) as usize]).await;
            let mut trace: Vec<String> = vec![];
            if rnd(2) == 0 {
                s.rebind("k1", None);
            }
            for _ in 0..rnd(60) + 10 {
                let op = rnd(20);
                let head = s.stored.len() as u64;
                match op {
                    0..=7 => {
                        let (k, a) = (["k1", "k2"][rnd(2) as usize], ["a", "b", "c"][rnd(3) as usize]);
                        trace.push(format!("publish {} {k} {a}", head + 1));
                        s.publish(k, a).await;
                    }
                    8..=12 => {
                        trace.push("turn".into());
                        s.turn(|_| rnd(8) as u8);
                    }
                    13 | 14 if head > 0 => {
                        let (k, from) = (["k1", "k2"][rnd(2) as usize], rnd(head) + 1);
                        trace.push(format!("replay {k} from {from}"));
                        s.rebind(k, Some(from));
                    }
                    15 if rnd(2) == 0 => {
                        let k = ["k1", "k2"][rnd(2) as usize];
                        trace.push(format!("unbind {k}"));
                        s.unbind(k);
                    }
                    15 => {
                        trace.push("redrive".into());
                        // Aggregates already being redriven are skipped.
                        let busy = |o: &u64| s.state.aggregate_states.contains_key(&s.stored[*o as usize - 1].1);
                        let (stay, back) = s.dead.iter().partition(|o| busy(o));
                        s.dead = stay;
                        s.owed.append(&mut { back });
                        s.engine.redrive(None);
                    }
                    16 if rnd(3) == 0 => {
                        trace.push("purge".into());
                        s.purge();
                    }
                    16 if rnd(3) == 0 => {
                        let crash = rnd(2) == 0;
                        trace.push(format!("recreate, crash {crash}"));
                        s.recreate(crash).await;
                        s.rebind("k1", None);
                        s.rebind("k2", None);
                    }
                    17 if !s.owed.is_empty() => {
                        let o = *s.owed.iter().nth(rnd(s.owed.len() as u64) as usize).unwrap();
                        let agg = s.stored[o as usize - 1].1.clone();
                        trace.push(format!("ack_desc {o}"));
                        let d = queue::AckDesc { aggregate_id: agg, exchange: "ex".into(), offset: o, from_dlq: false };
                        assert!(s.engine.ack_desc(&d), "seed {seed}: {trace:#?}");
                        s.owed.remove(&o);
                    }
                    _ => {
                        trace.push("crash".into());
                        s.engine.maybe_checkpoint(rnd(2) == 0);
                        s.crash().await;
                    }
                }
                s.engine.maybe_checkpoint(rnd(3) == 0);
                s.flush();
                // Shown when the test fails.
                println!("seed {seed}: {} -> owed {:?}, dead {:?}", trace[trace.len() - 1], s.owed, s.dead);
            }
            let mut idle = 0;
            // Turns without a delivery may still be reading past acknowledged events.
            while idle < 60 {
                idle = if s.turn(|_| 9) == 0 { idle + 1 } else { 0 };
            }
            assert!(s.owed.is_empty(), "seed {seed}: never delivered: {:?}", s.owed);
            assert!(s.engine.is_empty(), "seed {seed}: {:?}", s.engine.stats());
            s.engine.maybe_checkpoint(true);
            s.crash().await;
            assert_eq!(s.turn(|_| 9), 0, "seed {seed}");
        }
    }

    async fn start_broker(dir: &std::path::Path) -> Broker {
        Broker::start(
            BrokerSettings::default(),
            Arc::new(FsLogStore::new(dir.join("exchanges"), FsLogConfig::default()).unwrap()),
            Arc::new(FsQueueStateStore::new(dir.join("queues"), 1000).unwrap()),
            Arc::new(FsTopologyStore::new(dir.join("cluster")).unwrap()),
            &LocalCoordinator::open(&dir.join("cluster")).unwrap(),
            DiskGuard::disabled(),
        )
        .await
        .unwrap()
    }

    fn publish_req(exchange: &str, agg: String) -> PublishRequest {
        PublishRequest {
            exchange: exchange.into(),
            routing_key: "k".into(),
            mandatory: false,
            properties: Default::default(),
            payload: bytes::Bytes::from_static(b"x"),
            aggregate_id: Some(agg),
            expected_version: None,
            message_id: None,
            dead_letter_copy_version: None,
        }
    }

    async fn declare_partitioned(b: &Broker, name: &str, partitions: i64) {
        let mut args = HeaderMap::new();
        args.insert("x-partitions".into(), FieldValue::I64(partitions));
        b.handle(CoreCommand::DeclareExchange {
            spec: ExchangeSpec {
                name: name.into(),
                kind: ExchangeKind::Direct,
                durable: true,
                auto_delete: false,
                internal: false,
                arguments: args,
            },
            passive: false,
        })
        .await
        .unwrap();
    }

    /// delete_exchange accepts a partition name ("ord~p0") and removes that one
    /// partition while the logical exchange stays registered with 2 partitions:
    /// every publish whose aggregate hashes to p0 then fails with NotFound.
    #[tokio::test]
    async fn deleting_a_partition_name_keeps_logical_exchange_publishable() {
        let dir = tempfile::tempdir().unwrap();
        let b = start_broker(dir.path()).await;
        declare_partitioned(&b, "ord", 2).await;

        let _ = b
            .handle(CoreCommand::DeleteExchange { name: "ord~p0".into(), if_unused: false })
            .await;

        for i in 0..20 {
            let r = b.publish(publish_req("ord", format!("agg-{i}"))).await;
            assert!(r.is_ok(), "publish of agg-{i} to logical 'ord' failed: {:?}", r.err());
        }
    }

    /// The other entry points that take an exchange name refuse partition
    /// names too: partitions are reached only through their logical exchange.
    #[tokio::test]
    async fn partition_names_are_refused_by_every_exchange_operation() {
        let dir = tempfile::tempdir().unwrap();
        let b = start_broker(dir.path()).await;
        declare_partitioned(&b, "ord", 2).await;
        let refused = |r: Result<(), CoreError>, what: &str| {
            assert!(matches!(r, Err(CoreError::AccessRefused(_))), "{what}: {r:?}");
        };
        refused(b.delete_exchange("ord~p1", false).await, "delete_exchange");
        let mut changes = HeaderMap::new();
        changes.insert("x-retention-ms".into(), FieldValue::I64(1000));
        refused(b.configure_exchange("ord~p1", changes).await.map(|_| ()), "configure_exchange");
        refused(b.bind("q", "ord~p1", "k", HeaderMap::new(), 0).await, "bind");
        refused(b.unbind("q", "ord~p1", "k", HeaderMap::new(), 0).await, "unbind");
        assert_eq!(b.physical_exchanges("ord"), vec!["ord~p0".to_string(), "ord~p1".to_string()]);
        for p in ["ord~p0", "ord~p1"] {
            assert!(b.exchange(p).is_some(), "{p} still running");
        }
    }

    /// A topology missing a partition (older versions, partial restore) is
    /// repaired at boot: the broker never serves a partitioned exchange with
    /// a hole.
    #[tokio::test]
    async fn missing_partition_is_recreated_at_boot() {
        let dir = tempfile::tempdir().unwrap();
        let logical = ExchangeDef {
            name: "ord".into(),
            kind: ExchangeKind::Direct,
            durable: true,
            auto_delete: false,
            internal: false,
            arguments: [("x-partitions".to_string(), FieldValue::I64(3))].into(),
        };
        let mut snap = TopologySnapshot::default();
        snap.exchanges.extend(partition_defs(&logical).into_iter().filter(|p| p.name != "ord~p1"));
        snap.exchanges.push(logical);
        FsTopologyStore::new(dir.path().join("cluster")).unwrap().save(&snap).await.unwrap();

        let b = start_broker(dir.path()).await;
        for i in 0..30 {
            let rx = b.publish(publish_req("ord", format!("agg-{i}"))).await;
            assert!(rx.is_ok(), "agg-{i}: {:?}", rx.err());
            assert!(rx.unwrap().await.unwrap().is_ok(), "agg-{i} not persisted");
        }
        let saved = FsTopologyStore::new(dir.path().join("cluster")).unwrap().load().await.unwrap();
        assert!(saved.exchanges.iter().any(|e| e.name == "ord~p1" && e.internal));
    }

    /// fence() promises every later command fails with NotLeader and that a node
    /// that cannot prove it is the leader does not write. The admin entry point
    /// configure_exchange has no fenced check and rewrites the persisted topology.
    #[tokio::test]
    async fn fenced_broker_refuses_configure_exchange() {
        let dir = tempfile::tempdir().unwrap();
        let b = start_broker(dir.path()).await;
        b.fence();
        assert!(b.is_fenced());

        let mut changes = HeaderMap::new();
        changes.insert("x-retention-ms".into(), FieldValue::I64(1000));
        let res = b.configure_exchange("", changes).await;

        let snap = b.topology().await;
        let def = snap.exchanges.iter().find(|e| e.name.is_empty()).unwrap();
        assert!(
            res.is_err() && !def.arguments.contains_key("x-retention-ms"),
            "fenced broker wrote topology: result={res:?}, args={:?}",
            def.arguments
        );
    }

    /// Same promise for the other writing entry points reachable outside
    /// `handle()` (admin API, redrive, snapshots, transactions, consumer
    /// groups): all refuse with NotLeader and leave the persisted topology
    /// as it was.
    #[tokio::test]
    async fn fenced_broker_refuses_every_write_entry_point() {
        let dir = tempfile::tempdir().unwrap();
        let b = start_broker(dir.path()).await;
        let before = b.inner.topology_store.load().await.unwrap();
        b.fence();
        let not_leader = |r: Result<(), CoreError>, what: &str| {
            assert!(matches!(r, Err(CoreError::NotLeader(_))), "{what}: {r:?}");
        };
        not_leader(b.delete_exchange("", false).await, "delete_exchange");
        not_leader(b.redrive("q", None).await.map(|_| ()), "redrive");
        not_leader(b.accept_data_loss("").await.map(|_| ()), "accept_data_loss");
        not_leader(
            b.save_snapshot(
                "",
                "agg",
                crate::storage::traits::AggregateSnapshot { version: 1, content_type: None, payload: vec![] },
            )
            .await,
            "save_snapshot",
        );
        not_leader(b.commit_tx(TxBatch::default()).await.map(|_| ()), "commit_tx");
        not_leader(b.reset_group("g", "", None, StartAt::First).await, "reset_group");
        not_leader(b.delete_group("g", "").await, "delete_group");
        assert!(b.apply_retention().await.is_empty());
        assert_eq!(b.inner.topology_store.load().await.unwrap(), before, "persisted topology unchanged");
    }

    #[test]
    fn partition_names_and_hashing() {
        assert_eq!(partition_name("pedidos.log", 3), "pedidos.log~p3");
        assert_eq!(logical_name("pedidos.log~p3"), "pedidos.log");
        assert_eq!(logical_name("pedidos.log"), "pedidos.log");
        assert_eq!(logical_name("a~pb"), "a~pb");
        assert_eq!(logical_name("a~p"), "a~p");
        let p = partition_of("pedido-101", 8);
        assert!(p < 8);
        assert_eq!(p, partition_of("pedido-101", 8), "stable");
        let used: std::collections::HashSet<_> = (0..200)
            .map(|i| partition_of(&format!("agg-{i}"), 8))
            .collect();
        assert_eq!(used.len(), 8, "keys spread over all partitions");
    }
}
