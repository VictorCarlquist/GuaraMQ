//! Logical, incremental backup and point-in-time restore.
//!
//! A backup is a directory written only through the storage traits, so it
//! works for every connector (fs_log, embedded_kv, postgres, Raft replicas)
//! and restores into any of them:
//!
//! ```text
//! <dir>/manifest.json                    exchanges, offset ranges, chunk list
//! <dir>/state-<gen>.bin                  topology + queue states (postcard)
//! <dir>/events/<hex name>/<first>-<last>-g<gen>.zst   postcard(Vec<StoredEvent>), zstd
//! ```
//!
//! - **Incremental**: exchange logs are immutable, so a new run against the
//!   same directory only exports offsets above the previous head. The
//!   previous tail event is fingerprinted: if the exchange was recreated
//!   (different history at the same offsets) or retention deleted past the
//!   backup's end, that exchange is exported again in full.
//! - **Crash-safe**: chunks and state files carry the run's generation in
//!   their names and are written before `manifest.json` is atomically
//!   replaced; unreferenced files are removed only afterwards. An
//!   interrupted run leaves the previous backup intact.
//! - **Consistent**: queue states are read before the exchange heads, so no
//!   ack cursor points past the exported events.
//! - **Retention-aware**: a backup may hold more history than the live log
//!   (chunks below the live log start are kept). Versions of the aggregates
//!   below the backup's first offset (`retired`) are stored, so a restored
//!   log never reuses a version.
//! - **Point-in-time restore** (`until_ms`): each log is restored up to its
//!   last event with `timestamp <= until_ms` (a prefix — the log is never
//!   holed); queue cursors, retries, DLQ pointers, checkpoints and binding
//!   start offsets are clamped to the restored heads.
//! - **Resumable restore**: the topology is saved last; rerunning an
//!   interrupted restore continues each log from its current head.
//!
//! Aggregate snapshots (`save_snapshot`) are a cache rebuilt from events
//! and are not part of the backup.

use crate::queue::replay::{ReplayKey, UnboundKey};
use crate::core::broker::{exchange_options, partition_count};
use crate::storage::traits::{
    EventLogStore, NewEvent, QueueRecoveredState, QueueStateStore, StorageError, StoredEvent,
    TopologySnapshot, TopologyStore,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const FORMAT: u32 = 1;
const MANIFEST: &str = "manifest.json";
const READ_PAGE: usize = 1024;
const CHUNK_EVENTS: usize = 8192;
const CHUNK_RAW_BYTES: usize = 8 << 20;
const APPEND_EVENTS: usize = 512;
const APPEND_BYTES: usize = 4 << 20;
const ZSTD_LEVEL: i32 = 3;

/// The stores a backup reads from / a restore writes into.
#[derive(Clone)]
pub struct Stores {
    pub events: Arc<dyn EventLogStore>,
    pub queues: Arc<dyn QueueStateStore>,
    pub topology: Arc<dyn TopologyStore>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Chunk {
    pub file: String,
    pub first: u64,
    pub last: u64,
    pub events: u64,
    pub min_ts: u64,
    pub max_ts: u64,
    pub bytes: u64,
    pub crc32: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ExchangeBackup {
    /// Physical exchange (a partition of a partitioned exchange included).
    pub name: String,
    /// First offset held by the backup.
    pub start: u64,
    /// Last offset held by the backup (`start - 1` when empty).
    pub head: u64,
    /// Aggregate versions below `start`.
    pub retired: Vec<(String, u64)>,
    pub chunks: Vec<Chunk>,
    /// CRC of the event at `head` (detects a recreated exchange).
    pub tail_crc: Option<u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Manifest {
    pub format: u32,
    pub generation: u64,
    pub created_ms: u64,
    pub node: String,
    pub state_file: String,
    pub exchanges: Vec<ExchangeBackup>,
    /// Multi-Raft group this backup came from (`None` = single group).
    #[serde(default)]
    pub group: Option<u32>,
    /// Number of groups of that cluster (placement depends on it).
    #[serde(default)]
    pub groups: Option<u32>,
}

#[derive(Serialize, Deserialize)]
struct State {
    topology: TopologySnapshot,
    queues: Vec<(String, QueueRecoveredState)>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct BackupReport {
    pub dir: String,
    pub generation: u64,
    pub exchanges: usize,
    pub queues: usize,
    pub events_total: u64,
    pub events_new: u64,
    pub chunks_new: usize,
    pub chunks_reused: usize,
    pub bytes_new: u64,
    /// Exchanges exported from scratch although a previous backup existed.
    pub full_exports: Vec<String>,
    pub duration_ms: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RestoreReport {
    pub generation: u64,
    pub exchanges: usize,
    pub queues: usize,
    pub events_restored: u64,
    /// `(exchange, restored head)`.
    pub heads: Vec<(String, u64)>,
    pub until_ms: Option<u64>,
    pub duration_ms: u64,
}

fn err<E: std::fmt::Display>(ctx: &str) -> impl FnOnce(E) -> String + '_ {
    move |e| format!("{ctx}: {e}")
}

fn hex(name: &str) -> String {
    name.bytes().map(|b| format!("{b:02x}")).collect()
}

fn write_atomic(dir: &Path, name: &str, bytes: &[u8]) -> Result<(), String> {
    use std::io::Write;
    let path = dir.join(name);
    let tmp = dir.join(format!(".{name}.tmp"));
    let mut f = std::fs::File::create(&tmp).map_err(err(&tmp.display().to_string()))?;
    f.write_all(bytes).map_err(err(&tmp.display().to_string()))?;
    f.sync_all().map_err(err(&tmp.display().to_string()))?;
    std::fs::rename(&tmp, &path).map_err(err(&path.display().to_string()))?;
    if let Ok(d) = std::fs::File::open(dir) {
        let _ = d.sync_all();
    }
    Ok(())
}

fn event_crc(e: &StoredEvent) -> u32 {
    crc32fast::hash(&postcard::to_stdvec(e).unwrap_or_default())
}

pub fn read_manifest(dir: &Path) -> Result<Option<Manifest>, String> {
    match std::fs::read(dir.join(MANIFEST)) {
        Ok(b) => {
            let m: Manifest = serde_json::from_slice(&b).map_err(err("manifest.json"))?;
            if m.format != FORMAT {
                return Err(format!("manifest.json: formato {} não suportado (esperado {FORMAT})", m.format));
            }
            Ok(Some(m))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("manifest.json: {e}")),
    }
}

fn read_chunk(dir: &Path, c: &Chunk) -> Result<Vec<StoredEvent>, String> {
    let path = dir.join(&c.file);
    let bytes = std::fs::read(&path).map_err(err(&c.file))?;
    if crc32fast::hash(&bytes) != c.crc32 {
        return Err(format!("{}: checksum inválido (arquivo corrompido)", c.file));
    }
    let raw = zstd::decode_all(&bytes[..]).map_err(err(&c.file))?;
    let evs: Vec<StoredEvent> = postcard::from_bytes(&raw).map_err(err(&c.file))?;
    if evs.first().map(|e| e.global_offset) != Some(c.first)
        || evs.last().map(|e| e.global_offset) != Some(c.last)
        || evs.len() as u64 != c.events
    {
        return Err(format!("{}: conteúdo não corresponde ao manifesto", c.file));
    }
    Ok(evs)
}

/// One backup at a time per process (live endpoint + offline CLI never
/// share a directory concurrently).
static RUNNING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Writes (or incrementally updates) the backup in `dir`.
/// `group` = `(group id, number of groups)` of a Multi-Raft cluster.
pub async fn backup(stores: &Stores, dir: &Path, node: &str, group: Option<(u32, u32)>) -> Result<BackupReport, String> {
    let _guard = RUNNING.lock().await;
    let t0 = std::time::Instant::now();
    std::fs::create_dir_all(dir.join("events")).map_err(err(&dir.display().to_string()))?;
    let prev = read_manifest(dir)?;
    if let Some(p) = &prev
        && (p.group, p.groups) != (group.map(|g| g.0), group.map(|g| g.1))
    {
        return Err(format!(
            "{} contém o backup de outro cluster (grupo {:?} de {:?}); use outro nome",
            dir.display(),
            p.group,
            p.groups
        ));
    }
    let generation = prev.as_ref().map(|m| m.generation + 1).unwrap_or(1);
    let prev_ex: HashMap<String, ExchangeBackup> = prev
        .map(|m| m.exchanges.into_iter().map(|e| (e.name.clone(), e)).collect())
        .unwrap_or_default();

    // Queue states before heads: every cursor is <= the exported head.
    let topology = stores.topology.load().await.map_err(err("topology"))?;
    let mut queues = Vec::new();
    for q in &topology.queues {
        let st = stores.queues.load_recovered_state(&q.name).await.map_err(err(&q.name))?;
        queues.push((q.name.clone(), st));
    }

    let mut report = BackupReport {
        dir: dir.display().to_string(),
        generation,
        queues: queues.len(),
        ..Default::default()
    };
    let mut out = Vec::new();
    for def in topology.exchanges.iter().filter(|d| partition_count(d) == 1) {
        let name = &def.name;
        let head = match stores.events.latest_global_offset(name).await {
            Ok(h) => h,
            Err(StorageError::ExchangeNotFound(_)) => continue,
            Err(e) => return Err(format!("{name}: {e}")),
        };
        let ex = backup_exchange(stores, dir, name, head, prev_ex.get(name), generation, &mut report).await?;
        report.events_total += ex.chunks.iter().map(|c| c.events).sum::<u64>();
        out.push(ex);
    }
    report.exchanges = out.len();

    let state_file = format!("state-{generation}.bin");
    let state = postcard::to_stdvec(&State { topology, queues }).map_err(err("state"))?;
    write_atomic(dir, &state_file, &state)?;
    let manifest = Manifest {
        format: FORMAT,
        generation,
        created_ms: crate::storage::traits::now_ms(),
        node: node.to_string(),
        state_file,
        exchanges: out,
        group: group.map(|g| g.0),
        groups: group.map(|g| g.1),
    };
    write_atomic(dir, MANIFEST, &serde_json::to_vec_pretty(&manifest).map_err(err("manifest"))?)?;
    collect_garbage(dir, &manifest);
    report.duration_ms = t0.elapsed().as_millis() as u64;
    tracing::info!(
        dir = %dir.display(), generation, exchanges = report.exchanges, events_new = report.events_new,
        chunks_new = report.chunks_new, chunks_reused = report.chunks_reused, "backup concluído"
    );
    Ok(report)
}

/// Removes chunks and state files the current manifest no longer references.
fn collect_garbage(dir: &Path, m: &Manifest) {
    let keep: HashSet<PathBuf> = m
        .exchanges
        .iter()
        .flat_map(|e| e.chunks.iter().map(|c| dir.join(&c.file)))
        .collect();
    if let Ok(rd) = std::fs::read_dir(dir.join("events")) {
        for sub in rd.flatten() {
            let Ok(files) = std::fs::read_dir(sub.path()) else { continue };
            for f in files.flatten() {
                if !keep.contains(&f.path()) {
                    let _ = std::fs::remove_file(f.path());
                }
            }
            let _ = std::fs::remove_dir(sub.path()); // only succeeds when empty
        }
    }
    if let Ok(rd) = std::fs::read_dir(dir) {
        for f in rd.flatten() {
            let n = f.file_name().to_string_lossy().to_string();
            if n.starts_with("state-") && n.ends_with(".bin") && n != m.state_file {
                let _ = std::fs::remove_file(f.path());
            }
        }
    }
}

/// Decides what can be reused from the previous backup of `name`.
async fn reusable(
    events: &dyn EventLogStore,
    name: &str,
    head: u64,
    start: u64,
    prev: Option<&ExchangeBackup>,
) -> Result<Option<ExchangeBackup>, String> {
    let Some(p) = prev else { return Ok(None) };
    if p.head < p.start || p.tail_crc.is_none() {
        return Ok(None);
    }
    if head < p.head {
        tracing::warn!(exchange = name, "backup: log menor que o backup anterior (exchange recriada); exportação completa");
        return Ok(None);
    }
    if p.head + 1 < start {
        tracing::warn!(exchange = name, "backup: a retenção apagou eventos após o backup anterior; exportação completa");
        return Ok(None);
    }
    if p.head >= start {
        let tail = events.read_from(name, p.head, 1).await.map_err(err(name))?;
        if tail.first().map(|e| (e.global_offset, event_crc(e))) != Some((p.head, p.tail_crc.unwrap())) {
            tracing::warn!(exchange = name, "backup: histórico diferente do backup anterior (exchange recriada); exportação completa");
            return Ok(None);
        }
    }
    // p.head + 1 == start: the previous backup ends exactly where the live
    // log begins — contiguous, nothing to verify.
    Ok(Some(p.clone()))
}

async fn backup_exchange(
    stores: &Stores,
    dir: &Path,
    name: &str,
    head: u64,
    prev: Option<&ExchangeBackup>,
    generation: u64,
    report: &mut BackupReport,
) -> Result<ExchangeBackup, String> {
    let ev = &*stores.events;
    let sub = format!("events/{}", hex(name));
    std::fs::create_dir_all(dir.join(&sub)).map_err(err(&sub))?;
    // Retention may advance the log start while we read: restart then.
    'attempt: for _ in 0..5 {
        let start = ev.log_start(name).await.map_err(err(name))?;
        let mut cur = match reusable(ev, name, head, start, prev).await? {
            Some(p) => p,
            None => {
                if prev.is_some_and(|p| p.head >= p.start) {
                    report.full_exports.push(name.to_string());
                }
                let retired = if start > 1 { ev.retired_versions(name).await.map_err(err(name))? } else { vec![] };
                ExchangeBackup {
                    name: name.to_string(),
                    start,
                    head: start - 1,
                    retired,
                    chunks: vec![],
                    tail_crc: None,
                }
            }
        };
        let full = cur.chunks.is_empty();
        let reused = cur.chunks.len();
        // A retired version read slightly after the start may already cover
        // events we export: cap each floor below the aggregate's first
        // exported version.
        let mut floors: HashMap<String, u64> = if full { cur.retired.iter().cloned().collect() } else { HashMap::new() };
        let mut seen: HashSet<String> = HashSet::new();
        let mut buf: Vec<StoredEvent> = Vec::new();
        let mut buf_bytes = 0usize;
        let mut next = cur.head + 1;
        let mut tail = None;
        while next <= head {
            let page = ev.read_from(name, next, READ_PAGE).await.map_err(err(name))?;
            match page.first() {
                Some(e) if e.global_offset == next => {}
                Some(e) if full && cur.chunks.is_empty() && buf.is_empty() && e.global_offset > next => {
                    continue 'attempt; // retention raced the start of a full export
                }
                Some(e) => return Err(format!("{name}: esperado offset {next}, lido {}", e.global_offset)),
                // The same race, with nothing left in the log.
                None if full && cur.chunks.is_empty() && buf.is_empty()
                    && ev.log_start(name).await.map_err(err(name))? > next =>
                {
                    continue 'attempt;
                }
                None => return Err(format!("{name}: offset {next} ausente (head {head})")),
            }
            for e in page.into_iter().take_while(|e| e.global_offset <= head) {
                if e.global_offset != next {
                    return Err(format!("{name}: buraco no log em {next}"));
                }
                if full && !e.dead_letter_copy
                    && let (Some(a), Some(v)) = (&e.aggregate_id, e.version)
                    && seen.insert(a.clone())
                    && let Some(f) = floors.get_mut(a)
                    && *f >= v
                {
                    *f = v - 1;
                }
                next += 1;
                buf_bytes += e.payload.len() + 128;
                tail = Some(event_crc(&e));
                buf.push(e);
                if buf.len() >= CHUNK_EVENTS || buf_bytes >= CHUNK_RAW_BYTES {
                    cur.chunks.push(write_chunk(dir, &sub, &std::mem::take(&mut buf), generation, report)?);
                    buf_bytes = 0;
                }
            }
        }
        if !buf.is_empty() {
            cur.chunks.push(write_chunk(dir, &sub, &buf, generation, report)?);
        }
        if full {
            let mut r: Vec<(String, u64)> = floors.into_iter().filter(|(_, v)| *v > 0).collect();
            r.sort();
            cur.retired = r;
        }
        if next - 1 > cur.head {
            cur.head = next - 1;
            cur.tail_crc = tail;
        }
        report.chunks_reused += reused;
        return Ok(cur);
    }
    Err(format!("{name}: a retenção avançou o início do log durante o backup repetidamente"))
}

fn write_chunk(
    dir: &Path,
    sub: &str,
    evs: &[StoredEvent],
    generation: u64,
    report: &mut BackupReport,
) -> Result<Chunk, String> {
    let (first, last) = (evs[0].global_offset, evs[evs.len() - 1].global_offset);
    let raw = postcard::to_stdvec(evs).map_err(err("chunk"))?;
    let bytes = zstd::encode_all(&raw[..], ZSTD_LEVEL).map_err(err("chunk"))?;
    let file = format!("{sub}/{first:020}-{last:020}-g{generation}.zst");
    let (d, n) = file.rsplit_once('/').unwrap();
    write_atomic(&dir.join(d), n, &bytes)?;
    report.chunks_new += 1;
    report.events_new += evs.len() as u64;
    report.bytes_new += bytes.len() as u64;
    Ok(Chunk {
        file,
        first,
        last,
        events: evs.len() as u64,
        min_ts: evs.iter().map(|e| e.timestamp_ms).min().unwrap_or(0),
        max_ts: evs.iter().map(|e| e.timestamp_ms).max().unwrap_or(0),
        bytes: bytes.len() as u64,
        crc32: crc32fast::hash(&bytes),
    })
}

fn to_new(e: StoredEvent) -> NewEvent {
    NewEvent {
        timestamp_ms: e.timestamp_ms,
        aggregate_id: e.aggregate_id,
        version: e.version,
        message_id: e.message_id,
        routing_key: e.routing_key,
        properties: e.properties,
        payload: e.payload,
        dead_letter_copy: e.dead_letter_copy,
    }
}

/// Ends the replays at the restored heads: the events that will be appended
/// past them were not replayed.
fn clamp_replays(st: &mut QueueRecoveredState, heads: &HashMap<String, u64>) {
    let clamp = |name: String| -> Option<String> {
        if let Some(mut k) = UnboundKey::parse(&name) {
            k.to = k.to.min(heads.get(&k.exchange).copied()?);
            return (k.from <= k.to).then(|| k.to_string());
        }
        let Some(mut k) = ReplayKey::parse(&name) else { return Some(name) };
        let head = heads.get(&k.exchange).copied()?;
        if k.is_restart() {
            return Some(name);
        }
        k.to = k.to.min(head);
        (k.from <= k.to).then(|| k.to_string())
    };
    st.ack_cursors =
        std::mem::take(&mut st.ack_cursors).into_iter().filter_map(|((x, a), o)| Some(((clamp(x)?, a), o))).collect();
    st.checkpoints = std::mem::take(&mut st.checkpoints).into_iter().filter_map(|(x, o)| Some((clamp(x)?, o))).collect();
}

/// Clamps a queue state to the restored heads (point-in-time restore):
/// nothing may reference an offset that no longer exists, or new events
/// appended at those offsets would be skipped.
fn clamp_state(mut st: QueueRecoveredState, heads: &HashMap<String, u64>) -> QueueRecoveredState {
    clamp_replays(&mut st, heads);
    let head = |ex: &str| match crate::queue::replay::reserved(ex) {
        Some((_, x)) => heads.get(&x).copied(),
        None => heads.get(ex).copied(),
    };
    st.ack_cursors = st
        .ack_cursors
        .into_iter()
        .filter_map(|((ex, agg), off)| {
            let h = head(&ex)?;
            if crate::queue::is_lane_key(&agg) {
                // One entry per message: drop the ones past the head.
                (off <= h).then_some(((ex, agg), off))
            } else {
                // Acks are in order per aggregate: a cursor past the head
                // means every restored event of the aggregate was acked.
                Some(((ex, agg), off.min(h)))
            }
        })
        .collect();
    st.retries.retain(|(ex, off), _| head(ex).is_some_and(|h| *off <= h));
    for list in st.dlq_entries.values_mut() {
        list.retain(|e| head(&e.exchange).is_some_and(|h| e.offset <= h));
    }
    st.dlq_entries.retain(|_, l| !l.is_empty());
    st.checkpoints = st
        .checkpoints
        .into_iter()
        .filter_map(|(ex, cp)| head(&ex).map(|h| (ex, cp.min(h + 1))))
        .collect();
    st
}

#[derive(Clone, Debug, Default)]
pub struct RestoreOptions {
    /// Point in time: keep events with `timestamp_ms <= until_ms`.
    pub until_ms: Option<u64>,
}

/// Restores the backup in `dir` into empty stores (or resumes an
/// interrupted restore into the same stores).
pub async fn restore(stores: &Stores, dir: &Path, opts: &RestoreOptions) -> Result<RestoreReport, String> {
    let t0 = std::time::Instant::now();
    let m = read_manifest(dir)?.ok_or_else(|| format!("{}: manifest.json não encontrado", dir.display()))?;
    let state: State = postcard::from_bytes(
        &std::fs::read(dir.join(&m.state_file)).map_err(err(&m.state_file))?,
    )
    .map_err(err(&m.state_file))?;
    let current = stores.topology.load().await.map_err(err("topology"))?;
    if !current.exchanges.is_empty() || !current.queues.is_empty() {
        return Err("o destino já tem topologia (exchanges/filas): restaure em um diretório de dados vazio".into());
    }
    let mut report = RestoreReport {
        generation: m.generation,
        until_ms: opts.until_ms,
        ..Default::default()
    };
    let by_name: HashMap<&str, &ExchangeBackup> = m.exchanges.iter().map(|e| (e.name.as_str(), e)).collect();
    let mut heads: HashMap<String, u64> = HashMap::new();
    for def in state.topology.exchanges.iter().filter(|d| partition_count(d) == 1) {
        let ev = &*stores.events;
        ev.open_exchange(&def.name, exchange_options(def)).await.map_err(err(&def.name))?;
        let Some(b) = by_name.get(def.name.as_str()) else {
            heads.insert(def.name.clone(), ev.latest_global_offset(&def.name).await.map_err(err(&def.name))?);
            continue;
        };
        let restored = restore_exchange(ev, dir, b, opts.until_ms).await?;
        report.events_restored += restored.1;
        heads.insert(def.name.clone(), restored.0);
        report.heads.push((def.name.clone(), restored.0));
    }
    report.exchanges = report.heads.len();

    for (name, st) in state.queues {
        if !state.topology.queues.iter().any(|q| q.name == name) {
            continue;
        }
        let changes = clamp_state(st, &heads).into_changes();
        if !changes.is_empty() {
            stores.queues.apply(&name, changes).await.map_err(err(&name))?;
        }
        report.queues += 1;
    }

    // Topology last: its presence marks the restore as complete.
    let mut topology = state.topology;
    for b in &mut topology.bindings {
        if let Some(h) = heads.get(&b.exchange) {
            b.start_offset = b.start_offset.min(h + 1);
        } else {
            // Binding of a partitioned exchange: clamp to every partition.
            let parts: Vec<u64> = heads
                .iter()
                .filter(|(k, _)| crate::core::broker::logical_name(k) == b.exchange && k.as_str() != b.exchange)
                .map(|(_, h)| h + 1)
                .collect();
            if let Some(min) = parts.into_iter().min() {
                b.start_offset = b.start_offset.min(min);
            }
        }
    }
    stores.topology.save(&topology).await.map_err(err("topology"))?;
    report.duration_ms = t0.elapsed().as_millis() as u64;
    tracing::info!(
        dir = %dir.display(), generation = m.generation, exchanges = report.exchanges,
        events = report.events_restored, until_ms = ?opts.until_ms, "restore concluído"
    );
    Ok(report)
}

/// Startup restore: restores `dir` only when the stores hold no topology
/// (fresh broker or cluster). A restore interrupted by a crash left no
/// topology, so the next start resumes it; existing data is never touched.
/// `group` = `(group id, number of groups)` expected by a Multi-Raft group.
pub async fn restore_if_empty(
    stores: &Stores,
    dir: &Path,
    opts: &RestoreOptions,
    group: Option<(u32, u32)>,
) -> Result<Option<RestoreReport>, String> {
    let topo = stores.topology.load().await.map_err(err("topology"))?;
    if !topo.exchanges.is_empty() || !topo.queues.is_empty() {
        tracing::info!(dir = %dir.display(), "restore ignorado: já existe topologia (dados existentes nunca são sobrescritos)");
        return Ok(None);
    }
    let m = read_manifest(dir)?.ok_or_else(|| format!("{}: manifest.json não encontrado", dir.display()))?;
    if (m.group, m.groups) != (group.map(|g| g.0), group.map(|g| g.1)) {
        return Err(format!(
            "{}: backup do grupo {:?} de {:?}, mas este destino é o grupo {:?} de {:?} (a quantidade de grupos deve ser a mesma)",
            dir.display(),
            m.group,
            m.groups,
            group.map(|g| g.0),
            group.map(|g| g.1)
        ));
    }
    restore(stores, dir, opts).await.map(Some)
}

/// Returns `(restored head, events appended)`.
async fn restore_exchange(
    ev: &dyn EventLogStore,
    dir: &Path,
    b: &ExchangeBackup,
    until_ms: Option<u64>,
) -> Result<(u64, u64), String> {
    let name = b.name.as_str();
    let mut local = ev.latest_global_offset(name).await.map_err(err(name))?;
    if local == 0 && b.start > 1 {
        // Floors first: a crash before the reset just redoes both.
        ev.seed_versions(name, &b.retired).await.map_err(err(name))?;
        ev.reset_log(name, b.start).await.map_err(err(name))?;
        local = b.start - 1;
    }
    if local + 1 < b.start {
        return Err(format!("{name}: o destino termina em {local}, o backup começa em {}", b.start));
    }
    let mut batch: Vec<NewEvent> = Vec::new();
    let mut batch_bytes = 0usize;
    let mut expected = local + 1;
    let mut stop = false;
    'chunks: for c in &b.chunks {
        if c.last <= local {
            continue;
        }
        if until_ms.is_some_and(|u| c.min_ts > u) {
            // Prefix semantics: nothing at or after a chunk entirely past
            // the cut is restored.
            break;
        }
        for e in read_chunk(dir, c)? {
            if e.global_offset <= local {
                continue;
            }
            if until_ms.is_some_and(|u| e.timestamp_ms > u) {
                stop = true;
                break;
            }
            if e.global_offset != expected + batch.len() as u64 {
                return Err(format!("{name}: backup sem o offset {}", expected + batch.len() as u64));
            }
            batch_bytes += e.payload.len() + 128;
            batch.push(to_new(e));
            if batch.len() >= APPEND_EVENTS || batch_bytes >= APPEND_BYTES {
                expected = flush(ev, name, &mut batch, expected).await?;
                batch_bytes = 0;
            }
        }
        if stop {
            break 'chunks;
        }
    }
    expected = flush(ev, name, &mut batch, expected).await?;
    Ok((expected - 1, expected - 1 - local))
}

/// Appends `batch` and checks the offsets match the original ones.
async fn flush(ev: &dyn EventLogStore, name: &str, batch: &mut Vec<NewEvent>, expected: u64) -> Result<u64, String> {
    if batch.is_empty() {
        return Ok(expected);
    }
    let n = batch.len() as u64;
    let r = ev.append(name, std::mem::take(batch)).await.map_err(err(name))?;
    if r.first().map(|r| r.global_offset) != Some(expected) {
        return Err(format!(
            "{name}: offsets divergentes no restore (esperado {expected}, recebido {:?})",
            r.first().map(|r| r.global_offset)
        ));
    }
    Ok(expected + n)
}

/// Summary of the backups under `root` (one sub-directory per backup).
pub fn list(root: &Path) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    let Ok(rd) = std::fs::read_dir(root) else { return out };
    let mut dirs: Vec<_> = rd.flatten().filter(|d| d.path().is_dir()).collect();
    dirs.sort_by_key(|d| d.file_name());
    for d in dirs {
        let name = d.file_name().to_string_lossy().to_string();
        match read_manifest(&d.path()) {
            Ok(Some(m)) => out.push(summary_json(&name, &m)),
            Ok(None) => {
                // Multi-Raft: one sub-directory per group.
                let mut groups = Vec::new();
                if let Ok(gs) = std::fs::read_dir(d.path()) {
                    let mut gs: Vec<_> = gs.flatten().collect();
                    gs.sort_by_key(|g| g.file_name());
                    for g in gs {
                        if let Ok(Some(m)) = read_manifest(&g.path()) {
                            groups.push(summary_json(&g.file_name().to_string_lossy(), &m));
                        }
                    }
                }
                if !groups.is_empty() {
                    out.push(serde_json::json!({"name": name, "groups": groups}));
                }
            }
            Err(e) => out.push(serde_json::json!({"name": name, "error": e})),
        }
    }
    out
}

fn summary_json(name: &str, m: &Manifest) -> serde_json::Value {
    let events: u64 = m.exchanges.iter().flat_map(|e| &e.chunks).map(|c| c.events).sum();
    let bytes: u64 = m.exchanges.iter().flat_map(|e| &e.chunks).map(|c| c.bytes).sum();
    let ts: Vec<u64> = m.exchanges.iter().flat_map(|e| &e.chunks).flat_map(|c| [c.min_ts, c.max_ts]).collect();
    serde_json::json!({
        "name": name,
        "generation": m.generation,
        "created_ms": m.created_ms,
        "node": m.node,
        "group": m.group,
        "exchanges": m.exchanges.len(),
        "events": events,
        "bytes": bytes,
        "oldest_event_ms": ts.iter().min(),
        "newest_event_ms": ts.iter().max(),
    })
}

/// A backup name usable as a single directory component.
pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('.')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::command::ExchangeKind;
    use crate::storage::connectors::embedded_kv::{KvDb, KvEventLog, KvQueueState, KvTopology};
    use crate::storage::connectors::fs_log::conformance::ev;
    use crate::storage::connectors::fs_log::{FsLogConfig, FsLogStore, FsQueueStateStore, FsTopologyStore};
    use crate::storage::traits::{BindingDef, ExchangeDef, ExchangeStorageOptions, QueueDef, QueueStateChange};

    fn fs_stores(dir: &Path) -> Stores {
        Stores {
            events: Arc::new(FsLogStore::new(dir.join("exchanges"), FsLogConfig::default()).unwrap()),
            queues: Arc::new(FsQueueStateStore::new(dir.join("queues"), 1000).unwrap()),
            topology: Arc::new(FsTopologyStore::new(dir.join("cluster")).unwrap()),
        }
    }

    fn kv_stores(dir: &Path) -> Stores {
        let kv = KvDb::open(&dir.join("kv")).unwrap();
        Stores {
            events: Arc::new(KvEventLog::new(kv.clone())),
            queues: Arc::new(KvQueueState::new(kv.clone())),
            topology: Arc::new(KvTopology::new(kv)),
        }
    }

    fn topology(start_offset: u64) -> TopologySnapshot {
        TopologySnapshot {
            exchanges: vec![ExchangeDef {
                name: "orders".into(),
                kind: ExchangeKind::Direct,
                durable: true,
                auto_delete: false,
                internal: false,
                arguments: Default::default(),
            }],
            queues: vec![QueueDef {
                name: "q".into(),
                durable: true,
                exclusive: false,
                auto_delete: false,
                arguments: Default::default(),
            }],
            bindings: vec![BindingDef {
                exchange: "orders".into(),
                queue: "q".into(),
                binding_key: "k".into(),
                arguments: Default::default(),
                start_offset,
            }],
        }
    }

    /// `n` events over 7 aggregates, timestamps `ts0 + offset index`.
    async fn publish(s: &Stores, n: u64, ts0: u64) {
        let mut batch = Vec::new();
        for i in 0..n {
            let agg = format!("a{}", i % 7);
            let v = s.events.latest_version("orders", &agg).await.unwrap().unwrap_or(0)
                + batch.iter().filter(|e: &&NewEvent| e.aggregate_id.as_deref() == Some(agg.as_str())).count() as u64
                + 1;
            let mut e = ev(&agg, v, "k");
            e.timestamp_ms = ts0 + i;
            batch.push(e);
            if batch.len() == 500 {
                s.events.append("orders", std::mem::take(&mut batch)).await.unwrap();
            }
        }
        if !batch.is_empty() {
            s.events.append("orders", batch).await.unwrap();
        }
    }

    async fn setup(s: &Stores, n: u64) {
        s.topology.save(&topology(1)).await.unwrap();
        s.events.open_exchange("orders", ExchangeStorageOptions::default()).await.unwrap();
        publish(s, n, 1_000_000).await;
        s.queues
            .apply(
                "q",
                vec![
                    QueueStateChange::Ack { exchange: "orders".into(), aggregate_id: "a1".into(), offset: 9 },
                    QueueStateChange::Retry { exchange: "orders".into(), offset: 3, count: 2 },
                    QueueStateChange::Checkpoint { exchange: "orders".into(), offset: 5 },
                ],
            )
            .await
            .unwrap();
    }

    async fn all(s: &Stores) -> Vec<StoredEvent> {
        let mut out = Vec::new();
        let mut from = 1;
        loop {
            let page = s.events.read_from("orders", from, 4096).await.unwrap();
            let Some(last) = page.last() else { break };
            from = last.global_offset + 1;
            out.extend(page);
        }
        out
    }

    #[test]
    fn a_restored_replay_ends_at_the_restored_head() {
        let key = |from, to| ReplayKey { id: 1, from, to, binding: 7, exchange: "ex".into() }.to_string();
        let mut st = QueueRecoveredState::default();
        st.checkpoints.insert(key(3, 50), 45);
        st.checkpoints.insert(key(30, 50), 30);
        st.ack_cursors.insert((key(3, 50), "a".into()), 48);
        let st = clamp_state(st, &HashMap::from([("ex".to_string(), 20)]));
        assert_eq!(st.checkpoints.keys().collect::<Vec<_>>(), vec![&key(3, 20)]);
        // So does a removed binding.
        let unbound = |to| {
            let k = UnboundKey {
                id: 2, from: 5, to, binding_key: "k".into(), arguments: Default::default(), exchange: "ex".into(),
            };
            k.to_string()
        };
        let mut other = QueueRecoveredState::default();
        other.checkpoints.insert(unbound(50), 1);
        let other = clamp_state(other, &HashMap::from([("ex".to_string(), 20)]));
        assert_eq!(other.checkpoints, HashMap::from([(unbound(20), 1)]));
        assert!(st.checkpoints[&key(3, 20)] <= 21);
        assert!(st.ack_cursors.iter().all(|((x, _), o)| *x == key(3, 20) && *o <= 20));
    }

    #[tokio::test]
    async fn full_then_incremental_backup_restores_identically() {
        let (src, bk, dst, dst2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let s = fs_stores(src.path());
        setup(&s, 20_000).await;
        let r1 = backup(&s, bk.path(), "n1", None).await.unwrap();
        assert_eq!((r1.generation, r1.events_new, r1.events_total), (1, 20_000, 20_000));
        assert!(r1.chunks_new >= 3, "split into chunks: {r1:?}");

        publish(&s, 100, crate::storage::traits::now_ms()).await;
        let r2 = backup(&s, bk.path(), "n1", None).await.unwrap();
        assert_eq!((r2.generation, r2.events_new, r2.events_total), (2, 100, 20_100));
        assert_eq!(r2.chunks_reused, r1.chunks_new);
        assert!(r2.full_exports.is_empty());
        // Unchanged log: nothing new, old state file collected.
        let r3 = backup(&s, bk.path(), "n1", None).await.unwrap();
        assert_eq!(r3.events_new, 0);
        assert!(!bk.path().join("state-1.bin").exists() && bk.path().join("state-3.bin").exists());

        let d = fs_stores(dst.path());
        let rr = restore(&d, bk.path(), &RestoreOptions::default()).await.unwrap();
        assert_eq!(rr.events_restored, 20_100);
        assert_eq!(all(&d).await, all(&s).await, "same events at the same offsets");
        for a in 0..7 {
            let agg = format!("a{a}");
            assert_eq!(
                d.events.latest_version("orders", &agg).await.unwrap(),
                s.events.latest_version("orders", &agg).await.unwrap()
            );
        }
        assert_eq!(d.queues.load_recovered_state("q").await.unwrap(), s.queues.load_recovered_state("q").await.unwrap());
        assert_eq!(d.topology.load().await.unwrap(), s.topology.load().await.unwrap());
        // The idempotency index is rebuilt from the restored events (by
        // their original timestamps: only the recent ones are in the window).
        let v = s.events.latest_version("orders", "a3").await.unwrap().unwrap();
        let key = |v: u64| crate::storage::traits::MessageKey { aggregate_id: Some("a3".into()), message_id: format!("a3-{v}") };
        let hits = d.events.find_message_ids("orders", &[key(v), key(2)], 3_600_000).await.unwrap();
        assert!(hits[0].is_some() && hits[1].is_none(), "{hits:?}");

        // Restoring over existing data is refused; into another backend works.
        assert!(restore(&d, bk.path(), &RestoreOptions::default()).await.is_err());
        let k2 = kv_stores(dst2.path());
        restore(&k2, bk.path(), &RestoreOptions::default()).await.unwrap();
        assert_eq!(all(&k2).await, all(&s).await, "cross-connector restore");
    }

    #[tokio::test]
    async fn recreated_exchange_is_exported_again() {
        let (src, bk, dst) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let s = fs_stores(src.path());
        setup(&s, 300).await;
        backup(&s, bk.path(), "n1", None).await.unwrap();
        s.events.delete_exchange("orders").await.unwrap();
        s.events.open_exchange("orders", ExchangeStorageOptions::default()).await.unwrap();
        let mut e = ev("other", 1, "k");
        e.payload = bytes::Bytes::from_static(b"new history");
        let mut batch = vec![e];
        for v in 2..=400 {
            batch.push(ev("other", v, "k"));
        }
        s.events.append("orders", batch).await.unwrap();
        let r = backup(&s, bk.path(), "n1", None).await.unwrap();
        assert_eq!(r.full_exports, vec!["orders".to_string()]);
        assert_eq!(r.events_total, 400);
        let d = fs_stores(dst.path());
        restore(&d, bk.path(), &RestoreOptions::default()).await.unwrap();
        assert_eq!(all(&d).await, all(&s).await);
    }

    #[tokio::test]
    async fn backup_after_retention_keeps_version_floors() {
        let (src, bk, dst) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let s = kv_stores(src.path());
        setup(&s, 700).await;
        assert_eq!(s.events.truncate_before("orders", 351).await.unwrap(), 351);
        let r = backup(&s, bk.path(), "n1", None).await.unwrap();
        assert_eq!(r.events_total, 350);
        let m = read_manifest(bk.path()).unwrap().unwrap();
        assert_eq!(m.exchanges[0].start, 351);
        assert_eq!(m.exchanges[0].retired.len(), 7);

        let d = fs_stores(dst.path());
        restore(&d, bk.path(), &RestoreOptions::default()).await.unwrap();
        assert_eq!(d.events.log_start("orders").await.unwrap(), 351);
        assert_eq!(all(&d).await, all(&s).await);
        assert_eq!(d.events.latest_version("orders", "a0").await.unwrap(), Some(100));
        assert!(matches!(
            d.events.append("orders", vec![ev("a0", 1, "k")]).await,
            Err(StorageError::VersionConflict { .. })
        ), "a version deleted before the backup is never reused");
        let r = d.events.append("orders", vec![ev("a0", 101, "k")]).await.unwrap();
        assert_eq!(r[0].global_offset, 701);

        // Retention past the backup's end forces a full export; retention
        // that keeps contiguity reuses the old chunks (backup keeps history).
        publish(&s, 70, 3_000_000).await;
        s.events.truncate_before("orders", 600).await.unwrap();
        let r = backup(&s, bk.path(), "n1", None).await.unwrap();
        assert!(r.full_exports.is_empty());
        assert_eq!((r.events_new, r.events_total), (70, 420), "history below the live start is kept");
        publish(&s, 10, 4_000_000).await;
        assert_eq!(s.events.truncate_before("orders", 775).await.unwrap(), 775);
        let r = backup(&s, bk.path(), "n1", None).await.unwrap();
        assert_eq!(r.full_exports, vec!["orders".to_string()]);
        assert_eq!(r.events_total, 6, "gap: only the live log can be exported");
        let d2 = tempfile::tempdir().unwrap();
        let d2 = fs_stores(d2.path());
        restore(&d2, bk.path(), &RestoreOptions::default()).await.unwrap();
        assert_eq!(all(&d2).await, all(&s).await);
    }

    #[tokio::test]
    async fn point_in_time_restore_clamps_queue_state_and_bindings() {
        let (src, bk, dst) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let s = fs_stores(src.path());
        setup(&s, 50).await;
        // Binding created later (start 40) and progress past the cut.
        let mut t = topology(1);
        t.bindings.push(BindingDef { binding_key: "late".into(), start_offset: 40, ..t.bindings[0].clone() });
        s.topology.save(&t).await.unwrap();
        s.queues
            .apply(
                "q",
                vec![
                    QueueStateChange::Ack { exchange: "orders".into(), aggregate_id: "a2".into(), offset: 45 },
                    QueueStateChange::Ack { exchange: "orders".into(), aggregate_id: crate::queue::lane_key("orders", 44), offset: 44 },
                    QueueStateChange::Ack { exchange: "orders".into(), aggregate_id: crate::queue::lane_key("orders", 10), offset: 10 },
                    QueueStateChange::Retry { exchange: "orders".into(), offset: 30, count: 1 },
                    QueueStateChange::Checkpoint { exchange: "orders".into(), offset: 35 },
                ],
            )
            .await
            .unwrap();
        backup(&s, bk.path(), "n1", None).await.unwrap();

        let d = fs_stores(dst.path());
        // Event at offset o has timestamp 1_000_000 + o - 1.
        let rr = restore(&d, bk.path(), &RestoreOptions { until_ms: Some(1_000_000 + 19) }).await.unwrap();
        assert_eq!(rr.heads, vec![("orders".to_string(), 20)]);
        assert_eq!(d.events.latest_global_offset("orders").await.unwrap(), 20);
        let st = d.queues.load_recovered_state("q").await.unwrap();
        // Cursors are clamped to the cut (see `clamp_cursors_to_the_cut`),
        // so all of them end below the restored checkpoint (21): pruned.
        assert!(st.ack_cursors.is_empty(), "{:?}", st.ack_cursors);
        assert!(st.retries.contains_key(&("orders".into(), 3)) && !st.retries.contains_key(&("orders".into(), 30)));
        assert_eq!(st.checkpoints.get("orders"), Some(&21));
        let topo = d.topology.load().await.unwrap();
        assert!(topo.bindings.iter().all(|b| b.start_offset <= 21), "{:?}", topo.bindings);
        // New events continue right after the cut and are seen by the binding.
        let v = d.events.latest_version("orders", "a0").await.unwrap().unwrap();
        let r = d.events.append("orders", vec![ev("a0", v + 1, "k")]).await.unwrap();
        assert_eq!(r[0].global_offset, 21);
    }

    #[test]
    fn clamp_cursors_to_the_cut() {
        let mut st = QueueRecoveredState::default();
        let lane = |o| crate::queue::lane_key("orders", o);
        st.ack_cursors.insert(("orders".into(), "a2".into()), 45);
        st.ack_cursors.insert(("orders".into(), "a1".into()), 9);
        st.ack_cursors.insert(("orders".into(), lane(44)), 44);
        st.ack_cursors.insert(("orders".into(), lane(10)), 10);
        st.ack_cursors.insert(("gone".into(), "x".into()), 3);
        st.checkpoints.insert("orders".into(), 35);
        let st = clamp_state(st, &HashMap::from([("orders".to_string(), 20)]));
        let c = |agg: &str| st.ack_cursors.get(&("orders".to_string(), agg.to_string())).copied();
        assert_eq!(c("a2"), Some(20), "past the cut: every restored event was acked");
        assert_eq!(c("a1"), Some(9));
        assert_eq!(c(&lane(44)), None, "lane past the cut");
        assert_eq!(c(&lane(10)), Some(10));
        assert!(!st.ack_cursors.contains_key(&("gone".to_string(), "x".to_string())));
        assert_eq!(st.checkpoints["orders"], 21);
    }

    #[tokio::test]
    async fn corrupted_chunk_is_detected_and_interrupted_restore_resumes() {
        let (src, bk, dst) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let s = fs_stores(src.path());
        setup(&s, 20_000).await;
        backup(&s, bk.path(), "n1", None).await.unwrap();
        let m = read_manifest(bk.path()).unwrap().unwrap();
        let victim = bk.path().join(&m.exchanges[0].chunks[1].file);
        let good = std::fs::read(&victim).unwrap();
        let mut bad = good.clone();
        let mid = bad.len() / 2;
        bad[mid] ^= 0xff;
        std::fs::write(&victim, bad).unwrap();

        let d = fs_stores(dst.path());
        let e = restore(&d, bk.path(), &RestoreOptions::default()).await.unwrap_err();
        assert!(e.contains("checksum"), "{e}");
        // The first chunk landed, the topology did not: rerun resumes.
        assert!(d.events.latest_global_offset("orders").await.unwrap() > 0);
        assert!(d.topology.load().await.unwrap().exchanges.is_empty());
        std::fs::write(&victim, good).unwrap();
        restore(&d, bk.path(), &RestoreOptions::default()).await.unwrap();
        assert_eq!(all(&d).await, all(&s).await);
    }
}
