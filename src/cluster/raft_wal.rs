//! Shared, batching write-ahead log for the Raft logs of every group of a
//! node (group commit across Raft groups).
//!
//! Every group appends its Raft entries, truncations, purges, votes and
//! committed ids to one sequential log. One writer thread takes whatever is
//! pending from every group, writes it with one `pwrite` and makes it
//! durable with **one `fdatasync` per round**; only then are the groups'
//! `IOFlushed` callbacks (and vote saves) acknowledged. With N groups the
//! disk sees one flush stream instead of N competing ones. A round holding
//! only records nobody waits for (committed ids, truncations, purges) is
//! written without a flush: the next flush covers it, as it covers
//! everything before it in the file.
//!
//! The log knows nothing about openraft types: entries and meta are opaque
//! bytes (encoded by [`super::wire`]); [`super::raft_storage::RaftLog`] is
//! the openraft adapter of one group.
//!
//! # Records
//!
//! `len: u32 LE`, `crc32: u32 LE` (of the next `len` bytes), then `kind: u8`,
//! `group: u64`, `incarnation: u64`, `index: u64` (all LE) and the payload.
//! Records are keyed by `(group, incarnation)`: a group whose local data is
//! wiped for a resync starts a new incarnation, and records of the old one
//! are never seen again (they only wait for their segments to be deleted).
//!
//! # Memory and recovery
//!
//! Each group keeps an in-memory index (log index → entry bytes not yet
//! written, or their position in a segment) and its meta (vote, committed,
//! purged). Mutations change that state when they are submitted, so
//! entries are readable as soon as `append` returns (openraft's contract),
//! and are queued for the writer in the same order. Opening replays every
//! segment in order and stops at the first torn record of the last segment
//! (a crash mid-write), which is cut off.
//!
//! # Segments
//!
//! Segments roll at a size. A new segment starts with a `State` record per
//! group restating its vote, committed and purged ids, so older segments
//! only matter for the entries they hold. They are deleted once every group
//! has purged (or truncated) all its entries in them.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};

/// `(group, incarnation)`.
pub type GroupKey = (u64, u64);

/// Bytes after which the active segment is closed and a new one started.
pub const DEFAULT_SEGMENT_BYTES: u64 = 64 << 20;
/// Bytes written per round, at most (one `fdatasync` each).
const ROUND_BYTES: usize = 16 << 20;

/// `len` and `crc32`.
const FRAME: usize = 8;
/// `kind`, `group`, `incarnation`, `index`.
const BODY_HEADER: usize = 25;

const ENTRY: u8 = 1;
const TRUNCATE: u8 = 2;
const PURGE: u8 = 3;
const VOTE: u8 = 4;
const COMMITTED: u8 = 5;
const STATE: u8 = 6;
const RESET: u8 = 7;

static FSYNCS: AtomicU64 = AtomicU64::new(0);
static APPENDS: AtomicU64 = AtomicU64::new(0);
static RECORDS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
static SEGMENTS_DELETED: AtomicU64 = AtomicU64::new(0);

/// Prometheus text for every shared Raft log of the process.
pub fn write_metrics(out: &mut String) {
    use std::fmt::Write;
    for (name, help, v) in [
        ("broker_raft_wal_fsyncs_total", "fdatasync calls of the shared Raft log (one per batching round)", &FSYNCS),
        ("broker_raft_wal_appends_total", "Raft log appends of every group (one fsync each with per-group logs)", &APPENDS),
        ("broker_raft_wal_records_total", "records written to the shared Raft log", &RECORDS),
        ("broker_raft_wal_bytes_total", "bytes written to the shared Raft log", &BYTES),
        ("broker_raft_wal_segments_deleted_total", "segments of the shared Raft log deleted", &SEGMENTS_DELETED),
    ] {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} counter\n{name} {}", v.load(Ordering::Relaxed));
    }
}

/// Called once the records of a submission are durable (or failed).
pub type Done = Box<dyn FnOnce(io::Result<()>) + Send>;

#[derive(Clone)]
struct Rec {
    kind: u8,
    key: GroupKey,
    index: u64,
    payload: Arc<Vec<u8>>,
}

struct Op {
    recs: Vec<Rec>,
    done: Option<Done>,
}

#[derive(Clone)]
enum Slot {
    /// Submitted, not written yet.
    Mem(Arc<Vec<u8>>),
    /// Record at `off` (`len` bytes, frame included) of segment `seg`.
    Disk { seg: u64, off: u64, len: u32 },
}

impl Slot {
    fn len(&self) -> usize {
        match self {
            Slot::Mem(b) => b.len(),
            Slot::Disk { len, .. } => *len as usize,
        }
    }
}

/// Vote, committed and purged, restated at the start of every segment.
#[derive(Serialize, Deserialize)]
struct StateRec {
    vote: Option<Vec<u8>>,
    committed: Option<Vec<u8>>,
    purged: Option<(u64, Vec<u8>)>,
}

#[derive(Default)]
struct GroupLog {
    entries: BTreeMap<u64, Slot>,
    vote: Option<Arc<Vec<u8>>>,
    /// Latest committed id saved (what `read_committed` returns).
    committed: Option<Arc<Vec<u8>>>,
    /// Latest committed id already written: the one a `State` record
    /// restates. The latest one may cover entries still queued, and a
    /// restart must never find a committed id past its durable entries.
    committed_written: Option<Arc<Vec<u8>>>,
    purged: Option<(u64, Arc<Vec<u8>>)>,
}

impl GroupLog {
    fn purged_index(&self) -> Option<u64> {
        self.purged.as_ref().map(|(i, _)| *i)
    }

    /// Applies one record: at submission (`slot` = `Mem`) and on replay
    /// (`slot` = `Disk`). Both see records in the same order.
    fn apply(&mut self, kind: u8, index: u64, payload: &Arc<Vec<u8>>, slot: Slot) -> io::Result<()> {
        match kind {
            ENTRY => {
                // A purge queued after this entry can reach the log first
                // through a `State` record; the entry is then already gone.
                if self.purged_index().is_none_or(|p| index > p) {
                    self.entries.insert(index, slot);
                }
            }
            TRUNCATE => {
                self.entries.split_off(&index);
            }
            PURGE => {
                self.purge_to(index, payload.clone());
            }
            VOTE => self.vote = Some(payload.clone()),
            COMMITTED => {
                self.committed = Some(payload.clone());
                if matches!(slot, Slot::Disk { .. }) {
                    self.committed_written = Some(payload.clone());
                }
            }
            STATE => {
                let s: StateRec = postcard::from_bytes(payload).map_err(io::Error::other)?;
                self.vote = s.vote.map(Arc::new);
                self.committed = s.committed.map(Arc::new);
                self.committed_written = self.committed.clone();
                self.purged = None;
                if let Some((i, id)) = s.purged {
                    self.purge_to(i, Arc::new(id));
                }
            }
            RESET => *self = GroupLog::default(),
            k => return Err(io::Error::other(format!("raft WAL: unknown record kind {k}"))),
        }
        Ok(())
    }

    fn purge_to(&mut self, index: u64, log_id: Arc<Vec<u8>>) {
        if self.purged_index().is_some_and(|p| p >= index) {
            return;
        }
        self.entries = self.entries.split_off(&(index + 1));
        self.purged = Some((index, log_id));
    }

    fn state_payload(&self) -> Vec<u8> {
        postcard::to_stdvec(&StateRec {
            vote: self.vote.as_ref().map(|v| v.to_vec()),
            committed: self.committed_written.as_ref().map(|v| v.to_vec()),
            purged: self.purged.as_ref().map(|(i, v)| (*i, v.to_vec())),
        })
        .expect("postcard state")
    }
}

struct State {
    groups: HashMap<GroupKey, GroupLog>,
    files: BTreeMap<u64, Arc<File>>,
    active: u64,
    failed: Option<String>,
}

/// One entry to read: still in memory, or a record in a segment.
pub enum Part {
    Mem(Arc<Vec<u8>>),
    Disk(Arc<File>, u64, u32),
}

impl Part {
    pub fn is_mem(&self) -> bool {
        matches!(self, Part::Mem(_))
    }
}

/// Reads the entries of [`RaftWal::slots`] (blocking on `Disk` parts).
pub fn load(parts: Vec<Part>) -> io::Result<Vec<Arc<Vec<u8>>>> {
    parts
        .into_iter()
        .map(|p| match p {
            Part::Mem(b) => Ok(b),
            Part::Disk(f, off, len) => {
                let mut buf = vec![0u8; len as usize];
                f.read_exact_at(&mut buf, off)?;
                let r = parse(&buf).ok_or_else(|| io::Error::other(format!("raft WAL: bad record at offset {off}")))?;
                Ok(Arc::new(r.payload.to_vec()))
            }
        })
        .collect()
}

struct Parsed<'a> {
    kind: u8,
    key: GroupKey,
    index: u64,
    payload: &'a [u8],
    /// Frame included.
    len: usize,
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

/// The record at the start of `b`, if it is whole and its CRC matches.
fn parse(b: &[u8]) -> Option<Parsed<'_>> {
    if b.len() < FRAME {
        return None;
    }
    let len = u32::from_le_bytes(b[0..4].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(b[4..8].try_into().unwrap());
    if len < BODY_HEADER || b.len() < FRAME + len {
        return None;
    }
    let body = &b[FRAME..FRAME + len];
    if crc32fast::hash(body) != crc {
        return None;
    }
    Some(Parsed {
        kind: body[0],
        key: (u64_at(body, 1), u64_at(body, 9)),
        index: u64_at(body, 17),
        payload: &body[BODY_HEADER..],
        len: FRAME + len,
    })
}

/// Appends `r` to `buf`; returns its offset in `buf` and its length.
fn encode(r: &Rec, buf: &mut Vec<u8>) -> (usize, u32) {
    let start = buf.len();
    let len = BODY_HEADER + r.payload.len();
    buf.extend_from_slice(&(len as u32).to_le_bytes());
    buf.extend_from_slice(&[0; 4]);
    buf.push(r.kind);
    buf.extend_from_slice(&r.key.0.to_le_bytes());
    buf.extend_from_slice(&r.key.1.to_le_bytes());
    buf.extend_from_slice(&r.index.to_le_bytes());
    buf.extend_from_slice(&r.payload);
    let crc = crc32fast::hash(&buf[start + FRAME..]);
    buf[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
    (start, (FRAME + len) as u32)
}

fn seg_path(dir: &Path, seg: u64) -> PathBuf {
    dir.join(format!("{seg:020}.wal"))
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

fn clone_err(e: &io::Error) -> io::Error {
    io::Error::new(e.kind(), e.to_string())
}

/// Cumulative counts of one log (tests and diagnostics).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalStats {
    /// Flushes of written records (one per batching round that someone
    /// waits for; rounds of lazy records only are written without one).
    pub rounds: u64,
    pub records: u64,
}

struct Core {
    dir: PathBuf,
    state: Arc<Mutex<State>>,
    tx: mpsc::Sender<Op>,
    stats: Arc<Mutex<WalStats>>,
    /// Held by the writer while it runs a round (lets tests line up a batch).
    #[cfg_attr(not(test), allow(dead_code))]
    gate: Arc<Mutex<()>>,
}

/// The shared Raft log of a node. Cheap to clone.
#[derive(Clone)]
pub struct RaftWal {
    core: Arc<Core>,
}

impl std::fmt::Debug for RaftWal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftWal").field("dir", &self.core.dir).finish()
    }
}

impl RaftWal {
    pub fn open(dir: &Path) -> io::Result<Self> {
        Self::open_with(dir, DEFAULT_SEGMENT_BYTES)
    }

    /// Replays the segments in `dir`, cuts a torn tail off the last one,
    /// starts a new segment and the writer thread.
    pub fn open_with(dir: &Path, segment_bytes: u64) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let mut segs: Vec<u64> = std::fs::read_dir(dir)?
            .filter_map(|e| {
                let name = e.ok()?.file_name();
                name.to_str()?.strip_suffix(".wal")?.parse().ok()
            })
            .collect();
        segs.sort_unstable();
        let mut groups: HashMap<GroupKey, GroupLog> = HashMap::new();
        let mut files = BTreeMap::new();
        for (n, &seg) in segs.iter().enumerate() {
            let path = seg_path(dir, seg);
            let data = std::fs::read(&path)?;
            let mut off = 0;
            while off < data.len() {
                let Some(r) = parse(&data[off..]) else {
                    if n + 1 < segs.len() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("raft WAL: corrupt record in {} at offset {off}", path.display()),
                        ));
                    }
                    // A write cut short by a crash: nothing after it was
                    // acknowledged, since a round is acknowledged only once
                    // its whole write is flushed.
                    tracing::warn!(segment = %path.display(), offset = off, dropped = data.len() - off, "raft WAL: torn tail cut off");
                    let f = OpenOptions::new().write(true).open(&path)?;
                    f.set_len(off as u64)?;
                    f.sync_all()?;
                    break;
                };
                let slot = Slot::Disk { seg, off: off as u64, len: r.len as u32 };
                let payload = if r.kind == ENTRY { Arc::new(Vec::new()) } else { Arc::new(r.payload.to_vec()) };
                groups.entry(r.key).or_default().apply(r.kind, r.index, &payload, slot)?;
                off += r.len;
            }
            let f = File::open(&path)?;
            if n + 1 == segs.len() {
                // Its tail may still be unflushed (written without a flush
                // by the last run); once a newer segment exists, a torn
                // record in it would read as corruption.
                f.sync_all()?;
            }
            files.insert(seg, Arc::new(f));
        }
        let state = Arc::new(Mutex::new(State {
            groups,
            files,
            active: segs.last().copied().unwrap_or(0),
            failed: None,
        }));
        let (file, size) = roll(&state, dir)?;
        let (tx, rx) = mpsc::channel();
        let stats = Arc::new(Mutex::new(WalStats::default()));
        let gate = Arc::new(Mutex::new(()));
        let w = Writer {
            dir: dir.to_path_buf(),
            state: state.clone(),
            stats: stats.clone(),
            gate: gate.clone(),
            segment_bytes: segment_bytes.max(1),
            file,
            size,
            dirty: false,
        };
        std::thread::Builder::new()
            .name("gmq-raft-wal".into())
            .spawn(move || w.run(rx))?;
        Ok(Self { core: Arc::new(Core { dir: dir.to_path_buf(), state, tx, stats, gate }) })
    }

    /// Starts using `group` at `incarnation`: the state of any other
    /// incarnation of the group (wiped for a resync) is dropped.
    pub fn register(&self, group: u64, incarnation: u64) {
        let mut st = self.core.state.lock().unwrap();
        st.groups.retain(|(g, i), _| *g != group || *i == incarnation);
        st.groups.entry((group, incarnation)).or_default();
    }

    /// Applies `recs` to the in-memory state and queues them for the
    /// writer, in one step so both see the same order. On failure `done`
    /// is called with the error, which is also returned.
    fn submit(&self, recs: Vec<Rec>, done: Option<Done>) -> io::Result<()> {
        let r = (|| {
            let mut st = self.core.state.lock().unwrap();
            if let Some(e) = &st.failed {
                return Err(io::Error::other(format!("raft WAL failed: {e}")));
            }
            for r in &recs {
                st.groups.entry(r.key).or_default().apply(r.kind, r.index, &r.payload, Slot::Mem(r.payload.clone()))?;
            }
            Ok(st)
        })();
        match r {
            Ok(st) => {
                let sent = self.core.tx.send(Op { recs, done });
                drop(st);
                sent.map_err(|e| {
                    let err = io::Error::other("raft WAL writer stopped");
                    if let Some(d) = e.0.done {
                        d(Err(clone_err(&err)));
                    }
                    err
                })
            }
            Err(e) => {
                if let Some(d) = done {
                    d(Err(clone_err(&e)));
                }
                Err(e)
            }
        }
    }

    async fn submit_and_wait(&self, recs: Vec<Rec>) -> io::Result<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let done: Done = Box::new(move |r| {
            let _ = tx.send(r);
        });
        self.submit(recs, Some(done))?;
        rx.await.map_err(|_| io::Error::other("raft WAL writer stopped"))?
    }

    fn rec(kind: u8, key: GroupKey, index: u64, payload: Vec<u8>) -> Rec {
        Rec { kind, key, index, payload: Arc::new(payload) }
    }

    /// Appends entries (`(index, bytes)`, in order). They are readable when
    /// this returns; `done` is called once they are durable.
    pub fn append(&self, key: GroupKey, entries: Vec<(u64, Vec<u8>)>, done: Done) -> io::Result<()> {
        let recs = entries.into_iter().map(|(i, b)| Self::rec(ENTRY, key, i, b)).collect();
        APPENDS.fetch_add(1, Ordering::Relaxed);
        self.submit(recs, Some(done))
    }

    /// Removes the entries from `from` on.
    pub fn truncate_from(&self, key: GroupKey, from: u64) -> io::Result<()> {
        self.submit(vec![Self::rec(TRUNCATE, key, from, Vec::new())], None)
    }

    /// Removes the entries up to `index` and records `log_id` as purged.
    pub fn purge(&self, key: GroupKey, index: u64, log_id: Vec<u8>) -> io::Result<()> {
        self.submit(vec![Self::rec(PURGE, key, index, log_id)], None)
    }

    /// Saves the vote; returns once it is durable.
    pub async fn save_vote(&self, key: GroupKey, vote: Vec<u8>) -> io::Result<()> {
        self.submit_and_wait(vec![Self::rec(VOTE, key, 0, vote)]).await
    }

    /// Saves the committed id; durable with the next round.
    pub fn save_committed(&self, key: GroupKey, committed: Vec<u8>) -> io::Result<()> {
        self.submit(vec![Self::rec(COMMITTED, key, 0, committed)], None)
    }

    /// Forgets everything of `key` (the start of a migrated log).
    pub fn reset(&self, key: GroupKey) -> io::Result<()> {
        self.submit(vec![Self::rec(RESET, key, 0, Vec::new())], None)
    }

    /// Returns once everything submitted so far is durable.
    pub async fn flush(&self) -> io::Result<()> {
        self.submit_and_wait(Vec::new()).await
    }

    pub fn vote(&self, key: GroupKey) -> Option<Arc<Vec<u8>>> {
        self.core.state.lock().unwrap().groups.get(&key)?.vote.clone()
    }

    pub fn committed(&self, key: GroupKey) -> Option<Arc<Vec<u8>>> {
        self.core.state.lock().unwrap().groups.get(&key)?.committed.clone()
    }

    pub fn purged(&self, key: GroupKey) -> Option<Arc<Vec<u8>>> {
        self.core.state.lock().unwrap().groups.get(&key)?.purged.as_ref().map(|(_, v)| v.clone())
    }

    /// Where to read the entries of `key` in `start..end`, without I/O: all
    /// of them, or the first ones that add up to `max_bytes` (at least one).
    pub fn slots(&self, key: GroupKey, start: u64, end: u64, max_bytes: usize) -> io::Result<Vec<Part>> {
        let st = self.core.state.lock().unwrap();
        let Some(g) = st.groups.get(&key) else { return Ok(Vec::new()) };
        if start >= end {
            return Ok(Vec::new());
        }
        let mut bytes = 0;
        g.entries
            .range(start..end)
            .take_while(|(_, s)| {
                let first = bytes == 0;
                bytes += s.len();
                first || bytes <= max_bytes
            })
            .map(|(_, s)| part(&st, s))
            .collect()
    }

    /// The last entry of `key`.
    pub fn last(&self, key: GroupKey) -> io::Result<Option<Part>> {
        let st = self.core.state.lock().unwrap();
        let Some((_, s)) = st.groups.get(&key).and_then(|g| g.entries.last_key_value()) else {
            return Ok(None);
        };
        part(&st, s).map(Some)
    }

    pub fn stats(&self) -> WalStats {
        *self.core.stats.lock().unwrap()
    }

    /// Segment files on disk (tests and diagnostics).
    pub fn segments(&self) -> Vec<u64> {
        self.core.state.lock().unwrap().files.keys().copied().collect()
    }

    #[cfg(test)]
    fn pause(&self) -> std::sync::MutexGuard<'_, ()> {
        self.core.gate.lock().unwrap()
    }
}

fn part(st: &State, s: &Slot) -> io::Result<Part> {
    Ok(match s {
        Slot::Mem(b) => Part::Mem(b.clone()),
        Slot::Disk { seg, off, len } => {
            let f = st
                .files
                .get(seg)
                .ok_or_else(|| io::Error::other(format!("raft WAL: segment {seg} is gone")))?;
            Part::Disk(f.clone(), *off, *len)
        }
    })
}

/// Starts segment `active + 1` with a `State` record per group, makes it
/// durable, then deletes the segments no group needs any more.
fn roll(state: &Mutex<State>, dir: &Path) -> io::Result<(Arc<File>, u64)> {
    let mut st = state.lock().unwrap();
    let seg = st.active + 1;
    let path = seg_path(dir, seg);
    let f = OpenOptions::new().create_new(true).read(true).write(true).open(&path)?;
    let mut buf = Vec::new();
    for (key, g) in &st.groups {
        encode(&RaftWal::rec(STATE, *key, 0, g.state_payload()), &mut buf);
    }
    f.write_all_at(&buf, 0)?;
    f.sync_data()?;
    sync_dir(dir)?;
    FSYNCS.fetch_add(1, Ordering::Relaxed);
    let f = Arc::new(f);
    st.files.insert(seg, f.clone());
    st.active = seg;
    // Entries of a group sit in segments in index order, so its first
    // entry's segment is the oldest it needs. Entries not written yet go
    // to the active segment or later.
    let keep_from = st
        .groups
        .values()
        .filter_map(|g| match g.entries.values().next()? {
            Slot::Disk { seg, .. } => Some(*seg),
            Slot::Mem(_) => None,
        })
        .min()
        .unwrap_or(seg)
        .min(seg);
    let doomed: Vec<u64> = st.files.range(..keep_from).map(|(s, _)| *s).collect();
    for s in &doomed {
        st.files.remove(s);
    }
    drop(st);
    if !doomed.is_empty() {
        for s in &doomed {
            std::fs::remove_file(seg_path(dir, *s))?;
        }
        sync_dir(dir)?;
        SEGMENTS_DELETED.fetch_add(doomed.len() as u64, Ordering::Relaxed);
    }
    Ok((f, buf.len() as u64))
}

/// An entry written in the current round: `(group, index, bytes, offset
/// in the round, record length)`.
type Placed = (GroupKey, u64, Arc<Vec<u8>>, u64, u32);

struct Writer {
    dir: PathBuf,
    state: Arc<Mutex<State>>,
    stats: Arc<Mutex<WalStats>>,
    gate: Arc<Mutex<()>>,
    segment_bytes: u64,
    file: Arc<File>,
    size: u64,
    /// Bytes written to `file` without a flush since the last one.
    dirty: bool,
}

impl Writer {
    fn run(mut self, rx: mpsc::Receiver<Op>) {
        let mut buf = Vec::new();
        while let Ok(first) = rx.recv() {
            let gate = self.gate.clone();
            let _round = gate.lock().unwrap();
            // Everything pending from every group, up to ROUND_BYTES.
            buf.clear();
            let mut ops = Vec::new();
            let mut placed: Vec<Placed> = Vec::new();
            let mut committed: Vec<(GroupKey, Arc<Vec<u8>>)> = Vec::new();
            let mut records = 0;
            let mut next = Some(first);
            while let Some(op) = next {
                for r in &op.recs {
                    let (off, len) = encode(r, &mut buf);
                    records += 1;
                    match r.kind {
                        ENTRY => placed.push((r.key, r.index, r.payload.clone(), off as u64, len)),
                        COMMITTED => committed.push((r.key, r.payload.clone())),
                        RESET => committed.retain(|(k, _)| *k != r.key),
                        _ => {}
                    }
                }
                ops.push(op);
                next = if buf.len() < ROUND_BYTES { rx.try_recv().ok() } else { None };
            }
            // Flushed only if someone waits for it (appends, votes, flushes).
            let flush = ops.iter().any(|o| o.done.is_some());
            let res = self.write_round(&buf, &placed, &committed, records, flush);
            match &res {
                Err(e) => {
                    tracing::error!(error = %e, dir = %self.dir.display(), "raft WAL write failed: the Raft log refuses every write from now on");
                    self.state.lock().unwrap().failed = Some(e.to_string());
                }
                // Rolled before acknowledging, so an acknowledged round
                // leaves the writer idle (nothing races a later reopen).
                Ok(()) if !buf.is_empty() && self.size >= self.segment_bytes => match self.roll() {
                    Ok((f, size)) => {
                        self.file = f;
                        self.size = size;
                    }
                    Err(e) => {
                        // The round itself is durable; later writes fail.
                        tracing::error!(error = %e, dir = %self.dir.display(), "raft WAL: new segment failed: the Raft log refuses every write from now on");
                        self.state.lock().unwrap().failed = Some(e.to_string());
                    }
                },
                Ok(()) => {}
            }
            for op in ops {
                if let Some(d) = op.done {
                    d(res.as_ref().map(|_| ()).map_err(clone_err));
                }
            }
        }
    }

    /// Flushes what is still unflushed in the active segment (a segment is
    /// never followed by a newer one with an unflushed tail), then rolls.
    fn roll(&mut self) -> io::Result<(Arc<File>, u64)> {
        if self.dirty {
            self.file.sync_data()?;
            FSYNCS.fetch_add(1, Ordering::Relaxed);
            self.dirty = false;
        }
        roll(&self.state, &self.dir)
    }

    /// Writes one round (and flushes it when `flush`), then points its
    /// entries at the disk.
    fn write_round(
        &mut self,
        buf: &[u8],
        placed: &[Placed],
        committed: &[(GroupKey, Arc<Vec<u8>>)],
        records: u64,
        flush: bool,
    ) -> io::Result<()> {
        // Before the empty check: a flush queued ahead of a failure must
        // not report the failed records as durable.
        if self.state.lock().unwrap().failed.is_some() {
            return Err(io::Error::other("raft WAL failed earlier"));
        }
        if !buf.is_empty() {
            self.file.write_all_at(buf, self.size)?;
            self.dirty = true;
        }
        if flush && self.dirty {
            self.file.sync_data()?;
            self.dirty = false;
            FSYNCS.fetch_add(1, Ordering::Relaxed);
            self.stats.lock().unwrap().rounds += 1;
        }
        if buf.is_empty() {
            return Ok(());
        }
        let base = self.size;
        self.size += buf.len() as u64;
        RECORDS.fetch_add(records, Ordering::Relaxed);
        BYTES.fetch_add(buf.len() as u64, Ordering::Relaxed);
        self.stats.lock().unwrap().records += records;
        let mut st = self.state.lock().unwrap();
        let seg = st.active;
        for (key, index, payload, off, len) in placed {
            // Only if the slot still holds these bytes: a truncation or a
            // newer append may have replaced it since.
            if let Some(slot) = st.groups.get_mut(key).and_then(|g| g.entries.get_mut(index))
                && matches!(slot, Slot::Mem(p) if Arc::ptr_eq(p, payload))
            {
                *slot = Slot::Disk { seg, off: base + off, len: *len };
            }
        }
        for (key, c) in committed {
            if let Some(g) = st.groups.get_mut(key) {
                g.committed_written = Some(c.clone());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(key: GroupKey, i: u64) -> Vec<u8> {
        format!("g{}-i{}-e{i}", key.0, key.1).into_bytes()
    }

    fn noop() -> Done {
        Box::new(|r| r.unwrap())
    }

    async fn append(w: &RaftWal, key: GroupKey, range: std::ops::RangeInclusive<u64>) {
        w.append(key, range.map(|i| (i, bytes(key, i))).collect(), noop()).unwrap();
        w.flush().await.unwrap();
    }

    fn read(w: &RaftWal, key: GroupKey) -> Vec<Vec<u8>> {
        load(w.slots(key, 0, u64::MAX, usize::MAX).unwrap()).unwrap().into_iter().map(|b| b.to_vec()).collect()
    }

    fn expect(key: GroupKey, range: std::ops::RangeInclusive<u64>) -> Vec<Vec<u8>> {
        range.map(|i| bytes(key, i)).collect()
    }

    #[tokio::test]
    async fn groups_share_the_log_and_never_see_each_other() {
        let d = tempfile::tempdir().unwrap();
        let (a, b) = ((1, 7), (2, 9));
        {
            let w = RaftWal::open(d.path()).unwrap();
            for i in 1..=50 {
                w.append(a, vec![(i, bytes(a, i))], noop()).unwrap();
                w.append(b, vec![(i, bytes(b, i))], noop()).unwrap();
            }
            w.save_vote(a, b"vote-a".to_vec()).await.unwrap();
            w.save_committed(b, b"committed-b".to_vec()).unwrap();
            // Readable before they are durable.
            assert_eq!(read(&w, a), expect(a, 1..=50));
            w.flush().await.unwrap();
        }
        let w = RaftWal::open(d.path()).unwrap();
        assert_eq!(read(&w, a), expect(a, 1..=50));
        assert_eq!(read(&w, b), expect(b, 1..=50));
        assert_eq!(w.vote(a).unwrap().as_slice(), b"vote-a");
        assert!(w.vote(b).is_none());
        assert_eq!(w.committed(b).unwrap().as_slice(), b"committed-b");
        assert!(read(&w, (1, 8)).is_empty(), "another incarnation of a group is another log");
    }

    #[tokio::test]
    async fn truncate_and_purge_survive_a_restart() {
        let d = tempfile::tempdir().unwrap();
        let k = (0, 1);
        {
            let w = RaftWal::open(d.path()).unwrap();
            append(&w, k, 1..=10).await;
            w.truncate_from(k, 6).unwrap();
            w.append(k, (6..=8).map(|i| (i, format!("new{i}").into_bytes())).collect(), noop()).unwrap();
            w.purge(k, 3, b"id3".to_vec()).unwrap();
            w.flush().await.unwrap();
        }
        let w = RaftWal::open(d.path()).unwrap();
        let mut want = expect(k, 4..=5);
        want.extend((6..=8).map(|i| format!("new{i}").into_bytes()));
        assert_eq!(read(&w, k), want);
        assert_eq!(w.purged(k).unwrap().as_slice(), b"id3");
        assert_eq!(load(vec![w.last(k).unwrap().unwrap()]).unwrap()[0].as_slice(), b"new8");
        assert_eq!(load(w.slots(k, 5, 7, usize::MAX).unwrap()).unwrap().len(), 2);
    }

    /// A read bounded in bytes returns the first entries that fit, and never
    /// nothing: in memory as well as on disk.
    #[tokio::test]
    async fn reads_are_bounded_in_bytes() {
        let d = tempfile::tempdir().unwrap();
        let k = (0, 1);
        let w = RaftWal::open(d.path()).unwrap();
        let count = |w: &RaftWal, start, max| w.slots(k, start, 11, max).unwrap().len();
        {
            // Not written yet.
            let _hold = w.pause();
            w.append(k, (1..=10).map(|i| (i, vec![0; 1000])).collect(), noop()).unwrap();
            assert_eq!(count(&w, 1, 3500), 3);
        }
        w.flush().await.unwrap();
        // Records on disk also carry their frame.
        assert_eq!(count(&w, 1, 3500), 3);
        assert_eq!(count(&w, 9, 3500), 2);
        assert_eq!(count(&w, 1, 10), 1, "an entry larger than the bound goes alone");
        assert_eq!(count(&w, 1, usize::MAX), 10);
    }

    /// Group commit: appends of every group pending when a round starts
    /// share its single fdatasync.
    #[tokio::test]
    async fn one_fsync_per_round_for_every_group() {
        let d = tempfile::tempdir().unwrap();
        let w = RaftWal::open(d.path()).unwrap();
        let acked = Arc::new(AtomicU64::new(0));
        {
            // The writer cannot start a round while this is held.
            let _hold = w.pause();
            for i in 1..=100 {
                for g in 0..6 {
                    let a = acked.clone();
                    let done: Done = Box::new(move |r| {
                        r.unwrap();
                        a.fetch_add(1, Ordering::Relaxed);
                    });
                    w.append((g, 1), vec![(i, bytes((g, 1), i))], done).unwrap();
                }
            }
            assert_eq!(acked.load(Ordering::Relaxed), 0, "nothing is acknowledged before its flush");
        }
        w.flush().await.unwrap();
        assert_eq!(acked.load(Ordering::Relaxed), 600);
        assert_eq!(w.stats(), WalStats { rounds: 1, records: 600 });
        for g in 0..6 {
            assert_eq!(read(&w, (g, 1)), expect((g, 1), 1..=100));
        }
    }

    /// A crash in the middle of a round's write leaves a torn record at the
    /// end of the last segment: every acknowledged entry is still there,
    /// and nothing of a half-written record is.
    #[tokio::test]
    async fn a_torn_tail_loses_only_unacknowledged_records() {
        let d = tempfile::tempdir().unwrap();
        let (a, b) = ((1, 1), (2, 1));
        let (seg, acked_len, full_len);
        {
            let w = RaftWal::open(d.path()).unwrap();
            append(&w, a, 1..=20).await;
            append(&w, b, 1..=20).await;
            seg = seg_path(d.path(), *w.segments().last().unwrap());
            acked_len = std::fs::metadata(&seg).unwrap().len();
            // One more round, which the "crash" cuts at every byte.
            w.append(a, (21..=23).map(|i| (i, bytes(a, i))).collect(), noop()).unwrap();
            w.append(b, (21..=23).map(|i| (i, bytes(b, i))).collect(), noop()).unwrap();
            w.flush().await.unwrap();
            full_len = std::fs::metadata(&seg).unwrap().len();
        }
        let pristine = std::fs::read(&seg).unwrap();
        for cut in acked_len..full_len {
            let copy = tempfile::tempdir().unwrap();
            for e in std::fs::read_dir(d.path()).unwrap() {
                let p = e.unwrap().path();
                std::fs::copy(&p, copy.path().join(p.file_name().unwrap())).unwrap();
            }
            let torn = copy.path().join(seg.file_name().unwrap());
            std::fs::write(&torn, &pristine[..cut as usize]).unwrap();
            let w = RaftWal::open(copy.path()).unwrap();
            for k in [a, b] {
                let got = read(&w, k);
                assert!(got.len() >= 20 && got.len() <= 23, "cut at {cut}: {} entries", got.len());
                assert_eq!(got, expect(k, 1..=got.len() as u64), "cut at {cut}: a prefix of the group's own entries");
            }
            // Reopening again finds a clean log (the tail was cut off).
            drop(w);
            RaftWal::open(copy.path()).unwrap();
        }
        // Garbage after the last record is cut off too.
        let mut garbage = pristine.clone();
        garbage.extend_from_slice(&[0xAB; 40]);
        std::fs::write(&seg, &garbage).unwrap();
        let w = RaftWal::open(d.path()).unwrap();
        assert_eq!(read(&w, a), expect(a, 1..=23));
    }

    #[tokio::test]
    async fn corruption_before_the_tail_is_an_error() {
        let d = tempfile::tempdir().unwrap();
        let k = (0, 1);
        {
            let w = RaftWal::open(d.path()).unwrap();
            append(&w, k, 1..=5).await;
        }
        // Reopening starts a new segment: the old one is no longer the tail.
        drop(RaftWal::open(d.path()).unwrap());
        let first = seg_path(d.path(), 1);
        let mut b = std::fs::read(&first).unwrap();
        let n = b.len();
        b[n - 3] ^= 0xFF;
        std::fs::write(&first, b).unwrap();
        let e = RaftWal::open(d.path()).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}");
    }

    #[tokio::test]
    async fn segments_are_deleted_once_every_group_purged_them() {
        let d = tempfile::tempdir().unwrap();
        let (a, b) = ((1, 1), (2, 1));
        let w = RaftWal::open_with(d.path(), 2048).unwrap();
        for i in 1..=200 {
            append(&w, a, i..=i).await;
            append(&w, b, i..=i).await;
        }
        let many = w.segments().len();
        assert!(many > 5, "{many} segments");
        // Only a: b still needs every segment.
        w.purge(a, 200, b"a200".to_vec()).unwrap();
        append(&w, a, 201..=260).await;
        assert_eq!(*w.segments().first().unwrap(), 1, "b's first entries pin the oldest segment");
        // Then b: everything before a's and b's first live entries goes.
        w.purge(b, 190, b"b190".to_vec()).unwrap();
        append(&w, a, 261..=320).await;
        let left = w.segments();
        assert!(*left.first().unwrap() > 1 && left.len() < many, "{left:?}");
        assert_eq!(read(&w, b), expect(b, 191..=200));
        assert_eq!(read(&w, a), expect(a, 201..=320));
        drop(w);
        let w = RaftWal::open_with(d.path(), 2048).unwrap();
        assert_eq!(read(&w, b), expect(b, 191..=200));
        assert_eq!(read(&w, a), expect(a, 201..=320));
        assert_eq!(w.purged(a).unwrap().as_slice(), b"a200");
        assert_eq!(w.purged(b).unwrap().as_slice(), b"b190");
    }

    /// A group wiped for a resync starts a new incarnation: the old
    /// incarnation's entries never come back and stop pinning segments.
    #[tokio::test]
    async fn a_new_incarnation_starts_empty_and_frees_the_old_one() {
        let d = tempfile::tempdir().unwrap();
        let (old, new) = ((3, 1), (3, 2));
        {
            let w = RaftWal::open_with(d.path(), 1024).unwrap();
            append(&w, old, 1..=100).await;
            w.save_vote(old, b"old-vote".to_vec()).await.unwrap();
        }
        let w = RaftWal::open_with(d.path(), 1024).unwrap();
        assert_eq!(read(&w, old).len(), 100, "kept until the group comes back");
        w.register(3, 2);
        assert!(read(&w, new).is_empty() && w.vote(new).is_none());
        for i in 1..=50 {
            append(&w, new, i..=i).await;
        }
        assert!(read(&w, old).is_empty());
        assert!(*w.segments().first().unwrap() > 1, "the old incarnation no longer pins its segments");
        drop(w);
        let w = RaftWal::open_with(d.path(), 1024).unwrap();
        w.register(3, 2);
        assert_eq!(read(&w, new), expect(new, 1..=50));
        assert!(w.vote(new).is_none());
    }

    /// A roll restates the in-memory purge, which can be ahead of records
    /// still queued: entries at or below a purge are ignored on replay.
    #[test]
    fn entries_at_or_below_the_purge_are_ignored() {
        let mut g = GroupLog::default();
        let none = Arc::new(Vec::new());
        let state = StateRec { vote: None, committed: None, purged: Some((5, b"id5".to_vec())) };
        g.apply(STATE, 0, &Arc::new(postcard::to_stdvec(&state).unwrap()), Slot::Mem(none.clone())).unwrap();
        for i in 1..=6 {
            g.apply(ENTRY, i, &none, Slot::Mem(none.clone())).unwrap();
        }
        assert_eq!(g.entries.keys().copied().collect::<Vec<_>>(), [6]);
        // A purge older than the current one changes nothing.
        g.apply(PURGE, 2, &Arc::new(b"id2".to_vec()), Slot::Mem(none.clone())).unwrap();
        assert_eq!(g.purged.as_ref().map(|(i, v)| (*i, v.to_vec())), Some((5, b"id5".to_vec())));
    }

    /// A roll while entries and a committed id covering them are still
    /// queued, then a crash: the restart must not find a committed id past
    /// its durable entries (openraft would re-apply entries that are gone).
    #[tokio::test]
    async fn a_roll_never_restates_a_committed_id_ahead_of_the_written_entries() {
        let d = tempfile::tempdir().unwrap();
        let k = (0, 1);
        let w = RaftWal::open(d.path()).unwrap();
        append(&w, k, 1..=2).await;
        w.save_committed(k, b"c2".to_vec()).unwrap();
        w.flush().await.unwrap();
        let crashed = tempfile::tempdir().unwrap();
        {
            let _hold = w.pause();
            w.append(k, (3..=4).map(|i| (i, bytes(k, i))).collect(), Box::new(|_| {})).unwrap();
            w.save_committed(k, b"c4".to_vec()).unwrap();
            assert_eq!(w.committed(k).unwrap().as_slice(), b"c4", "read_committed sees the latest");
            // Another group's round could roll the segment right now.
            roll(&w.core.state, d.path()).unwrap();
            for e in std::fs::read_dir(d.path()).unwrap() {
                let p = e.unwrap().path();
                std::fs::copy(&p, crashed.path().join(p.file_name().unwrap())).unwrap();
            }
        }
        let after = RaftWal::open(crashed.path()).unwrap();
        assert_eq!(read(&after, k), expect(k, 1..=2));
        assert_eq!(after.committed(k).unwrap().as_slice(), b"c2");
    }

    /// Committed ids, truncations and purges wait for the next flush
    /// instead of paying for their own.
    #[tokio::test]
    async fn records_nobody_waits_for_ride_on_the_next_flush() {
        let d = tempfile::tempdir().unwrap();
        let k = (0, 1);
        let w = RaftWal::open(d.path()).unwrap();
        append(&w, k, 1..=10).await;
        let before = w.stats().rounds;
        for i in 1..=5 {
            w.save_committed(k, format!("c{i}").into_bytes()).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(2)); // separate rounds
        }
        w.truncate_from(k, 9).unwrap();
        w.purge(k, 2, b"id2".to_vec()).unwrap();
        w.flush().await.unwrap();
        assert_eq!(w.stats().rounds - before, 1, "one flush for all of them");
        drop(w);
        let w = RaftWal::open(d.path()).unwrap();
        assert_eq!(read(&w, k), expect(k, 3..=8));
        assert_eq!(w.committed(k).unwrap().as_slice(), b"c5");
    }

    /// A flush queued ahead of a failed round must fail too.
    #[tokio::test]
    async fn after_a_failure_nothing_is_reported_durable() {
        let d = tempfile::tempdir().unwrap();
        let w = RaftWal::open(d.path()).unwrap();
        w.core.state.lock().unwrap().failed = Some("disk gone".into());
        assert!(w.flush().await.is_err());
        let (tx, rx) = std::sync::mpsc::channel();
        let e = w.append((0, 1), vec![(1, b"x".to_vec())], Box::new(move |r| tx.send(r.is_err()).unwrap()));
        assert!(e.is_err() && rx.recv().unwrap(), "append fails and its callback hears it");
        assert!(read(&w, (0, 1)).is_empty());
    }

    #[tokio::test]
    async fn every_round_can_roll_a_segment() {
        let d = tempfile::tempdir().unwrap();
        let k = (0, 1);
        {
            let w = RaftWal::open_with(d.path(), 1).unwrap();
            {
                let _hold = w.pause();
                w.append(k, (1..=5).map(|i| (i, bytes(k, i))).collect(), noop()).unwrap();
                w.purge(k, 5, b"id5".to_vec()).unwrap();
                w.append(k, vec![(6, bytes(k, 6))], noop()).unwrap();
            }
            w.flush().await.unwrap();
            append(&w, k, 7..=8).await;
            // Entry 6 is in segment 1, so every segment is still needed.
            assert_eq!(w.segments(), [1, 2, 3]);
        }
        let w = RaftWal::open(d.path()).unwrap();
        assert_eq!(read(&w, k), expect(k, 6..=8));
        assert_eq!(w.purged(k).unwrap().as_slice(), b"id5");
    }
}
