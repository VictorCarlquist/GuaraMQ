//! Management of an exchange's segments: rotation (`x-segment-max-bytes`),
//! offset lookup, LRU pool of *file handles* for closed segments and
//! active segment *crash recovery*.
//!
//! Every function here is blocking; [`super::FsLogStore`] runs them in
//! `spawn_blocking`.

use super::aggregate_idx::{
    AggregateIndex, IndexEntry, PRUNE_RETIRED_BATCH, PRUNE_SCAN_PAGE, SCHEMA_VERSION, entries_of,
};
use super::summary::{self, SegmentSummary, SummaryBuilder};
use super::master_log::{self, BatchRead};
use super::offset_index;
use crate::storage::compression::{self, Codec, CompressionPolicy};
use super::tier_objects::{self, Doomed, Marker, key, unavailable};
use crate::storage::traits::{
    AggregateSnapshot, AppendReceipt, LostRange, MessageHit, MessageKey, NewEvent, StorageError,
    StorageHealth, StoredEvent, now_ms, within_window,
};
use bytes::Bytes;
use lru::LruCache;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

/// Physical ceiling: `.idx` positions are `u32`.
pub const MAX_SEGMENT_BYTES: u64 = u32::MAX as u64;
pub const MIN_SEGMENT_BYTES: u64 = 4096;
/// Index entries committed per chunk while replaying the log on open.
const REPLAY_CHUNK: usize = 100_000;
/// Rows a boot cleanup must delete before it compacts the index file: below
/// this, redb reusing the freed pages is cheaper than rewriting the file.
const COMPACT_AFTER_PRUNED_ROWS: usize = 100_000;

#[derive(Clone, Debug)]
pub struct SegmentConfig {
    pub segment_max_bytes: u64,
    pub max_open_segments: usize,
    pub max_batch_raw_bytes: u32,
    /// `fsync` every append (see `FsLogConfig::sync_appends`).
    pub sync_appends: bool,
    pub compression: CompressionPolicy,
    /// S3 tiering of closed segments (None = disabled).
    pub tiering: Option<Arc<Tiering>>,
    /// Retention of aggregate-less `x-message-id`s (0 = not indexed).
    pub idempotency_window_ms: u64,
}

/// Tiered storage: closed segments beyond the newest `keep_local` are uploaded
/// to S3 (see [`tier_objects`] for the names) and only then removed locally.
pub struct Tiering {
    pub client: crate::storage::s3::S3Client,
    /// Key prefix (the exchange's on-disk name).
    pub prefix: String,
    pub keep_local: usize,
}

impl std::fmt::Debug for Tiering {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Tiering({}, keep_local={})",
            self.prefix, self.keep_local
        )
    }
}

/// Size of each S3 range request when a whole segment is downloaded.
const DOWNLOAD_CHUNK: u64 = 4 * 1024 * 1024;

/// The marker of a tiered segment, `None` if it is not tiered. A marker that
/// cannot be read (left empty by a full disk, up to 0.3.1) is rebuilt from S3.
fn tiered_marker(dir: &Path, base: u64, tiering: Option<&Tiering>) -> Result<Option<Marker>, StorageError> {
    if let Some(m) = tier_objects::read_marker(dir, base) {
        return Ok(Some(m));
    }
    if !tier_objects::marker_path(dir, base).exists() {
        return Ok(None);
    }
    match rebuild_marker(dir, base, tiering_of(base, tiering)?)? {
        Some(m) => Ok(Some(m)),
        None => Err(missing_object(base)),
    }
}

fn rebuild_marker(dir: &Path, base: u64, t: &Tiering) -> Result<Option<Marker>, StorageError> {
    let sum = summary::read(dir, base).ok().flatten().map(|s| summary::encode(&s)).transpose()?;
    let m = tier_objects::recover_marker(dir, &exchange_root(dir), base, t, sum.as_deref())?;
    if m.is_some() {
        tracing::warn!(dir = %dir.display(), base, "marker of a tiered segment rebuilt from S3");
    }
    Ok(m)
}

/// S3 has no object for this segment; [`ExchangeLog::object_lost`] turns it
/// into the range that is lost.
fn missing_object(base: u64) -> StorageError {
    StorageError::DataLoss { from: base, to: base }
}

fn tiering_of(base: u64, tiering: Option<&Tiering>) -> Result<&Tiering, StorageError> {
    tiering.ok_or_else(|| {
        StorageError::Io(format!("segment {base} is tiered to S3 but tiering is not configured"))
    })
}

/// Length of a tiered segment's `.log`: from its marker, or from S3.
fn tiered_len(t: &Tiering, base: u64, m: &Marker) -> Result<u64, StorageError> {
    if let Some(len) = m.len {
        return Ok(len);
    }
    match t.client.head(&key(m.prefix(t), base, "log")).map_err(unavailable)? {
        Some((len, _)) => Ok(len),
        None => Err(StorageError::Unavailable(format!("tiered segment {base} not found in S3"))),
    }
}

/// Downloads a tiered segment's `.log` into an unlinked temporary file, in
/// [`DOWNLOAD_CHUNK`] range requests paced by the download throttle, and
/// checks it against the CRC32 in its `.s3` marker. Returns the open file
/// and its length, or `None` if the segment is not tiered. Nothing stays on
/// disk once the file is dropped, even after a crash.
fn download_segment(
    dir: &Path,
    base: u64,
    tiering: Option<&Tiering>,
) -> Result<Option<(File, u64)>, StorageError> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let Some(marker) = tiered_marker(dir, base, tiering)? else {
        return Ok(None);
    };
    let t = tiering_of(base, tiering)?;
    let len = tiered_len(t, base, &marker)?;
    let key = key(marker.prefix(t), base, "log");
    let tmp = dir.join(format!(
        "{}.{}-{}",
        seg_name(base, "log.download"),
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let mut file = OpenOptions::new().read(true).write(true).create_new(true).open(&tmp)?;
    fs::remove_file(&tmp)?;
    let throttle = super::cold_cache::throttle();
    let mut hasher = crc32fast::Hasher::new();
    let mut pos = 0;
    while pos < len {
        let end = (pos + DOWNLOAD_CHUNK).min(len);
        throttle.consume_blocking(end - pos);
        let chunk = t
            .client
            .get_range(&key, pos, end)
            .map_err(unavailable)?
            .ok_or_else(|| missing_object(base))?;
        hasher.update(&chunk);
        file.write_all(&chunk)?;
        pos = end;
    }
    if hasher.finalize() != marker.crc {
        return Err(StorageError::CorruptedLog(format!("tiered segment {base}: CRC32 mismatch")));
    }
    super::cold_cache::record_download(len);
    tracing::debug!(dir = %dir.display(), base, bytes = len, "tiered segment downloaded from S3");
    Ok(Some((file, len)))
}

/// The `.idx` of a tiered segment, from S3 (empty if it was never uploaded).
fn fetch_tiered_index(t: &Tiering, base: u64, m: &Marker) -> Result<Vec<(u64, u64)>, StorageError> {
    let bytes = t
        .client
        .get(&key(m.prefix(t), base, "idx"))
        .map_err(unavailable)?
        .unwrap_or_default();
    Ok(offset_index::decode_all(&bytes, base))
}

/// Batch positions of a segment: its `.idx`, or a scan when that is empty.
fn index_or_scan(
    file: &File,
    len: u64,
    index: Vec<(u64, u64)>,
    max_raw: u32,
) -> Result<Vec<(u64, u64)>, StorageError> {
    if !index.is_empty() || len == 0 {
        return Ok(index);
    }
    let mut idx = Vec::new();
    let mut pos = 0;
    while let Some((h, _, next)) = master_log::read_batch_strict(file, pos, len, max_raw)? {
        idx.push((h.base_offset, pos));
        pos = next;
    }
    Ok(idx)
}

/// Opens a closed segment for a one-off sequential scan. A tiered segment is
/// downloaded into an unlinked temporary file, so scanning the whole history
/// never keeps more than one segment on disk.
fn open_for_scan(dir: &Path, base: u64, tiering: Option<&Tiering>) -> Result<File, StorageError> {
    let path = dir.join(seg_name(base, "log"));
    if path.exists() {
        return Ok(File::open(&path)?);
    }
    match download_segment(dir, base, tiering)? {
        Some((file, _)) => Ok(file),
        None => Ok(File::open(&path)?),
    }
}

/// Files present locally for one segment base.
#[derive(Clone, Copy, Debug, Default)]
struct SegFiles {
    log: bool,
    s3: bool,
    sum: bool,
}

fn list_segments(dir: &Path) -> Result<BTreeMap<u64, SegFiles>, StorageError> {
    let mut out: BTreeMap<u64, SegFiles> = BTreeMap::new();
    for e in fs::read_dir(dir)?.filter_map(|e| e.ok()) {
        let Ok(name) = e.file_name().into_string() else {
            continue;
        };
        let Some((stem, ext)) = name.split_once('.') else {
            continue;
        };
        let Ok(base) = stem.parse::<u64>() else {
            continue;
        };
        let f = out.entry(base).or_default();
        match ext {
            "log" => f.log = true,
            "s3" => f.s3 = true,
            "sum" => f.sum = true,
            _ => {}
        }
    }
    out.retain(|_, f| f.log || f.s3 || f.sum);
    Ok(out)
}

/// Exchange directory: the parent of `segments/` (standard layout).
fn exchange_root(dir: &Path) -> PathBuf {
    match (dir.file_name(), dir.parent()) {
        (Some(n), Some(parent)) if n == "segments" => parent.to_path_buf(),
        _ => dir.to_path_buf(),
    }
}

fn segment_end_of(bases: &[u64], base: u64, active_base: u64) -> u64 {
    bases
        .iter()
        .copied()
        .find(|&b| b > base)
        .unwrap_or(active_base)
}

/// Reads every batch of a closed segment (tiered ones through an unlinked
/// temporary file).
fn scan_segment(
    dir: &Path,
    base: u64,
    tiering: Option<&Tiering>,
    max_raw: u32,
    mut f: impl FnMut(&[StoredEvent]) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    let file = open_for_scan(dir, base, tiering)?;
    let len = file.metadata()?.len();
    let mut pos = 0;
    while let Some((_, records, next)) = master_log::read_batch_strict(&file, pos, len, max_raw)
        .map_err(|e| StorageError::CorruptedLog(format!("segmento fechado {base}: {e}")))?
    {
        f(&records)?;
        pos = next;
    }
    Ok(())
}

/// Copy of a tiered segment's summary kept in S3 (validated).
fn ensure_summary_from_s3(
    dir: &Path,
    base: u64,
    next_base: u64,
    tiering: Option<&Tiering>,
) -> Option<SegmentSummary> {
    let t = tiering?;
    let m = tiered_marker(dir, base, tiering).ok()??;
    let bytes = t
        .client
        .get(&key(m.prefix(t), base, "sum"))
        .ok()??;
    let s = summary::decode(&bytes).ok()?;
    if s.base_offset != base || s.last_offset >= next_base {
        return None;
    }
    summary::write(dir, &s).ok()?;
    Some(s)
}

/// Returns the segment's summary, regenerating it when missing or invalid:
/// local file, then the S3 copy, then a scan of the segment itself.
/// `Ok(None)` if the segment is not available at all.
fn ensure_summary(
    dir: &Path,
    base: u64,
    next_base: u64,
    tiering: Option<&Tiering>,
    max_raw: u32,
) -> Result<Option<SegmentSummary>, StorageError> {
    match summary::read(dir, base) {
        Ok(Some(s)) if s.last_offset < next_base => return Ok(Some(s)),
        Ok(None) => {}
        Ok(Some(_)) | Err(_) => {
            tracing::warn!(dir = %dir.display(), base, "invalid segment summary: regenerating");
        }
    }
    let local = dir.join(seg_name(base, "log")).exists();
    let tiered = dir.join(seg_name(base, "s3")).exists();
    if !local && tiered
        && let Some(s) = ensure_summary_from_s3(dir, base, next_base, tiering)
    {
        return Ok(Some(s));
    }
    if !local && !tiered {
        return Ok(None);
    }
    let mut b = SummaryBuilder::new(base);
    scan_segment(dir, base, tiering, max_raw, |records| {
        records.iter().for_each(|r| b.add_stored(r));
        Ok(())
    })?;
    if b.is_empty() {
        return Ok(None);
    }
    let s = b.finish();
    summary::write(dir, &s)?;
    tracing::info!(dir = %dir.display(), base, "segment summary regenerated");
    Ok(Some(s))
}

fn upload_summary(t: &Tiering, base: u64, m: &Marker, s: &SegmentSummary) -> Result<(), StorageError> {
    let bytes = summary::encode(s)?;
    t.client
        .put(
            &key(m.prefix(t), base, "sum"),
            &bytes,
            &[("x-amz-meta-crc32", crc32fast::hash(&bytes).to_string())],
        )
        .map_err(unavailable)
}

fn known_range(s: &SegmentSummary) -> LostRange {
    let mut sample: Vec<String> = s
        .aggregates
        .iter()
        .take(20)
        .map(|a| a.aggregate_id.clone())
        .collect();
    sample.sort();
    LostRange {
        from: s.base_offset,
        to: s.last_offset,
        summary_known: true,
        events: Some(s.events),
        aggregates_sample: sample,
        blocks_writes: false,
        accepted: false,
        object_missing: false,
    }
}

fn unknown_range(from: u64, to: u64) -> LostRange {
    LostRange {
        from,
        to,
        summary_known: false,
        events: None,
        aggregates_sample: vec![],
        blocks_writes: false,
        accepted: false,
        object_missing: false,
    }
}

fn read_log_start(root: &Path) -> u64 {
    fs::read_to_string(root.join("log_start"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(1)
        .max(1)
}

fn write_atomic(root: &Path, name: &str, bytes: &[u8]) -> Result<(), StorageError> {
    let path = root.join(name);
    let tmp = path.with_extension("tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, &path)?;
    sync_dir(root)?;
    Ok(())
}

fn write_log_start(root: &Path, start: u64) -> Result<(), StorageError> {
    write_atomic(root, "log_start", start.to_string().as_bytes())
}

/// Latest versions of aggregates whose events retention deleted.
fn read_retired(root: &Path) -> BTreeMap<String, u64> {
    fs::read(root.join("retired_versions.bin"))
        .ok()
        .and_then(|b| postcard::from_bytes(&b).ok())
        .unwrap_or_default()
}

fn write_retired(root: &Path, v: &BTreeMap<String, u64>) -> Result<(), StorageError> {
    let bytes = postcard::to_stdvec(v).map_err(|e| StorageError::Codec(e.to_string()))?;
    write_atomic(root, "retired_versions.bin", &bytes)
}

/// Best effort: a delete that cannot be recorded only leaves objects behind.
fn schedule_deletes(root: &Path, doomed: &[Doomed]) {
    let store = root.parent().unwrap_or(root);
    if let Err(e) = tier_objects::schedule_deletes(store, doomed) {
        tracing::warn!(dir = %root.display(), segments = doomed.len(), error = %e, "S3 deletes not recorded (objects left behind)");
    }
}

/// Uploads the files of a segment (extension, content, CRC32), checking each.
fn upload(t: &Tiering, prefix: &str, base: u64, files: &[(&str, &Vec<u8>, u32)]) -> Result<(), StorageError> {
    for &(ext, bytes, sum) in files {
        if bytes.is_empty() {
            continue; // no local `.idx`: readers scan the log instead
        }
        let key = key(prefix, base, ext);
        let len = bytes.len() as u64;
        if t.client.holds(&key, len, sum).map_err(unavailable)? {
            continue; // uploaded before a crash or an outage
        }
        t.client
            .put(&key, bytes, &[("x-amz-meta-crc32", sum.to_string())])
            .map_err(unavailable)?;
        // Verify the remote copy before touching the local one.
        if !t.client.holds(&key, len, sum).map_err(unavailable)? {
            return Err(StorageError::Unavailable(format!("S3 verification failed for {key}")));
        }
    }
    Ok(())
}

fn remove_segment_files(dir: &Path, base: u64) {
    for ext in ["log", "idx", "sum", "s3", "cold"] {
        let _ = fs::remove_file(dir.join(seg_name(base, ext)));
    }
}

fn lost_path(root: &Path) -> PathBuf {
    root.join("lost_ranges.json")
}

fn load_lost(root: &Path) -> Vec<LostRange> {
    fs::read(lost_path(root))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

fn save_lost(root: &Path, lost: &[LostRange]) -> Result<(), StorageError> {
    let path = lost_path(root);
    if lost.is_empty() {
        return match fs::remove_file(&path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        };
    }
    let tmp = path.with_extension("json.tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(&serde_json::to_vec_pretty(lost).map_err(|e| StorageError::Codec(e.to_string()))?)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, &path)?;
    sync_dir(root)?;
    Ok(())
}

/// Detected ranges keep the persisted acknowledgement and write block;
/// persisted ranges no longer detected (segment restored) are dropped.
fn merge_lost(detected: Vec<LostRange>, persisted: Vec<LostRange>) -> Vec<LostRange> {
    detected
        .into_iter()
        .map(|mut d| {
            if let Some(p) = persisted.iter().find(|p| p.from == d.from && p.to == d.to) {
                d.accepted = p.accepted;
                d.blocks_writes = !d.accepted && (d.blocks_writes || p.blocks_writes);
            }
            d
        })
        .collect()
}

fn seg_name(base: u64, ext: &str) -> String {
    format!("{base:020}.{ext}")
}

fn sync_dir(dir: &Path) -> std::io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Closed segment opened on demand: a local file kept in the LRU pool, or a
/// tiered segment downloaded into the [`super::cold_cache`].
#[derive(Debug)]
pub struct SegmentReader {
    file: File,
    len: u64,
    index: Vec<(u64, u64)>,
}

impl SegmentReader {
    /// Bytes of the segment's `.log`.
    pub fn bytes(&self) -> u64 {
        self.len
    }
}

struct ActiveWriter {
    base: u64,
    log: File,
    idx: File,
    len: u64,
    /// Summary of the active segment, written when it is rotated.
    summary: SummaryBuilder,
    /// A rotation started and may have written the summary: nothing more is
    /// appended to this segment, or a restart would miss it.
    closing: bool,
}

struct LogState {
    /// Closed segments: `base_offset -> .log path` (`BTreeMap` to resolve
    /// in O(log S) which segment holds an offset).
    closed: BTreeMap<u64, PathBuf>,
    active_base: u64,
    active_reader: Arc<File>,
    active_index: Vec<(u64, u64)>,
    active_len: u64,
    next_offset: u64,
    /// Offset ranges whose segment is gone (see `lost_ranges.json`).
    lost: Vec<LostRange>,
    /// Bumped by every reset: part of the batch cache key, read under this
    /// lock together with the files a reader is about to read.
    generation: u64,
}

impl LogState {
    fn lost_at(&self, offset: u64) -> Option<&LostRange> {
        self.lost.iter().find(|h| h.from <= offset && offset <= h.to)
    }

    /// First offset after `base` where another segment or a lost range starts.
    fn segment_end(&self, base: u64) -> u64 {
        let next_closed = self
            .closed
            .range(base + 1..)
            .next()
            .map(|(&b, _)| b)
            .unwrap_or(self.active_base);
        let next_lost = self
            .lost
            .iter()
            .map(|h| h.from)
            .filter(|&f| f > base)
            .min()
            .unwrap_or(u64::MAX);
        next_closed.min(next_lost)
    }
}

/// `ExchangeLog::read_many` stops once the batches it read add up to this.
const READ_MANY_BYTES: usize = 8 * 1024 * 1024;

pub struct ExchangeLog {
    /// Unique per opened log: the key of its segments in the cold cache.
    id: u64,
    dir: PathBuf,
    cfg: SegmentConfig,
    /// Runtime-tunable options (codec toggle without downtime).
    tunables: RwLock<(u64, CompressionPolicy)>,
    writer: Mutex<ActiveWriter>,
    state: RwLock<LogState>,
    pool: Mutex<LruCache<u64, Arc<SegmentReader>>>,
    /// On-disk aggregate index (versions, ReadAggregate, snapshots,
    /// idempotency).
    agg_index: AggregateIndex,
    idempotency_window_ms: AtomicU64,
    /// Exchange directory (parent of `segments/`).
    root: PathBuf,
    /// Closed segments still waiting for their summary (legacy logs).
    summaries_pending: AtomicU64,
    /// First offset still stored (retention moves it forward).
    log_start: AtomicU64,
    /// Held while the retired versions and the log start change together.
    retiring: Mutex<()>,
    /// Segments whose cold compaction failed (e.g. no space for the copy).
    compact_failed: Mutex<HashSet<u64>>,
    /// The exchange was deleted (see [`Self::drop_objects`]).
    dropped: AtomicBool,
    /// Held to mark a segment as tiered, and to delete segments: an upload
    /// that ends after its segment is gone is deleted from S3 instead.
    marking: Mutex<()>,
    /// Held while downloading a tiered segment, by segment base.
    downloads: [Mutex<()>; 16],
}

impl Drop for ExchangeLog {
    fn drop(&mut self) {
        // Exchange deleted or store closed: its downloads are no use to anyone.
        super::cold_cache::forget_log(self.id);
        super::batch_cache::forget_log(self.id);
    }
}

/// Recovery statistics (useful for chaos tests and boot logs).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RecoveryReport {
    pub segments: usize,
    pub truncated_bytes: u64,
    pub next_offset: u64,
}

impl ExchangeLog {
    /// Opens (or creates) the log in `dir`.
    ///
    /// 1. The active segment is validated batch by batch (CRC32) and its
    ///    partial tail truncated; its `.idx` is rebuilt.
    /// 2. Closed segments are **not read**: each is classified through its
    ///    summary — present, lost with summary (versions known, writes
    ///    safe), or lost without summary (an unknown range).
    /// 3. The aggregate index catches up: from summaries alone when it was
    ///    lost, or by re-reading only the recent segments it lags behind.
    /// 4. Lost ranges are persisted in `lost_ranges.json`, so a write block
    ///    or an operator acknowledgement survives restarts.
    pub fn open(dir: &Path, cfg: SegmentConfig) -> Result<(Self, RecoveryReport), StorageError> {
        fs::create_dir_all(dir)?;
        let root = exchange_root(dir);
        let max_raw = cfg.max_batch_raw_bytes;
        let tiering = cfg.tiering.as_deref();
        let window = cfg.idempotency_window_ms;
        let now = now_ms();
        let mut files = list_segments(dir)?;
        // Retention: segments entirely below the recorded log start were
        // being deleted when the process stopped; finish the job.
        let log_start = read_log_start(&root);
        let doomed: Vec<u64> = files
            .keys()
            .copied()
            .zip(files.keys().copied().skip(1))
            .filter(|&(_, next)| next <= log_start)
            .map(|(b, _)| b)
            .collect();
        if let Some(t) = tiering {
            let objects: Vec<Doomed> = doomed
                .iter()
                .filter_map(|&b| Doomed::of_segment(&root, dir, b, t))
                .collect();
            schedule_deletes(&root, &objects);
        }
        for b in doomed {
            remove_segment_files(dir, b);
            files.remove(&b);
        }
        // A marker that cannot be read says nothing about S3: with the local
        // segment still here, it is uploaded again.
        for (&b, f) in files.iter_mut() {
            if f.s3 && f.log && tier_objects::read_marker(dir, b).is_none() {
                fs::remove_file(tier_objects::marker_path(dir, b))?;
                f.s3 = false;
            }
        }

        let agg_dir = root.join("aggregate_idx");
        let mut agg_index = AggregateIndex::open(&agg_dir)?;
        let mut indexed_upto = agg_index.indexed_upto()?;

        // 1) Active segment: the newest one with a `.log` and no summary. A
        //    newest segment that already has a summary was closed right
        //    before a crash (or is lost): a new active segment follows it.
        let active_base = match files.iter().next_back().map(|(&b, &f)| (b, f)) {
            None => 1,
            Some((b, f)) if f.log && !f.sum => b,
            Some((b, _)) => {
                let after = ensure_summary(dir, b, u64::MAX, tiering, max_raw)
                    .ok()
                    .flatten()
                    .map(|s| s.last_offset + 1)
                    .unwrap_or(b + 1);
                after.max(indexed_upto + 1)
            }
        };
        if !files.get(&active_base).is_some_and(|f| f.log) {
            File::create(dir.join(seg_name(active_base, "log")))?.sync_all()?;
            File::create(dir.join(seg_name(active_base, "idx")))?.sync_all()?;
            sync_dir(dir)?;
            files.insert(active_base, SegFiles { log: true, ..Default::default() });
        }
        let log_path = dir.join(seg_name(active_base, "log"));
        let idx_path = dir.join(seg_name(active_base, "idx"));
        let log = OpenOptions::new().read(true).append(true).open(&log_path)?;
        let file_len = log.metadata()?.len();
        let mut pos = 0u64;
        let mut index = Vec::new();
        let mut active_entries: Vec<IndexEntry> = Vec::new();
        let mut builder = SummaryBuilder::new(active_base);
        let mut next_offset = active_base;
        loop {
            match master_log::read_batch_at(&log, pos, file_len, max_raw) {
                BatchRead::Ok {
                    header,
                    records,
                    next_pos,
                } => {
                    records.iter().for_each(|r| builder.add_stored(r));
                    active_entries.extend(entries_of(&records));
                    index.push((header.base_offset, pos));
                    next_offset = records.last().unwrap().global_offset + 1;
                    pos = next_pos;
                }
                BatchRead::Eof => break,
                BatchRead::Torn(reason) => {
                    tracing::warn!(
                        segment = %log_path.display(),
                        position = pos,
                        lost_bytes = file_len - pos,
                        %reason,
                        "truncando final parcial do segmento ativo"
                    );
                    break;
                }
            }
        }
        let truncated = file_len - pos;
        if truncated > 0 {
            log.set_len(pos)?;
            log.sync_all()?;
        }
        let mut idx = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&idx_path)?;
        offset_index::write_all(&mut idx, active_base, &index)?;
        drop(idx);
        let idx = OpenOptions::new().append(true).open(&idx_path)?;

        // The index may only lag behind the log. If it is ahead (bytes lost
        // after being indexed, e.g. disk corruption), rebuild it.
        if indexed_upto > 0 && indexed_upto >= next_offset {
            tracing::warn!(dir = %dir.display(), indexed_upto, next_offset, "aggregate index ahead of the log: rebuilding");
            drop(agg_index);
            fs::remove_dir_all(&agg_dir)?;
            agg_index = AggregateIndex::open(&agg_dir)?;
            indexed_upto = 0;
        }
        let upgrade = agg_index.schema()? < SCHEMA_VERSION;

        // 2) Closed segments, classified by their summaries.
        let bases: Vec<u64> = files.keys().copied().filter(|&b| b < active_base).collect();
        let mut closed = BTreeMap::new();
        let mut summaries: BTreeMap<u64, SegmentSummary> = BTreeMap::new();
        let mut detected: Vec<LostRange> = Vec::new();
        let mut pending_summaries = 0u64;
        if let Some(&first) = bases.first()
            && first > log_start
        {
            detected.push(unknown_range(log_start, first - 1));
        }
        for (i, &base) in bases.iter().enumerate() {
            let next = bases.get(i + 1).copied().unwrap_or(active_base);
            let f = files[&base];
            let mut sum = match summary::read(dir, base) {
                Ok(Some(s)) if s.last_offset < next => Some(s),
                Ok(None) => None,
                Ok(Some(_)) | Err(_) => {
                    tracing::warn!(dir = %dir.display(), base, "invalid segment summary: will be regenerated");
                    None
                }
            };
            let mut available = f.log || f.s3;
            if !available
                && sum.is_some()
                && let Some(t) = tiering
                && matches!(rebuild_marker(dir, base, t), Ok(Some(_)))
            {
                tracing::warn!(dir = %dir.display(), base, "local copy of a tiered segment was lost: restored from S3");
                available = true;
            }
            if available && sum.is_none() && (f.s3 || !f.log) {
                // A tiered segment keeps a copy of its summary in S3.
                sum = ensure_summary_from_s3(dir, base, next, tiering);
            }
            if available {
                closed.insert(base, dir.join(seg_name(base, "log")));
                if sum.is_none() {
                    pending_summaries += 1;
                }
            } else {
                let to = sum.as_ref().map(|s| s.last_offset).unwrap_or(next - 1);
                detected.push(match &sum {
                    Some(s) => known_range(s),
                    None => unknown_range(base, to),
                });
            }
            if let Some(s) = &sum
                && s.last_offset + 1 < next
            {
                // Segment(s) between this one and the next vanished with
                // their summaries: only the range is known.
                detected.push(unknown_range(s.last_offset + 1, next - 1));
            }
            if let Some(s) = sum {
                summaries.insert(base, s);
            }
        }

        // 3) Aggregate index catch-up.
        // (Retention may have deleted every segment: the versions of their
        // aggregates are still known.)
        let rebuild = indexed_upto == 0 && (!bases.is_empty() || log_start > 1);
        if rebuild {
            tracing::warn!(dir = %dir.display(), segments = bases.len(), "rebuilding the aggregate index from segment summaries");
            for &base in closed.keys() {
                if let std::collections::btree_map::Entry::Vacant(slot) = summaries.entry(base) {
                    let next = segment_end_of(&bases, base, active_base);
                    if let Some(s) = ensure_summary(dir, base, next, tiering, max_raw)? {
                        slot.insert(s);
                        pending_summaries = pending_summaries.saturating_sub(1);
                    }
                }
            }
            let all: Vec<&SegmentSummary> = summaries.values().collect();
            for chunk in all.chunks(1024) {
                agg_index.apply_summaries(chunk, None, None)?;
            }
            // Versions of aggregates whose events retention deleted.
            agg_index.apply_versions(&read_retired(&root))?;
            agg_index.apply_summaries(&[], Some(active_base), Some(active_base - 1))?;
            for h in detected.iter_mut().filter(|h| !h.summary_known) {
                h.blocks_writes = true;
            }
            indexed_upto = active_base - 1;
        } else {
            // Re-read only the recent closed segments the index lags behind
            // (lazy index commits); lost ones contribute their summaries.
            let mut pending: Vec<IndexEntry> = Vec::new();
            for &base in &bases {
                let next = segment_end_of(&bases, base, active_base);
                if next - 1 <= indexed_upto {
                    continue;
                }
                if closed.contains_key(&base) {
                    scan_segment(dir, base, tiering, max_raw, |records| {
                        pending.extend(
                            entries_of(records)
                                .into_iter()
                                .filter(|e| e.global_offset > indexed_upto),
                        );
                        if pending.len() >= REPLAY_CHUNK {
                            let upto = pending.last().unwrap().global_offset;
                            agg_index.record(&pending, upto, false, window, now)?;
                            pending.clear();
                        }
                        Ok(())
                    })?;
                } else if let Some(s) = summaries.get(&base) {
                    agg_index.apply_summaries(&[s], None, None)?;
                }
            }
            if !pending.is_empty() {
                let upto = pending.last().unwrap().global_offset;
                agg_index.record(&pending, upto, false, window, now)?;
            }
            for h in detected.iter_mut() {
                if !h.summary_known && h.to > indexed_upto {
                    h.blocks_writes = true;
                }
            }
        }
        let fresh: Vec<IndexEntry> = active_entries
            .into_iter()
            .filter(|e| e.global_offset > indexed_upto)
            .collect();
        if !fresh.is_empty() || next_offset - 1 > indexed_upto {
            agg_index.record(&fresh, next_offset - 1, true, window, now)?;
        }

        // 4) Lost ranges: merge with what was persisted (blocks and
        //    acknowledgements survive restarts; restored segments drop out).
        let persisted = load_lost(&root);
        // An accepted loss in S3 is still accepted; one that was not is
        // forgotten, and found again if the object did not come back.
        detected.extend(
            persisted
                .iter()
                .filter(|h| h.object_missing && h.accepted && closed.contains_key(&h.from))
                .cloned(),
        );
        let lost = merge_lost(detected, persisted);
        save_lost(&root, &lost)?;
        for h in &lost {
            tracing::error!(dir = %dir.display(), from = h.from, to = h.to, summary_known = h.summary_known, blocks_writes = h.blocks_writes, accepted = h.accepted, "lost log range");
        }

        let report = RecoveryReport {
            segments: files.len(),
            truncated_bytes: truncated,
            next_offset,
        };
        let cap = NonZeroUsize::new(cfg.max_open_segments.max(1)).unwrap();
        let mut me = Self {
            id: super::cold_cache::next_log_id(),
            dir: dir.to_path_buf(),
            writer: Mutex::new(ActiveWriter {
                base: active_base,
                log,
                idx,
                len: pos,
                summary: builder,
                closing: false,
            }),
            state: RwLock::new(LogState {
                closed,
                active_base,
                active_reader: Arc::new(File::open(&log_path)?),
                active_index: index,
                active_len: pos,
                next_offset,
                lost,
                generation: 0,
            }),
            agg_index,
            compact_failed: Mutex::default(),
            dropped: AtomicBool::new(false),
            marking: Mutex::default(),
            downloads: Default::default(),
            idempotency_window_ms: AtomicU64::new(window),
            pool: Mutex::new(LruCache::new(cap)),
            tunables: RwLock::new((cfg.segment_max_bytes, cfg.compression)),
            root,
            summaries_pending: AtomicU64::new(pending_summaries),
            log_start: AtomicU64::new(log_start),
            retiring: Mutex::default(),
            cfg,
        };
        if upgrade {
            me.upgrade_message_ids()?;
        }
        // Rows of events retention deleted before it pruned the index (up to
        // v0.2.0 it never did, and a failed pass leaves some): one walk over
        // every aggregate, skipped once the marker covers the log start.
        let pruned = me.prune_index_full()?;
        if pruned >= COMPACT_AFTER_PRUNED_ROWS {
            let compacted = me.agg_index.compact()?;
            tracing::info!(dir = %me.dir.display(), pruned, compacted, "aggregate index: rows below the log start deleted");
        } else if pruned > 0 {
            tracing::info!(dir = %me.dir.display(), pruned, "aggregate index: rows below the log start deleted");
        }
        me.agg_index.set_auto_durable(me.cfg.sync_appends);
        Ok((me, report))
    }

    pub fn log_start(&self) -> u64 {
        self.log_start.load(Ordering::Acquire)
    }

    /// `(first offset, last offset, bytes)` of every stored segment.
    pub fn segment_sizes(&self) -> Vec<(u64, u64, u64)> {
        let st = self.state.read().unwrap();
        let mut out: Vec<(u64, u64, u64)> = st
            .closed
            .keys()
            .map(|&b| {
                let end = st.segment_end(b);
                let local = fs::metadata(self.dir.join(seg_name(b, "log"))).map(|m| m.len()).ok();
                // Tiered: the marker records "crc len".
                let bytes = local.unwrap_or_else(|| {
                    tier_objects::read_marker(&self.dir, b).and_then(|m| m.len).unwrap_or(0)
                });
                (b, end.saturating_sub(1), bytes)
            })
            .collect();
        if st.next_offset > st.active_base {
            out.push((st.active_base, st.next_offset - 1, st.active_len));
        }
        out
    }

    /// Retention: deletes every closed segment lying entirely below
    /// `before`, local copy and S3 copy alike. An active segment holding
    /// events below `before` is closed first, whatever its size: otherwise a
    /// quiet exchange would keep them until it fills up. `before` past the
    /// head leaves the log empty; its new active segment is named after the
    /// next offset, so offsets keep counting. Crash-safe order: the versions of the aggregates being
    /// deleted are merged into `retired_versions.bin` (so an index rebuild
    /// still knows them) and the new log start is recorded *before* any file
    /// is removed. Returns the new log start.
    pub fn truncate_before(&self, before: u64) -> Result<u64, StorageError> {
        {
            let mut w = self.writer.lock().unwrap();
            if w.len > 0 && before > w.base {
                let next = self.state.read().unwrap().next_offset;
                self.rotate(&mut w, next)?;
            }
        }
        let victims: Vec<(u64, u64)> = {
            let st = self.state.read().unwrap();
            st.closed
                .keys()
                .map(|&b| (b, st.segment_end(b)))
                .filter(|&(_, end)| end <= before && end <= st.active_base)
                .collect()
        };
        let Some(&(_, new_start)) = victims.last() else {
            return Ok(self.log_start());
        };
        let old_start = self.log_start();
        let tiering = self.cfg.tiering.as_deref();
        let mut retired = read_retired(&self.root);
        // The aggregates of the deleted segments: the only ones with index
        // rows to delete, unless a segment has no summary to name them.
        let mut touched: BTreeSet<String> = BTreeSet::new();
        let mut all_named = true;
        for &(b, end) in &victims {
            if let Some(sum) = ensure_summary(&self.dir, b, end, tiering, self.cfg.max_batch_raw_bytes)? {
                for r in sum.aggregates {
                    let v = retired.entry(r.aggregate_id.clone()).or_insert(0);
                    *v = (*v).max(r.last_version);
                    touched.insert(r.aggregate_id);
                }
            } else {
                all_named = false;
            }
        }
        {
            let _retiring = self.retiring.lock().unwrap();
            write_retired(&self.root, &retired)?;
            write_log_start(&self.root, new_start)?;
            self.log_start.store(new_start, Ordering::Release);
        }
        {
            let mut st = self.state.write().unwrap();
            for &(b, _) in &victims {
                st.closed.remove(&b);
            }
            st.lost.retain(|h| h.to >= new_start);
            save_lost(&self.root, &st.lost)?;
        }
        let mut pool = self.pool.lock().unwrap();
        for &(b, _) in &victims {
            pool.pop(&b);
            super::cold_cache::forget(&(self.id, b));
        }
        drop(pool);
        let marking = self.marking.lock().unwrap();
        // Recorded before the markers go: S3 may be down for the deletes.
        if let Some(t) = tiering {
            let objects: Vec<Doomed> = victims
                .iter()
                .filter_map(|&(b, _)| Doomed::of_segment(&self.root, &self.dir, b, t))
                .collect();
            schedule_deletes(&self.root, &objects);
        }
        for &(b, _) in &victims {
            remove_segment_files(&self.dir, b);
        }
        drop(marking);
        tracing::info!(dir = %self.dir.display(), segments = victims.len(), new_start, "retention: segments deleted");
        // The files are gone and the new start is recorded: a failure here
        // only leaves rows the next boot deletes (the marker stays behind).
        if let Err(e) = self.prune_retired(old_start, new_start, touched, all_named) {
            tracing::warn!(dir = %self.dir.display(), error = %e, "retention: aggregate index not pruned");
        }
        Ok(new_start)
    }

    /// Drops every segment and restarts the log empty at `start` (Raft
    /// catch-up past events retention deleted on the leader). Aggregate
    /// versions stay in the index and in `retired_versions.bin`.
    pub fn reset(&self, start: u64) -> Result<(), StorageError> {
        let mut w = self.writer.lock().unwrap();
        super::cold_cache::forget_log(self.id);
        super::batch_cache::forget_log(self.id);
        let bases: Vec<u64> = list_segments(&self.dir)?.keys().copied().collect();
        let mut retired = read_retired(&self.root);
        for &b in &bases {
            if let Ok(Some(sum)) = summary::read(&self.dir, b) {
                for r in sum.aggregates {
                    let v = retired.entry(r.aggregate_id).or_insert(0);
                    *v = (*v).max(r.last_version);
                }
            }
        }
        // Every event is gone after a reset, so every version the index
        // knows (active segment included) is retired.
        for (a, v) in self.agg_index.all_versions()? {
            let cur = retired.entry(a).or_insert(0);
            *cur = (*cur).max(v);
        }
        let retiring = self.retiring.lock().unwrap();
        write_retired(&self.root, &retired)?;
        write_log_start(&self.root, start)?;
        let log_path = self.dir.join(seg_name(start, "log"));
        let idx_path = self.dir.join(seg_name(start, "idx"));
        let marking = self.marking.lock().unwrap();
        // Only this replica starts over: objects under the old shared names
        // may still be in use by the others.
        self.doom_objects(false);
        for &b in &bases {
            remove_segment_files(&self.dir, b);
        }
        drop(marking);
        let log = OpenOptions::new().create(true).read(true).append(true).open(&log_path)?;
        let idx = OpenOptions::new().create(true).append(true).open(&idx_path)?;
        sync_dir(&self.dir)?;
        *w = ActiveWriter {
            base: start,
            log,
            idx,
            len: 0,
            summary: SummaryBuilder::new(start),
            closing: false,
        };
        let mut st = self.state.write().unwrap();
        st.closed.clear();
        st.generation += 1;
        st.active_base = start;
        st.active_reader = Arc::new(File::open(&log_path)?);
        st.active_index.clear();
        st.active_len = 0;
        st.next_offset = start;
        st.lost.clear();
        save_lost(&self.root, &st.lost)?;
        drop(st);
        self.pool.lock().unwrap().clear();
        self.log_start.store(start, Ordering::Release);
        drop(retiring);
        self.agg_index.apply_summaries(&[], None, Some(start - 1))?;
        // As in retention, the segments are already gone: rows left behind
        // only wait for the next boot.
        if let Err(e) = self.agg_index.clear_aggregate_rows(start) {
            tracing::warn!(dir = %self.dir.display(), error = %e, "reset: aggregate index not cleared");
        }
        Ok(())
    }

    /// The exchange is being deleted: schedules the delete of every object it
    /// has in S3. An upload in progress sees `dropped` and cleans up itself.
    pub fn drop_objects(&self) {
        self.dropped.store(true, Ordering::SeqCst);
        let _marking = self.marking.lock().unwrap();
        self.doom_objects(true);
    }

    /// Schedules the delete of the objects of every segment, those uploaded
    /// but not marked yet included, and moves on to new keys. `shared`: also
    /// those under the names of 0.3.1 and earlier.
    fn doom_objects(&self, shared: bool) {
        let Some(t) = self.cfg.tiering.as_deref() else { return };
        let Ok(files) = list_segments(&self.dir) else { return };
        let objects: Vec<Doomed> = files
            .keys()
            .filter_map(|&b| Doomed::of_segment(&self.root, &self.dir, b, t))
            .filter(|d| shared || d.only_if.is_none())
            .collect();
        schedule_deletes(&self.root, &objects);
        tier_objects::renew_prefix(&self.root);
    }

    /// S3 answered that a tiered segment's object does not exist: records its
    /// range as lost, so reads skip it and the health report shows it.
    fn object_lost(&self, base: u64) -> StorageError {
        let mut st = self.state.write().unwrap();
        if let Some(h) = st.lost_at(base) {
            return StorageError::DataLoss { from: h.from, to: h.to };
        }
        let mut h = match summary::read(&self.dir, base) {
            Ok(Some(s)) => known_range(&s),
            _ => unknown_range(base, st.segment_end(base).saturating_sub(1).max(base)),
        };
        h.object_missing = true;
        let e = StorageError::DataLoss { from: h.from, to: h.to };
        if !st.closed.contains_key(&base) {
            return e; // retention deleted it during the read
        }
        tracing::error!(dir = %self.dir.display(), from = h.from, to = h.to, "tiered segment missing in S3: its events are lost");
        st.lost.push(h);
        if let Err(e) = save_lost(&self.root, &st.lost) {
            tracing::warn!(dir = %self.dir.display(), error = %e, "lost range not recorded");
        }
        e
    }

    /// Retention's share of the index cleanup: the rows of the aggregates
    /// the deleted segments named, in commits of at most
    /// [`PRUNE_RETIRED_BATCH`] rows. When nothing was left below `old_start`
    /// and every deleted segment named its aggregates, that is every row
    /// below `new_start`, and the marker moves there. Otherwise one walk over
    /// every aggregate does it (rare: a segment without a summary).
    fn prune_retired(
        &self,
        old_start: u64,
        new_start: u64,
        touched: BTreeSet<String>,
        all_named: bool,
    ) -> Result<usize, StorageError> {
        let clean = old_start <= self.agg_index.pruned_below()?.max(1);
        if !(clean && all_named) {
            return self.prune_index_full();
        }
        let touched: Vec<String> = touched.into_iter().collect();
        let n = self.prune_aggregates(&touched, new_start)?;
        self.agg_index.set_pruned_below(new_start)?;
        Ok(n)
    }

    /// Deletes the rows of `aggregates` below `start`, in commits of at most
    /// [`PRUNE_RETIRED_BATCH`] rows, so appends never wait behind one long
    /// commit. Returns how many went.
    fn prune_aggregates(&self, aggregates: &[String], start: u64) -> Result<usize, StorageError> {
        let mut rest = aggregates;
        let mut total = 0;
        while !rest.is_empty() {
            let (n, done) = self.agg_index.prune_aggregates(rest, start, PRUNE_RETIRED_BATCH)?;
            total += n;
            rest = &rest[done..];
        }
        Ok(total)
    }

    /// Deletes every aggregate index row below the log start, walking all
    /// aggregates once in pages of [`PRUNE_SCAN_PAGE`], then records the
    /// marker so later boots skip the walk. A no-op when the marker already
    /// covers the log start. Returns how many rows went.
    fn prune_index_full(&self) -> Result<usize, StorageError> {
        let start = self.log_start();
        if start <= self.agg_index.pruned_below()?.max(1) {
            return Ok(0);
        }
        let mut total = 0;
        let mut after: Option<String> = None;
        loop {
            let page = self.agg_index.aggregate_page(after.as_deref(), PRUNE_SCAN_PAGE)?;
            let Some(last) = page.last().cloned() else { break };
            total += self.prune_aggregates(&page, start)?;
            after = Some(last);
        }
        self.agg_index.set_pruned_below(start)?;
        Ok(total)
    }

    /// Versions of aggregates as of `log_start - 1`.
    pub fn retired_versions(&self) -> BTreeMap<String, u64> {
        let _retiring = self.retiring.lock().unwrap();
        read_retired(&self.root)
    }

    /// Raises version floors (restore / snapshot install on an empty log).
    pub fn seed_versions(&self, versions: &[(String, u64)]) -> Result<(), StorageError> {
        if versions.is_empty() {
            return Ok(());
        }
        let _w = self.writer.lock().unwrap();
        let mut retired = read_retired(&self.root);
        for (a, v) in versions {
            let cur = retired.entry(a.clone()).or_insert(0);
            *cur = (*cur).max(*v);
        }
        write_retired(&self.root, &retired)?;
        self.agg_index.apply_versions(&retired)
    }

    /// Integrity report of this log.
    pub fn health(&self) -> StorageHealth {
        let st = self.state.read().unwrap();
        let state = if st.lost.is_empty() {
            "healthy"
        } else if st.lost.iter().any(|h| h.blocks_writes) {
            "writes_blocked"
        } else if st.lost.iter().any(|h| !h.accepted) {
            "degraded"
        } else {
            "loss_accepted"
        };
        StorageHealth {
            state: state.into(),
            lost: st.lost.clone(),
            summaries_pending: self.summaries_pending.load(Ordering::Relaxed),
        }
    }

    /// Operator acknowledgement of every lost range: reads skip them and
    /// writes are unblocked. Persisted before it takes effect.
    pub fn accept_data_loss(&self) -> Result<StorageHealth, StorageError> {
        {
            let mut st = self.state.write().unwrap();
            let mut lost = st.lost.clone();
            for h in &mut lost {
                h.accepted = true;
                h.blocks_writes = false;
            }
            save_lost(&self.root, &lost)?;
            for h in &lost {
                tracing::warn!(dir = %self.dir.display(), from = h.from, to = h.to, "lost log range acknowledged by the operator");
            }
            st.lost = lost;
        }
        Ok(self.health())
    }

    /// Generates the summaries legacy closed segments are missing (tiered
    /// ones are streamed from S3 through a temporary file). Runs in the
    /// background; failures are retried on the next boot.
    pub fn backfill_summaries(&self) -> Result<usize, StorageError> {
        let bases: Vec<(u64, u64)> = {
            let st = self.state.read().unwrap();
            st.closed
                .keys()
                .map(|&b| (b, st.segment_end(b)))
                .filter(|&(b, end)| {
                    !matches!(summary::read(&self.dir, b), Ok(Some(s)) if s.last_offset < end)
                })
                .collect()
        };
        let mut done = 0;
        for (base, end) in bases {
            match ensure_summary(&self.dir, base, end, self.cfg.tiering.as_deref(), self.cfg.max_batch_raw_bytes) {
                Ok(Some(s)) => {
                    self.agg_index.apply_summaries(&[&s], None, None)?;
                    if let Some(t) = self.cfg.tiering.as_deref()
                        && let Some(m) = tier_objects::read_marker(&self.dir, base)
                    {
                        let _ = upload_summary(t, base, &m, &s);
                    }
                    done += 1;
                    let _ = self.summaries_pending.try_update(
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                        |n| Some(n.saturating_sub(1)),
                    );
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(dir = %self.dir.display(), base, error = %e, "summary backfill failed; will retry on next boot");
                }
            }
        }
        Ok(done)
    }

    /// Upgrades a layout 1-2 index in place: only the idempotency tables are
    /// rebuilt, from the newest segments back to the start of the window.
    /// Older (and tiered) segments are never read — their message ids are
    /// outside the window anyway.
    fn upgrade_message_ids(&self) -> Result<(), StorageError> {
        let window = self.idempotency_window_ms.load(Ordering::Relaxed);
        self.agg_index.begin_upgrade()?;
        let now = now_ms();
        let cutoff = now.saturating_sub(window);
        let (closed, active_base, next) = {
            let st = self.state.read().unwrap();
            (
                st.closed.keys().copied().collect::<Vec<_>>(),
                st.active_base,
                st.next_offset,
            )
        };
        // (base, end exclusive), newest first.
        let mut spans = vec![(active_base, next)];
        let mut end = active_base;
        for &b in closed.iter().rev() {
            spans.push((b, end));
            end = b;
        }
        let mut indexed = 0usize;
        for (base, end) in spans {
            if window == 0 {
                break;
            }
            if base >= end {
                continue;
            }
            if base != active_base {
                // The summary says whether the segment reaches the window
                // without reading it.
                if let Ok(Some(sum)) = summary::read(&self.dir, base)
                    && !within_window(sum.max_timestamp_ms, window, now)
                {
                    break;
                }
                if !self.dir.join(seg_name(base, "log")).exists() {
                    tracing::warn!(dir = %self.dir.display(), base, "idempotency upgrade stops at a tiered segment");
                    break;
                }
            }
            let mut from = base;
            let mut oldest = u64::MAX;
            let mut entries: Vec<IndexEntry> = Vec::new();
            while from < end {
                let page = self.read_from(from, (end - from).min(4096) as usize)?;
                let Some(last) = page.last() else { break };
                from = last.global_offset + 1;
                let page: Vec<StoredEvent> =
                    page.into_iter().filter(|e| e.global_offset < end).collect();
                oldest = page.iter().map(|e| e.timestamp_ms).fold(oldest, u64::min);
                entries.extend(
                    entries_of(&page)
                        .into_iter()
                        .filter(|e| e.message_id.is_some())
                        .filter(|e| within_window(e.timestamp_ms, window, now)),
                );
            }
            // Newest first, so an id written twice keeps its latest write.
            entries.reverse();
            indexed += entries.len();
            for chunk in entries.chunks(REPLAY_CHUNK) {
                self.agg_index.record_message_ids(chunk, window, now)?;
            }
            if oldest <= cutoff {
                break;
            }
        }
        self.agg_index.mark_current_schema()?;
        tracing::info!(dir = %self.dir.display(), indexed, "idempotency index upgraded (window backfill)");
        Ok(())
    }

    pub fn latest_offset(&self) -> u64 {
        self.state.read().unwrap().next_offset - 1
    }

    /// Whether a read from `from` lands near the head of the log: in the
    /// active segment or the newest closed one. Those reads serve live
    /// deliveries; anything older is history (replays, lagging queues).
    pub fn reads_tail(&self, from: u64) -> bool {
        from >= self.tail_floor()
    }

    /// First offset of the tail (see [`Self::reads_tail`]).
    pub fn tail_floor(&self) -> u64 {
        let st = self.state.read().unwrap();
        st.closed.keys().next_back().copied().unwrap_or(st.active_base)
    }

    pub fn latest_version(&self, aggregate_id: &str) -> Result<Option<u64>, StorageError> {
        self.agg_index.latest_version(aggregate_id)
    }

    /// `ReadAggregate` through the on-disk aggregate index. Below
    /// `fine_from` (index rebuilt from summaries) the coarse index names the
    /// segments holding the aggregate, which are scanned for it.
    pub fn read_aggregate(
        &self,
        aggregate_id: &str,
        from_version: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError> {
        let mut out = Vec::new();
        let mut next_version = from_version;
        let fine_from = self.agg_index.fine_from()?;
        if fine_from > 1 {
            for (_, last, base) in self.agg_index.coarse_ranges(aggregate_id, from_version)? {
                if base >= fine_from || out.len() >= limit {
                    continue;
                }
                let (end, lost) = {
                    let st = self.state.read().unwrap();
                    (st.segment_end(base), st.lost_at(base).cloned())
                };
                if let Some(h) = lost {
                    if !h.accepted {
                        return Err(StorageError::DataLoss {
                            from: h.from,
                            to: h.to,
                        });
                    }
                    next_version = next_version.max(last + 1);
                    continue;
                }
                let mut from = base;
                while from < end && out.len() < limit {
                    // Never past this segment: the next one may be tiered.
                    let page = self.read_from(from, (end - from).min(4096) as usize)?;
                    let Some(tail) = page.last() else { break };
                    from = tail.global_offset + 1;
                    out.extend(page.into_iter().filter(|e| {
                        e.global_offset < end
                            && !e.dead_letter_copy
                            && e.aggregate_id.as_deref() == Some(aggregate_id)
                            && e.version.is_some_and(|v| v >= next_version)
                    }));
                }
                next_version = next_version.max(last + 1);
            }
            out.sort_by_key(|e| e.version);
            out.truncate(limit);
        }
        let remaining = limit.saturating_sub(out.len());
        if remaining == 0 {
            return Ok(out);
        }
        for off in self
            .agg_index
            .offsets(aggregate_id, next_version, remaining)?
        {
            if let Some(e) = self
                .read_from(off, 1)?
                .into_iter()
                .find(|e| e.global_offset == off)
            {
                out.push(e);
            }
        }
        Ok(out)
    }

    pub fn save_snapshot(
        &self,
        aggregate_id: &str,
        snap: &AggregateSnapshot,
    ) -> Result<(), StorageError> {
        self.agg_index.save_snapshot(aggregate_id, snap)
    }

    pub fn load_snapshot(
        &self,
        aggregate_id: &str,
    ) -> Result<Option<AggregateSnapshot>, StorageError> {
        self.agg_index.load_snapshot(aggregate_id)
    }

    /// Changes the segment size and compression policy for **new** batches.
    pub fn set_options(&self, segment_max_bytes: u64, policy: CompressionPolicy) {
        *self.tunables.write().unwrap() = (segment_max_bytes, policy);
    }

    pub fn set_idempotency_window(&self, window_ms: u64) {
        self.idempotency_window_ms.store(window_ms, Ordering::Relaxed);
    }

    /// Persistent idempotency lookup through the on-disk index.
    pub fn find_message_ids(
        &self,
        keys: &[MessageKey],
        window_ms: u64,
    ) -> Result<Vec<Option<MessageHit>>, StorageError> {
        self.agg_index.find_message_ids(keys, window_ms, now_ms())
    }

    pub fn policy(&self) -> CompressionPolicy {
        self.tunables.read().unwrap().1
    }

    /// Recompresses closed segments with the cold codec (`x-cold-compression-codec`).
    /// Returns how many segments were compacted. Crash-safe sequence:
    /// 1. write `{base}.log.compacting` and fsync;
    /// 2. remove the old `.idx` (a missing index is rebuilt by scanning);
    /// 3. atomically rename the new log over the old one;
    /// 4. write the new `.idx`, then the `{base}.cold` marker.
    ///
    /// The history is never deleted: only re-encoded batch by batch, with the
    /// same offsets and records.
    pub fn compact_cold(&self, max_segments: usize) -> Result<usize, StorageError> {
        let policy = self.policy();
        if policy.cold == Codec::None {
            return Ok(0);
        }
        let candidates: Vec<u64> = {
            let st = self.state.read().unwrap();
            st.closed
                .keys()
                .copied()
                .filter(|b| !self.dir.join(seg_name(*b, "cold")).exists())
                .filter(|b| self.dir.join(seg_name(*b, "log")).exists())
                .collect()
        };
        let mut done = 0;
        for base in candidates {
            if done >= max_segments {
                break;
            }
            match self.compact_segment(base, policy) {
                Ok(()) => {
                    self.compact_failed.lock().unwrap().remove(&base);
                    done += 1;
                }
                // A damaged segment stays as it is, and local: the others go on.
                Err(e @ StorageError::CorruptedLog(_)) => {
                    tracing::error!(dir = %self.dir.display(), base, error = %e, "cold compaction: damaged segment skipped");
                }
                Err(e) => {
                    let _ = fs::remove_file(self.dir.join(seg_name(base, "log.compacting")));
                    let _ = fs::remove_file(self.dir.join(seg_name(base, "idx.compacting")));
                    self.compact_failed.lock().unwrap().insert(base);
                    return Err(e);
                }
            }
        }
        Ok(done)
    }

    fn compact_segment(&self, base: u64, policy: CompressionPolicy) -> Result<(), StorageError> {
        let log_path = self.dir.join(seg_name(base, "log"));
        let src = File::open(&log_path)?;
        let len = src.metadata()?.len();
        let tmp_path = self.dir.join(seg_name(base, "log.compacting"));
        let mut out = File::create(&tmp_path)?;
        let mut index = Vec::new();
        let mut pos = 0u64;
        let mut out_pos = 0u64;
        let (mut before, mut after) = (0u64, 0u64);
        loop {
            match master_log::read_raw_batch_at(&src, pos, len, self.cfg.max_batch_raw_bytes) {
                master_log::RawBatchRead::Ok(header, raw, next) => {
                    let raw_size = raw.len() as u32;
                    let (codec, stored) =
                        compression::encode_with(policy.cold, raw, policy.zstd_level.max(3));
                    let bytes =
                        master_log::frame_batch(header.base_offset, raw_size, codec, &stored);
                    out.write_all(&bytes)?;
                    index.push((header.base_offset, out_pos));
                    before += next - pos;
                    after += bytes.len() as u64;
                    out_pos += bytes.len() as u64;
                    pos = next;
                }
                master_log::RawBatchRead::Eof => break,
                master_log::RawBatchRead::Torn(m) => {
                    let _ = fs::remove_file(&tmp_path);
                    return Err(StorageError::CorruptedLog(format!(
                        "closed segment {}: {m}",
                        log_path.display()
                    )));
                }
            }
        }
        out.sync_all()?;
        drop(out);
        let idx_path = self.dir.join(seg_name(base, "idx"));
        match fs::remove_file(&idx_path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        sync_dir(&self.dir)?;
        fs::rename(&tmp_path, &log_path)?;
        sync_dir(&self.dir)?;
        let idx_tmp = self.dir.join(seg_name(base, "idx.compacting"));
        {
            let mut f = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(true)
                .open(&idx_tmp)?;
            offset_index::write_all(&mut f, base, &index)?;
        }
        fs::rename(&idx_tmp, &idx_path)?;
        File::create(self.dir.join(seg_name(base, "cold")))?.sync_all()?;
        sync_dir(&self.dir)?;
        // Readers holding the old handle keep a consistent (old inode) view;
        // new readers reopen the compacted file.
        self.pool.lock().unwrap().pop(&base);
        tracing::info!(
            dir = %self.dir.display(),
            base,
            codec = policy.cold.as_str(),
            before_bytes = before,
            after_bytes = after,
            "cold segment compacted"
        );
        Ok(())
    }

    /// Uploads old closed segments to S3. Safety protocol: the local copy is
    /// only removed after the remote object is verified (size + CRC32 in
    /// `x-amz-meta-crc32`) and a durable `{base}.s3` marker is written.
    /// Segments that must be cold-compacted first are skipped until they
    /// are, unless that failed for lack of space: then they go as they are,
    /// because uploading them is what frees the disk.
    pub fn tier_segments(&self, max_segments: usize) -> Result<usize, StorageError> {
        let Some(t) = self.cfg.tiering.clone() else {
            return Ok(0);
        };
        let wants_cold = self.policy().cold != Codec::None;
        let closed: Vec<u64> = self.state.read().unwrap().closed.keys().copied().collect();
        let eligible = closed.len().saturating_sub(t.keep_local);
        let mut done = 0;
        for &base in &closed[..eligible] {
            if done >= max_segments || self.dropped.load(Ordering::SeqCst) {
                break;
            }
            let log_path = self.dir.join(seg_name(base, "log"));
            if tier_objects::read_marker(&self.dir, base).is_some() {
                // Already tiered: evict a hydrated copy that is no longer in use.
                if log_path.exists() && !self.pool.lock().unwrap().contains(&base) {
                    let _ = fs::remove_file(&log_path);
                    let _ = fs::remove_file(self.dir.join(seg_name(base, "idx")));
                }
                continue;
            }
            if !log_path.exists() {
                continue; // unreadable marker: rebuilt when the segment is read
            }
            if wants_cold
                && !self.dir.join(seg_name(base, "cold")).exists()
                && !self.compact_failed.lock().unwrap().contains(&base)
            {
                continue;
            }
            match self.tier_segment(&t, base, &log_path) {
                Ok(()) => done += 1,
                Err(e @ StorageError::CorruptedLog(_)) => {
                    tracing::error!(dir = %self.dir.display(), base, error = %e, "S3 tiering: damaged segment skipped");
                }
                // Retention or a delete took the segment meanwhile.
                Err(_) if !log_path.exists() => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(done)
    }

    fn tier_segment(&self, t: &Tiering, base: u64, log_path: &Path) -> Result<(), StorageError> {
        let log = fs::read(log_path)?;
        let idx = fs::read(self.dir.join(seg_name(base, "idx"))).unwrap_or_default();
        let crc = crc32fast::hash(&log);
        // The summary stays local (and goes to S3 too): it is what lets
        // the broker boot without ever downloading this segment.
        let end = self.state.read().unwrap().segment_end(base);
        let seg_summary = ensure_summary(&self.dir, base, end, None, self.cfg.max_batch_raw_bytes)?
            .ok_or_else(|| StorageError::CorruptedLog(format!("segment {base} is empty")))?;
        let sum_bytes = summary::encode(&seg_summary)?;
        let prefix = self.object_prefix(t, base)?;
        let files = [
            ("log", &log, crc),
            ("idx", &idx, crc32fast::hash(&idx)),
            ("sum", &sum_bytes, crc32fast::hash(&sum_bytes)),
        ];
        let uploaded = upload(t, &prefix, base, &files);
        let _marking = self.marking.lock().unwrap();
        // Deleted during the upload, by retention, a reset (which renews the
        // prefix) or the end of the exchange: the objects have no owner.
        let gone = self.dropped.load(Ordering::SeqCst)
            || !log_path.exists()
            || !self.state.read().unwrap().closed.contains_key(&base)
            || !tier_objects::is_own_prefix(&self.root, &prefix);
        if gone {
            // Also after a failure: some of them may have arrived.
            schedule_deletes(&self.root, &[Doomed { prefix, base, only_if: None }]);
            return Ok(());
        }
        uploaded?;
        let marker = Marker { crc, len: Some(log.len() as u64), prefix: Some(prefix) };
        self.with_space(base, || tier_objects::write_marker(&self.dir, base, &marker))?;
        self.pool.lock().unwrap().pop(&base);
        fs::remove_file(log_path)?;
        let _ = fs::remove_file(self.dir.join(seg_name(base, "idx")));
        sync_dir(&self.dir)?;
        tracing::info!(dir = %self.dir.display(), base, bytes = log.len(), "segment tiered to S3");
        Ok(())
    }

    fn object_prefix(&self, t: &Tiering, base: u64) -> Result<String, StorageError> {
        Ok(self.with_space(base, || tier_objects::own_prefix(&self.root, t))?)
    }

    /// Runs a small write needed to tier `base`. On a full disk it makes room
    /// with the segment's `.idx`, which is rebuilt from the log when missing:
    /// otherwise the upload that frees the disk could never finish.
    fn with_space<T>(&self, base: u64, f: impl Fn() -> std::io::Result<T>) -> std::io::Result<T> {
        f().or_else(|e| {
            if e.kind() != std::io::ErrorKind::StorageFull {
                return Err(e);
            }
            fs::remove_file(self.dir.join(seg_name(base, "idx")))?;
            f()
        })
    }

    pub fn segment_count(&self) -> usize {
        self.state.read().unwrap().closed.len() + 1
    }

    pub fn open_segment_handles(&self) -> usize {
        self.pool.lock().unwrap().len()
    }

    /// Makes every batch appended so far durable, then the aggregate index
    /// (lazy appends; a no-op cost otherwise). Holds the writer so no batch
    /// can be indexed durably without its bytes being synced.
    pub fn sync(&self) -> Result<(), StorageError> {
        let w = self.writer.lock().unwrap();
        w.log.sync_data()?;
        self.agg_index.flush()
    }

    /// Appends a batch, with `fsync` unless the log was opened with lazy
    /// appends (then [`Self::sync`] makes it durable). Validates version
    /// continuity.
    pub fn append(&self, events: Vec<NewEvent>) -> Result<Vec<AppendReceipt>, StorageError> {
        if events.is_empty() {
            return Ok(vec![]);
        }
        let mut w = self.writer.lock().unwrap();
        let base = {
            let st = self.state.read().unwrap();
            if let Some(h) = st.lost.iter().find(|h| h.blocks_writes) {
                return Err(StorageError::WritesBlocked(format!(
                    "offsets {}..={} foram perdidos sem resumo e as versões dos agregados não podem ser verificadas; \
                     restaure o segmento ou confirme a perda (POST /admin/exchanges/<x>/storage/accept-loss)",
                    h.from, h.to
                )));
            }
            let mut overlay: HashMap<&str, u64> = HashMap::new();
            for e in &events {
                if e.dead_letter_copy {
                    continue;
                }
                if let (Some(a), Some(v)) = (&e.aggregate_id, e.version) {
                    let cur = match overlay.get(a.as_str()) {
                        Some(c) => *c,
                        None => self.agg_index.latest_version(a)?.unwrap_or(0),
                    };
                    if v != cur + 1 {
                        return Err(StorageError::VersionConflict {
                            aggregate_id: a.clone(),
                            expected: v.saturating_sub(1),
                            current: cur,
                        });
                    }
                    overlay.insert(a.as_str(), v);
                }
            }
            st.next_offset
        };
        let (segment_max, policy) = *self.tunables.read().unwrap();
        let (bytes, raw) = master_log::encode_batch_shared(base, &events, self.cfg.max_batch_raw_bytes, &policy)?;
        if w.len > 0 && (w.closing || w.len + bytes.len() as u64 > segment_max) {
            self.rotate(&mut w, base)?;
        }
        let pos = w.len;
        if pos + bytes.len() as u64 > MAX_SEGMENT_BYTES {
            return Err(StorageError::BatchTooLarge(bytes.len() as u64));
        }
        let sync = self.cfg.sync_appends;
        if let Err(e) = w.log.write_all(&bytes).and_then(|_| if sync { w.log.sync_data() } else { Ok(()) }) {
            // Undo partial bytes to keep the segment consistent.
            let _ = w.log.set_len(pos);
            return Err(e.into());
        }
        // The active segment's .idx is rebuilt on recovery: no fsync here.
        let entry = offset_index::encode_entry((base - w.base) as u32, pos as u32);
        w.idx.write_all(&entry)?;
        w.len += bytes.len() as u64;

        for (i, e) in events.iter().enumerate() {
            w.summary.add_new(base + i as u64, e);
        }
        let mut st = self.state.write().unwrap();
        // Live consumers read this batch next: serve them from memory.
        super::batch_cache::put(self.id, st.generation, base, raw);
        st.active_index.push((base, pos));
        st.active_len = w.len;
        st.next_offset = base + events.len() as u64;
        drop(st);
        let entries: Vec<IndexEntry> = events
            .iter()
            .enumerate()
            .filter_map(|(i, e)| {
                IndexEntry::of(
                    e.aggregate_id.as_ref(),
                    e.version,
                    e.message_id.as_ref(),
                    base + i as u64,
                    e.timestamp_ms,
                    e.dead_letter_copy,
                )
            })
            .collect();
        // The index never gets ahead of the durable log: with lazy appends
        // it only becomes durable in `sync`, after the log. A lagging index
        // is replayed on recovery.
        self.agg_index.record(
            &entries,
            base + events.len() as u64 - 1,
            false,
            self.idempotency_window_ms.load(Ordering::Relaxed),
            now_ms(),
        )?;
        Ok((0..events.len() as u64)
            .map(|i| AppendReceipt {
                global_offset: base + i,
            })
            .collect())
    }

    /// Closes the active segment (fsync of `.log` and `.idx`), writes its
    /// summary and only then opens a new one named after the next offset.
    /// A crash after the summary but before the new segment is recovered by
    /// `open` (the newest segment has a summary: a new one follows it).
    fn rotate(&self, w: &mut ActiveWriter, new_base: u64) -> Result<(), StorageError> {
        w.closing = true;
        // Log before index: the index must never be durable ahead of the log.
        w.idx.sync_all()?;
        w.log.sync_all()?;
        self.agg_index.flush()?;
        let closed_summary = w.summary.finish();
        summary::write(&self.dir, &closed_summary)?;
        self.agg_index
            .apply_summaries(&[&closed_summary], None, None)?;
        let log_path = self.dir.join(seg_name(new_base, "log"));
        let idx_path = self.dir.join(seg_name(new_base, "idx"));
        let log = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&log_path)?;
        let idx = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&idx_path)?;
        let reader = Arc::new(File::open(&log_path)?);
        sync_dir(&self.dir)?;
        let old_base = w.base;
        *w = ActiveWriter {
            base: new_base,
            log,
            idx,
            len: 0,
            summary: SummaryBuilder::new(new_base),
            closing: false,
        };
        let mut st = self.state.write().unwrap();
        st.closed
            .insert(old_base, self.dir.join(seg_name(old_base, "log")));
        st.active_base = new_base;
        st.active_reader = reader;
        st.active_index.clear();
        st.active_len = 0;
        tracing::debug!(dir = %self.dir.display(), old_base, new_base, "segmento rotacionado");
        Ok(())
    }

    /// A closed segment: its local file (kept in the pool) or, once tiered,
    /// a download held by the cold cache. A tiered segment is never written
    /// back as a regular local file (#49).
    fn open_closed_segment(&self, base: u64) -> Result<Arc<SegmentReader>, StorageError> {
        if let Some(r) = self.pool.lock().unwrap().get(&base) {
            return Ok(r.clone());
        }
        let log_path = self.dir.join(seg_name(base, "log"));
        if !log_path.exists()
            && let Some(r) = self.open_tiered(base)?
        {
            return Ok(r);
        }
        let file = match File::open(&log_path) {
            Ok(f) => f,
            // Tiered (and deleted locally) between the check and the open.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return self.open_tiered(base)?.ok_or(e.into());
            }
            Err(e) => return Err(e.into()),
        };
        let len = file.metadata()?.len();
        let index = match File::open(self.dir.join(seg_name(base, "idx"))) {
            Ok(mut f) => offset_index::read_all(&mut f, base)?,
            Err(_) => Vec::new(),
        };
        let index = index_or_scan(&file, len, index, self.cfg.max_batch_raw_bytes)?;
        let reader = Arc::new(SegmentReader { file, len, index });
        // When the ceiling is reached, the LRU closes the least used handle (File drop).
        self.pool.lock().unwrap().put(base, reader.clone());
        Ok(reader)
    }

    /// A tiered segment from the cold cache, downloading it if needed.
    /// `None` if the segment is not tiered.
    fn open_tiered(&self, base: u64) -> Result<Option<Arc<SegmentReader>>, StorageError> {
        let key = (self.id, base);
        if let Some(r) = super::cold_cache::get(&key) {
            return Ok(Some(r));
        }
        let tiering = self.cfg.tiering.as_deref();
        // One download per segment: readers waiting for the same one share it.
        let _one = self.downloads[base as usize % self.downloads.len()].lock().unwrap();
        if let Some(r) = super::cold_cache::get(&key) {
            return Ok(Some(r));
        }
        let (file, len) = match download_segment(&self.dir, base, tiering) {
            Ok(Some(f)) => f,
            Ok(None) => return Ok(None),
            Err(StorageError::DataLoss { .. }) => return Err(self.object_lost(base)),
            Err(e) => return Err(e),
        };
        let t = tiering_of(base, tiering)?;
        let index = match super::cold_cache::index(&key) {
            Some(i) => i.as_ref().clone(),
            None => match tier_objects::read_marker(&self.dir, base) {
                Some(m) => fetch_tiered_index(t, base, &m)?,
                None => Vec::new(),
            },
        };
        let index = index_or_scan(&file, len, index, self.cfg.max_batch_raw_bytes)?;
        let reader = Arc::new(SegmentReader { file, len, index });
        super::cold_cache::insert(key, reader.clone());
        Ok(Some(reader))
    }

    /// Whether a read of `want` events from segment `base` should use S3
    /// range requests: the segment is tiered, not available locally or in
    /// the cold cache, the read is small, and the segment has not had many
    /// point reads yet (past that, downloading it once is cheaper).
    fn wants_range_read(&self, base: u64, want: usize) -> bool {
        if want > super::cold_cache::POINT_READ_MAX || self.cfg.tiering.is_none() {
            return false;
        }
        if !self.only_in_s3(base) {
            return false;
        }
        super::cold_cache::note_point_read((self.id, base)) <= super::cold_cache::RANGE_READS_BEFORE_DOWNLOAD
    }

    fn only_in_s3(&self, base: u64) -> bool {
        self.cfg.tiering.is_some()
            && !self.pool.lock().unwrap().contains(&base)
            && !super::cold_cache::contains(&(self.id, base))
            && !self.dir.join(seg_name(base, "log")).exists()
            && self.dir.join(seg_name(base, "s3")).exists()
    }

    /// Reads up to `limit` events from `cursor` in tiered segment `base`
    /// (which ends before `next_base`) with one S3 range request covering at
    /// most `limit` batches (each batch holds at least one event). Every
    /// batch keeps its own CRC32 check. Returns `false` when the segment has
    /// no `.idx` in S3.
    fn range_read(
        &self,
        base: u64,
        next_base: u64,
        generation: u64,
        cursor: &mut u64,
        limit: usize,
        out: &mut Vec<StoredEvent>,
    ) -> Result<bool, StorageError> {
        let cache_key = (self.id, base);
        let tiering = self.cfg.tiering.as_deref();
        let t = tiering_of(base, tiering)?;
        let marker = match tiered_marker(&self.dir, base, tiering) {
            Ok(Some(m)) => m,
            Ok(None) => return Ok(false),
            Err(StorageError::DataLoss { .. }) => return Err(self.object_lost(base)),
            Err(e) => return Err(e),
        };
        let index = match super::cold_cache::index(&cache_key) {
            Some(i) => i,
            None => {
                let i = fetch_tiered_index(t, base, &marker)?;
                if i.is_empty() {
                    return Ok(false);
                }
                let i = Arc::new(i);
                super::cold_cache::insert_index(cache_key, i.clone());
                i
            }
        };
        let seg_len = tiered_len(t, base, &marker)?;
        let first = offset_index::locate(&index, *cursor);
        let last = (first + (limit - out.len())).min(index.len());
        let start = index[first].1;
        let end = index.get(last).map(|e| e.1).unwrap_or(seg_len);
        super::cold_cache::throttle().consume_blocking(end - start);
        let bytes = t
            .client
            .get_range(&key(marker.prefix(t), base, "log"), start, end)
            .map_err(unavailable)?
            .ok_or_else(|| self.object_lost(base))?;
        super::cold_cache::record_range_read(bytes.len() as u64);
        let buf = master_log::RangeBuf { start, bytes };
        read_entries((self.id, generation), &buf, end, &index[first..last], cursor, limit, out, self.cfg.max_batch_raw_bytes)?;
        if out.len() < limit {
            // Everything before the first batch not fetched has been read.
            *cursor = (*cursor).max(index.get(last).map(|e| e.0).unwrap_or(next_base));
        }
        Ok(true)
    }

    /// Point reads for deliveries (see `EventLogStore::read_many`). Each log
    /// batch is fetched once for all the consecutive `offsets` it holds, and
    /// only those are decoded: the queues bound to one exchange each read a
    /// sparse subset of its log.
    pub fn read_many(&self, offsets: &[u64]) -> Vec<Result<Option<StoredEvent>, StorageError>> {
        let mut out = Vec::with_capacity(offsets.len());
        let mut events = Vec::new();
        let mut held = 0;
        while out.len() < offsets.len() && held < READ_MANY_BYTES {
            let rest = &offsets[out.len()..];
            let read = match self.local_batch(rest[0]) {
                Ok(Some((base, raw))) => {
                    held += raw.len();
                    master_log::decode_picks(&raw, base, rest, &mut events)
                }
                Ok(None) => Ok(()),
                Err(e) => Err(e),
            };
            if !events.is_empty() {
                // An error after these events is found again by the next turn.
                out.extend(events.drain(..).map(|e| Ok(Some(e))));
                continue;
            }
            out.push(match read {
                // Lost, truncated, not written yet or only in S3.
                Ok(()) => self.read_from(rest[0], 1).map(|v| {
                    let e = v.into_iter().find(|e| e.global_offset == rest[0]);
                    held += e.as_ref().map_or(0, |e| e.payload.len());
                    e
                }),
                Err(e) => Err(e),
            });
            if matches!(out.last(), Some(Err(StorageError::Unavailable(_)))) {
                break; // the rest would wait for S3 one by one
            }
        }
        out
    }

    /// The batch holding `offset`, `(base offset, decompressed records)`, if
    /// it is on this node; `None` leaves the offset to [`Self::read_from`].
    fn local_batch(&self, offset: u64) -> Result<Option<(u64, Bytes)>, StorageError> {
        let st = self.state.read().unwrap();
        if offset >= st.next_offset || st.lost_at(offset).is_some() {
            return Ok(None);
        }
        let generation = st.generation;
        if offset >= st.active_base {
            let Some(&(base, pos)) = st.active_index.get(offset_index::locate(&st.active_index, offset)) else {
                return Ok(None);
            };
            let (file, len) = (st.active_reader.clone(), st.active_len);
            drop(st);
            return self.raw_batch(generation, file.as_ref(), len, base, pos);
        }
        let Some((&segment, _)) = st.closed.range(..=offset).next_back() else {
            return Ok(None);
        };
        let end = st.segment_end(segment);
        drop(st);
        if offset >= end || self.only_in_s3(segment) {
            return Ok(None);
        }
        let seg = self.open_closed_segment(segment)?;
        let Some(&(base, pos)) = seg.index.get(offset_index::locate(&seg.index, offset)) else {
            return Ok(None);
        };
        self.raw_batch(generation, &seg.file, seg.len, base, pos)
    }

    /// One batch, from the batch cache or the file (then cached).
    fn raw_batch<R: master_log::ReadAt + ?Sized>(
        &self,
        generation: u64,
        file: &R,
        len: u64,
        base: u64,
        pos: u64,
    ) -> Result<Option<(u64, Bytes)>, StorageError> {
        if let Some(raw) = super::batch_cache::get(self.id, generation, base) {
            return Ok(Some((base, raw)));
        }
        let read = master_log::read_raw_range(file, pos, len, self.cfg.max_batch_raw_bytes)?;
        Ok(read.map(|(header, raw)| {
            super::batch_cache::put(self.id, generation, header.base_offset, raw.clone());
            (header.base_offset, raw)
        }))
    }

    /// Reads up to `limit` events with offset `>= from`.
    pub fn read_from(&self, from: u64, limit: usize) -> Result<Vec<StoredEvent>, StorageError> {
        let mut out = Vec::new();
        match self.read_into(from, limit, &mut out) {
            // What was read before the error is good: hand it back. The next
            // read starts at the problem and reports it.
            Err(e) if out.is_empty() => Err(e),
            _ => Ok(out),
        }
    }

    fn read_into(&self, from: u64, limit: usize, out: &mut Vec<StoredEvent>) -> Result<(), StorageError> {
        let mut cursor = from.max(1);
        let max_raw = self.cfg.max_batch_raw_bytes;
        while out.len() < limit {
            let st = self.state.read().unwrap();
            if cursor >= st.next_offset {
                break;
            }
            if let Some(h) = st.lost_at(cursor) {
                if h.accepted {
                    cursor = h.to + 1;
                    continue;
                }
                return Err(StorageError::DataLoss {
                    from: h.from,
                    to: h.to,
                });
            }
            if cursor >= st.active_base {
                let i = offset_index::locate(&st.active_index, cursor);
                let entries: Vec<(u64, u64)> = st
                    .active_index
                    .iter()
                    .skip(i)
                    .take(limit - out.len() + 1)
                    .copied()
                    .collect();
                let file = st.active_reader.clone();
                let len = st.active_len;
                let generation = st.generation;
                drop(st);
                if entries.is_empty() {
                    break;
                }
                let before = out.len();
                read_entries((self.id, generation), file.as_ref(), len, &entries, &mut cursor, limit, out, max_raw)?;
                if out.len() == before {
                    break;
                }
            } else {
                let base = match st.closed.range(..=cursor).next_back() {
                    Some((&b, _)) => b,
                    None => match st.closed.keys().next() {
                        Some(&b) => {
                            cursor = b;
                            b
                        }
                        None => st.active_base,
                    },
                };
                let next_base = st.segment_end(base);
                let generation = st.generation;
                drop(st);
                if base >= next_base {
                    cursor = next_base;
                    continue;
                }
                if self.wants_range_read(base, limit - out.len())
                    && self.range_read(base, next_base, generation, &mut cursor, limit, out)?
                {
                    continue;
                }
                let seg = self.open_closed_segment(base)?;
                let i = offset_index::locate(&seg.index, cursor);
                // Every batch holds an event: no more than `limit` are needed.
                let entries: Vec<(u64, u64)> =
                    seg.index.iter().skip(i).take((limit - out.len()).saturating_add(1)).copied().collect();
                read_entries(
                    (self.id, generation),
                    &seg.file,
                    seg.len,
                    &entries,
                    &mut cursor,
                    limit,
                    out,
                    max_raw,
                )?;
                if out.len() < limit {
                    cursor = cursor.max(next_base);
                }
            }
        }
        Ok(())
    }
}

/// Reads the events of the batches at `entries` (`(base offset, position)`),
/// from `cursor` on, up to `limit`. Batches come from the batch cache when
/// they are there, and go into it when they are read.
#[allow(clippy::too_many_arguments)]
fn read_entries<R: master_log::ReadAt + ?Sized>(
    cache: (u64, u64),
    file: &R,
    len: u64,
    entries: &[(u64, u64)],
    cursor: &mut u64,
    limit: usize,
    out: &mut Vec<StoredEvent>,
    max_raw: u32,
) -> Result<(), StorageError> {
    for &(base, pos) in entries {
        if out.len() >= limit {
            break;
        }
        let want = limit - out.len();
        let records = match super::batch_cache::get(cache.0, cache.1, base) {
            Some(raw) => Some(master_log::decode_range(raw, base, *cursor, want)?),
            None => match master_log::read_raw_range(file, pos, len, max_raw)? {
                Some((header, raw)) => {
                    super::batch_cache::put(cache.0, cache.1, header.base_offset, raw.clone());
                    Some(master_log::decode_range(raw, header.base_offset, *cursor, want)?)
                }
                None => None,
            },
        };
        match records {
            Some(records) => {
                for r in records {
                    if r.global_offset >= *cursor && out.len() < limit {
                        *cursor = r.global_offset + 1;
                        out.push(r);
                    }
                }
            }
            None => break,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::message::MessageProperties;

    fn cfg(seg: u64, pool: usize) -> SegmentConfig {
        SegmentConfig {
            segment_max_bytes: seg,
            max_open_segments: pool,
            max_batch_raw_bytes: 16 * 1024 * 1024,
            sync_appends: true,
            compression: CompressionPolicy::default(),
            tiering: None,
            idempotency_window_ms: 3_600_000,
        }
    }

    fn ev(agg: &str, v: u64) -> NewEvent {
        NewEvent {
            timestamp_ms: 1,
            aggregate_id: Some(agg.into()),
            version: Some(v),
            message_id: None,
            routing_key: "k".into(),
            properties: MessageProperties::default(),
            payload: vec![b'x'; 200].into(),
            dead_letter_copy: false,
        }
    }

    fn mkey(a: Option<&str>, m: &str) -> MessageKey {
        MessageKey {
            aggregate_id: a.map(str::to_string),
            message_id: m.to_string(),
        }
    }

    fn with_id(agg: Option<&str>, v: Option<u64>, m: &str, ts: u64) -> NewEvent {
        NewEvent {
            timestamp_ms: ts,
            aggregate_id: agg.map(str::to_string),
            version: v,
            message_id: Some(m.into()),
            ..ev("x", 1)
        }
    }

    fn hits(log: &ExchangeLog, keys: &[MessageKey]) -> Vec<Option<u64>> {
        log.find_message_ids(keys, 3_600_000)
            .unwrap()
            .iter()
            .map(|h| h.map(|h| h.global_offset))
            .collect()
    }

    /// Rewinds an index to layout 1 (before any idempotency table).
    fn downgrade_to_layout_1(root: &Path) {
        let db = redb::Database::open(root.join("aggregate_idx").join("index.redb")).unwrap();
        let tx = db.begin_write().unwrap();
        for t in ["message_ids_v3", "message_ids_by_time_v3"] {
            tx.delete_table(redb::TableDefinition::<&str, u64>::new(t)).unwrap();
        }
        // Leftover of the short-lived layout 2: must be dropped.
        tx.open_table(redb::TableDefinition::<&str, u64>::new("lane_message_ids"))
            .unwrap()
            .insert("stale", 1)
            .unwrap();
        tx.open_table(redb::TableDefinition::<&str, u64>::new("meta"))
            .unwrap()
            .remove("schema")
            .unwrap();
        tx.commit().unwrap();
    }

    #[test]
    fn message_ids_survive_reopen_and_are_pruned_by_window() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let now = now_ms();
        let keys = [mkey(Some("a"), "m1"), mkey(None, "l1")];
        {
            let (log, _) = ExchangeLog::open(&dir, cfg(1 << 20, 4)).unwrap();
            log.append(vec![
                with_id(Some("a"), Some(1), "m1", now),
                with_id(None, None, "l1", now),
                // Outside the window when written: never indexed.
                with_id(None, None, "ancient", now - 7_200_000),
            ])
            .unwrap();
        }
        let (log, _) = ExchangeLog::open(&dir, cfg(1 << 20, 4)).unwrap();
        assert_eq!(hits(&log, &keys), vec![Some(1), Some(2)]);
        assert_eq!(hits(&log, &[mkey(None, "ancient")]), vec![None]);
        // Both scopes expire with the window.
        log.set_idempotency_window(1);
        std::thread::sleep(std::time::Duration::from_millis(5));
        for i in 0..super::super::aggregate_idx::PRUNE_EVERY {
            log.append(vec![with_id(None, None, &format!("n{i}"), now_ms())])
                .unwrap();
        }
        assert_eq!(
            log.find_message_ids(&keys, u64::MAX).unwrap(),
            vec![None, None],
            "pruned from the index"
        );
        // Versions are untouched by pruning.
        assert_eq!(log.latest_version("a").unwrap(), Some(1));
    }

    #[test]
    fn cached_batches_read_like_the_disk_and_never_outlive_a_reset() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let ev_with = |agg: &str, v: u64, body: &str| NewEvent { payload: body.as_bytes().to_vec().into(), ..ev(agg, v) };
        let expected: Vec<Vec<u8>>;
        {
            let (log, _) = ExchangeLog::open(&dir, cfg(MIN_SEGMENT_BYTES, 4)).unwrap();
            for b in 0..20u64 {
                let batch: Vec<NewEvent> =
                    (0..5).map(|i| ev_with(&format!("a{b}-{i}"), 1, &format!("p{b}-{i}:{}", "x".repeat(300)))).collect();
                log.append(batch).unwrap();
            }
            assert!(log.segment_count() > 2);
            // Served from the batch cache (appends fill it), one event at a time.
            let one_by_one: Vec<StoredEvent> = (1..=100).map(|o| log.read_from(o, 1).unwrap().remove(0)).collect();
            expected = one_by_one.iter().map(|e| e.payload.to_vec()).collect();
            assert!(expected[7].starts_with(b"p1-2:"));
            assert_eq!(log.read_from(1, 100).unwrap().iter().map(|e| e.payload.to_vec()).collect::<Vec<_>>(), expected);
            // Two events of one batch share its buffer.
            let pair = log.read_from(11, 2).unwrap();
            let gap = pair[1].payload.as_ptr() as usize - pair[0].payload.as_ptr() as usize;
            assert!(gap < 4096, "same batch buffer");
        }
        // Reopened: a new log id, so every read goes to disk.
        let (log, _) = ExchangeLog::open(&dir, cfg(MIN_SEGMENT_BYTES, 4)).unwrap();
        let from_disk: Vec<Vec<u8>> = (1..=100).map(|o| log.read_from(o, 1).unwrap().remove(0).payload.to_vec()).collect();
        assert_eq!(from_disk, expected);
        // A reset reuses offsets: new events must never be answered with old batches.
        log.reset(1).unwrap();
        log.append((0..5).map(|i| ev_with(&format!("new{i}"), 1, &format!("new-{i}"))).collect()).unwrap();
        let after: Vec<Vec<u8>> = log.read_from(1, 10).unwrap().iter().map(|e| e.payload.to_vec()).collect();
        assert_eq!(after, (0..5).map(|i| format!("new-{i}").into_bytes()).collect::<Vec<_>>());
    }

    #[test]
    fn read_many_answers_like_point_reads() {
        let d = tempfile::tempdir().unwrap();
        let (log, _) = ExchangeLog::open(&d.path().join("segments"), cfg(MIN_SEGMENT_BYTES, 4)).unwrap();
        let mut last = 0;
        while log.segment_count() < 4 {
            let batch = (1..=7).map(|i| ev("a", last + i)).collect();
            last = log.append(batch).unwrap().last().unwrap().global_offset;
        }
        let cases: Vec<Vec<u64>> = vec![
            (1..=last).collect(),
            (1..=last).step_by(3).collect(),
            (1..=last).step_by(20).collect(),
            (1..=last).rev().collect(),
            vec![5, 5, 6, 2, 3, last, 1, last + 1, 4, 0, last + 100, last],
            vec![],
        ];
        for offsets in cases {
            let want: Vec<_> = offsets
                .iter()
                .map(|&o| log.read_from(o, 1).map(|v| v.into_iter().find(|e| e.global_offset == o)))
                .collect();
            assert_eq!(log.read_many(&offsets), want);
            // From the files as well as from the cache.
            super::super::batch_cache::forget_log(log.id);
            assert_eq!(log.read_many(&offsets), want);
        }
    }

    #[test]
    fn read_many_stops_at_its_memory_bound() {
        let d = tempfile::tempdir().unwrap();
        let (log, _) = ExchangeLog::open(&d.path().join("segments"), cfg(64 << 20, 4)).unwrap();
        for v in 1..=5 {
            log.append(vec![NewEvent { payload: vec![b'x'; 3 << 20].into(), ..ev("a", v) }]).unwrap();
        }
        let got = log.read_many(&[1, 2, 3, 4, 5]);
        assert_eq!(got.len(), 3, "three 3 MiB batches pass the 8 MiB bound");
        assert_eq!(log.read_many(&[4, 5]).len(), 2);
    }

    #[test]
    fn reads_tail_covers_the_active_and_newest_closed_segment() {
        let d = tempfile::tempdir().unwrap();
        let (log, _) = ExchangeLog::open(&d.path().join("segments"), cfg(MIN_SEGMENT_BYTES, 4)).unwrap();
        assert!(log.reads_tail(1), "a single segment is all tail");
        let mut last = 0;
        while log.segment_count() < 4 {
            last = log.append(vec![ev("a", last + 1)]).unwrap()[0].global_offset;
        }
        let bases: Vec<u64> = log.state.read().unwrap().closed.keys().copied().collect();
        let newest_closed = *bases.last().unwrap();
        assert!(log.reads_tail(last), "active segment");
        assert!(log.reads_tail(newest_closed), "newest closed segment");
        assert!(!log.reads_tail(newest_closed - 1), "older segments are history");
        assert!(!log.reads_tail(1));
    }

    #[test]
    fn upgrade_backfills_only_the_window_and_never_reads_tiered_segments() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let now = now_ms();
        let old_ts = now - 7_200_000;
        let dup_latest;
        {
            let (log, _) = ExchangeLog::open(&dir, cfg(MIN_SEGMENT_BYTES, 4)).unwrap();
            for i in 0..60u64 {
                log.append(vec![with_id(Some("old"), Some(i + 1), &format!("old-{i}"), old_ts)])
                    .unwrap();
            }
            for i in 0..10u64 {
                log.append(vec![
                    with_id(Some(&format!("n{i}")), Some(1), &format!("new-{i}"), now),
                    with_id(None, None, &format!("lane-{i}"), now),
                ])
                .unwrap();
            }
            assert!(log.segment_count() > 3);
            log.append(vec![with_id(None, None, "dup", now)]).unwrap();
            dup_latest = log.append(vec![with_id(None, None, "dup", now)]).unwrap()[0].global_offset;
        }
        downgrade_to_layout_1(d.path());
        // Fake-tier the oldest segment with tiering disabled: reading it
        // would fail the open ("tiered to S3 but tiering is not configured").
        let first = seg_name(1, "log");
        fs::rename(dir.join(&first), d.path().join("moved.log")).unwrap();
        let _ = fs::remove_file(dir.join(seg_name(1, "idx")));
        fs::write(dir.join(seg_name(1, "s3")), "0").unwrap();

        let (log, _) = ExchangeLog::open(&dir, cfg(MIN_SEGMENT_BYTES, 4)).unwrap();
        let keys: Vec<MessageKey> = (0..10)
            .flat_map(|i| {
                [
                    mkey(Some(&format!("n{i}")), &format!("new-{i}")),
                    mkey(None, &format!("lane-{i}")),
                ]
            })
            .collect();
        assert!(hits(&log, &keys).iter().all(|h| h.is_some()), "window backfilled");
        assert_eq!(hits(&log, &[mkey(None, "dup")]), vec![Some(dup_latest)], "latest write wins");
        assert_eq!(hits(&log, &[mkey(Some("old"), "old-59")]), vec![None]);
        assert_eq!(log.latest_version("old").unwrap(), Some(60), "aggregate index kept");
        assert!(!dir.join(&first).exists(), "tiered segment not hydrated");
        drop(log);
        let db = redb::Database::open(d.path().join("aggregate_idx").join("index.redb")).unwrap();
        use redb::{ReadableDatabase, ReadableTable};
        let tx = db.begin_read().unwrap();
        assert!(tx
            .open_table(redb::TableDefinition::<&str, u64>::new("lane_message_ids"))
            .is_err(), "layout 2 table dropped");
        let meta = tx.open_table(redb::TableDefinition::<&str, u64>::new("meta")).unwrap();
        assert_eq!(
            meta.get("schema").unwrap().map(|v| v.value()),
            Some(super::super::aggregate_idx::SCHEMA_VERSION)
        );
    }

    #[test]
    fn full_rebuild_streams_tiered_segments_without_keeping_them() {
        let Ok(ep) = std::env::var("GUARAMQ_TEST_S3") else {
            return;
        };
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let tiered_cfg = || {
            let mut c = cfg(MIN_SEGMENT_BYTES, 4);
            c.tiering = Some(Arc::new(Tiering {
                client: crate::storage::s3::S3Client::new(
                    crate::storage::s3::S3Config::new(
                        &ep,
                        "guaramq-unit",
                        "us-east-1",
                        "guaramq",
                        "guaramq123",
                    )
                    .unwrap(),
                ),
                prefix: format!("rebuild-{}", now_ms()),
                keep_local: 1,
            }));
            c
        };
        let c = tiered_cfg();
        c.tiering.as_ref().unwrap().client.ensure_bucket().unwrap();
        let tiered;
        {
            let (log, _) = ExchangeLog::open(&dir, c.clone()).unwrap();
            for i in 0..80u64 {
                log.append(vec![ev("a", i + 1)]).unwrap();
            }
            assert!(log.tier_segments(100).unwrap() > 0);
            tiered = fs::read_dir(&dir)
                .unwrap()
                .filter_map(|e| e.ok()?.file_name().into_string().ok())
                .filter(|n| n.ends_with(".s3"))
                .count();
            assert!(tiered > 0);
        }
        // Lost index: everything is re-indexed, tiered history included.
        fs::remove_dir_all(d.path().join("aggregate_idx")).unwrap();
        let (log, _) = ExchangeLog::open(&dir, c).unwrap();
        assert_eq!(log.latest_version("a").unwrap(), Some(80));
        let local: Vec<String> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok()?.file_name().into_string().ok())
            .collect();
        for n in local.iter().filter(|n| n.ends_with(".s3")) {
            let log_name = n.replace(".s3", ".log");
            assert!(!local.contains(&log_name), "{log_name} kept on disk after the scan");
        }
        assert!(!local.iter().any(|n| n.ends_with(".scan")), "temporary scan file left behind");
    }

    /// Log with several closed segments: aggregates `a0..a4`, 16 versions each.
    fn multi_segment_log(dir: &Path) -> Vec<u64> {
        let (log, _) = ExchangeLog::open(dir, cfg(MIN_SEGMENT_BYTES, 4)).unwrap();
        for v in 1..=16u64 {
            for a in 0..5 {
                log.append(vec![ev(&format!("a{a}"), v)]).unwrap();
            }
        }
        let bases: Vec<u64> = log.state.read().unwrap().closed.keys().copied().collect();
        assert!(bases.len() >= 4, "{bases:?}");
        bases
    }

    fn reopen(dir: &Path) -> ExchangeLog {
        ExchangeLog::open(dir, cfg(MIN_SEGMENT_BYTES, 4)).unwrap().0
    }

    /// Makes a closed segment unreadable without S3 (tiering disabled): any
    /// attempt to read it fails.
    fn fake_tier(dir: &Path, base: u64, stash: &Path) {
        fs::rename(dir.join(seg_name(base, "log")), stash.join(seg_name(base, "log"))).unwrap();
        let _ = fs::remove_file(dir.join(seg_name(base, "idx")));
        fs::write(dir.join(seg_name(base, "s3")), "0").unwrap();
    }

    fn lose(dir: &Path, base: u64, with_summary: bool) {
        fs::remove_file(dir.join(seg_name(base, "log"))).unwrap();
        let _ = fs::remove_file(dir.join(seg_name(base, "idx")));
        if with_summary {
            fs::remove_file(summary::path(dir, base)).unwrap();
        }
    }

    #[test]
    fn rotation_writes_a_summary_matching_the_segment() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let bases = multi_segment_log(&dir);
        let log = reopen(&dir);
        for (i, &b) in bases.iter().enumerate() {
            let s = summary::read(&dir, b).unwrap().expect("summary written on rotation");
            let next = bases.get(i + 1).copied().unwrap_or(log.state.read().unwrap().active_base);
            assert_eq!((s.base_offset, s.last_offset), (b, next - 1));
            assert_eq!(s.events, next - b);
            let mut seen = 0;
            let events = log.read_from(b, (next - b) as usize).unwrap();
            for r in &s.aggregates {
                let mine: Vec<u64> = events
                    .iter()
                    .filter(|e| e.aggregate_id.as_deref() == Some(&r.aggregate_id))
                    .filter_map(|e| e.version)
                    .collect();
                assert_eq!((r.first_version, r.last_version), (mine[0], *mine.last().unwrap()));
                seen += mine.len() as u64;
            }
            assert_eq!(seen, s.events);
        }
        assert_eq!(log.health().state, "healthy");
    }

    #[test]
    fn lost_index_is_rebuilt_from_summaries_without_reading_segments() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let stash = tempfile::tempdir().unwrap();
        let bases = multi_segment_log(&dir);
        for &b in &bases {
            fake_tier(&dir, b, stash.path());
        }
        fs::remove_dir_all(d.path().join("aggregate_idx")).unwrap();
        let log = reopen(&dir); // would fail if any closed segment were read
        for a in 0..5 {
            assert_eq!(log.latest_version(&format!("a{a}")).unwrap(), Some(16));
        }
        assert_eq!(log.health().state, "healthy");
        drop(log);
        // Bring one segment back: ReadAggregate finds its events through the
        // coarse (per-segment) index.
        let b = bases[1];
        fs::rename(stash.path().join(seg_name(b, "log")), dir.join(seg_name(b, "log"))).unwrap();
        fs::remove_file(dir.join(seg_name(b, "s3"))).unwrap();
        let log = reopen(&dir);
        let s = summary::read(&dir, b).unwrap().unwrap();
        let r = &s.aggregates[0];
        let got = log
            .read_aggregate(&r.aggregate_id, r.first_version, (r.last_version - r.first_version + 1) as usize)
            .unwrap();
        assert_eq!(
            got.iter().map(|e| e.version.unwrap()).collect::<Vec<_>>(),
            (r.first_version..=r.last_version).collect::<Vec<_>>()
        );
        // The version guard is intact: v17 is next, v16 conflicts.
        assert!(log.append(vec![ev("a0", 16)]).is_err());
        log.append(vec![ev("a0", 17)]).unwrap();
    }

    #[test]
    fn missing_or_corrupt_summaries_are_regenerated_in_background() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let bases = multi_segment_log(&dir);
        let original = summary::read(&dir, bases[1]).unwrap().unwrap();
        fs::remove_file(summary::path(&dir, bases[0])).unwrap();
        let mut bytes = fs::read(summary::path(&dir, bases[1])).unwrap();
        let n = bytes.len();
        bytes[n - 2] ^= 0x55;
        fs::write(summary::path(&dir, bases[1]), bytes).unwrap();
        let log = reopen(&dir);
        assert_eq!(log.health().summaries_pending, 2);
        assert_eq!(log.health().state, "healthy");
        assert_eq!(log.backfill_summaries().unwrap(), 2);
        assert_eq!(log.health().summaries_pending, 0);
        assert!(summary::read(&dir, bases[0]).unwrap().is_some());
        assert_eq!(summary::read(&dir, bases[1]).unwrap(), Some(original));
    }

    #[test]
    fn lost_segment_with_summary_degrades_but_keeps_versions_and_writes() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let bases = multi_segment_log(&dir);
        let gone = bases[1];
        let s = summary::read(&dir, gone).unwrap().unwrap();
        lose(&dir, gone, false);
        // Worst case: the aggregate index is lost too.
        fs::remove_dir_all(d.path().join("aggregate_idx")).unwrap();
        let log = reopen(&dir);
        let h = log.health();
        assert_eq!(h.state, "degraded");
        assert_eq!(h.lost.len(), 1);
        let r = &h.lost[0];
        assert_eq!((r.from, r.to, r.summary_known, r.blocks_writes), (gone, s.last_offset, true, false));
        assert_eq!(r.events, Some(s.events));
        for a in 0..5 {
            assert_eq!(log.latest_version(&format!("a{a}")).unwrap(), Some(16), "versions from summaries");
        }
        // Reads stop at the hole and then report it explicitly.
        let before = log.read_from(1, 10_000).unwrap();
        assert_eq!(before.last().unwrap().global_offset, gone - 1);
        assert!(matches!(
            log.read_from(gone, 10),
            Err(StorageError::DataLoss { from, to }) if from == gone && to == s.last_offset
        ));
        // Writes stay safe.
        log.append(vec![ev("a0", 17)]).unwrap();
        assert!(log.append(vec![ev("a1", 16)]).is_err());
        // Acknowledged: reads skip the hole, persisted across restarts.
        assert_eq!(log.accept_data_loss().unwrap().state, "loss_accepted");
        let all = log.read_from(1, 10_000).unwrap();
        assert!(all.iter().all(|e| e.global_offset < gone || e.global_offset > s.last_offset));
        assert_eq!(all.last().unwrap().aggregate_id.as_deref(), Some("a0"));
        drop(log);
        assert_eq!(reopen(&dir).health().state, "loss_accepted");
    }

    #[test]
    fn lost_segment_and_summary_blocks_writes_only_when_versions_are_unknown() {
        // Index intact: it still knows every version, writes stay safe.
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let bases = multi_segment_log(&dir);
        lose(&dir, bases[1], true);
        let log = reopen(&dir);
        let h = log.health();
        assert_eq!(h.state, "degraded");
        assert_eq!((h.lost[0].from, h.lost[0].to), (bases[1], bases[2] - 1));
        assert!(!h.lost[0].summary_known && !h.lost[0].blocks_writes);
        log.append(vec![ev("a0", 17)]).unwrap();
        drop(log);

        // Index lost as well: versions cannot be verified, writes blocked
        // until the operator decides — and the block survives restarts.
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let bases = multi_segment_log(&dir);
        lose(&dir, bases[1], true);
        fs::remove_dir_all(d.path().join("aggregate_idx")).unwrap();
        let log = reopen(&dir);
        assert_eq!(log.health().state, "writes_blocked");
        assert!(matches!(
            log.append(vec![ev("zz", 1)]),
            Err(StorageError::WritesBlocked(_))
        ));
        drop(log);
        let log = reopen(&dir);
        assert_eq!(log.health().state, "writes_blocked", "block persisted");
        log.accept_data_loss().unwrap();
        log.append(vec![ev("zz", 1)]).unwrap();
        drop(log);
        assert_eq!(reopen(&dir).health().state, "loss_accepted");
    }

    #[test]
    fn crash_after_summary_before_the_new_segment_is_recovered() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        multi_segment_log(&dir);
        let (active, next) = {
            let log = reopen(&dir);
            let st = log.state.read().unwrap();
            (st.active_base, st.next_offset)
        };
        // Rotation got as far as writing the summary of the active segment.
        ensure_summary(&dir, active, u64::MAX, None, 16 * 1024 * 1024).unwrap().unwrap();
        let log = reopen(&dir);
        assert_eq!(log.state.read().unwrap().active_base, next);
        assert_eq!(log.health().state, "healthy");
        let r = log.append(vec![ev("a0", 17)]).unwrap();
        assert_eq!(r[0].global_offset, next);
        let all = log.read_from(1, 10_000).unwrap();
        assert_eq!(all.len() as u64, next, "no gap, no duplicate");
    }

    #[test]
    fn local_loss_of_a_tiered_segment_is_recovered_from_s3() {
        let Ok(ep) = std::env::var("GUARAMQ_TEST_S3") else {
            return;
        };
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let mut c = cfg(MIN_SEGMENT_BYTES, 4);
        c.tiering = Some(Arc::new(Tiering {
            client: crate::storage::s3::S3Client::new(
                crate::storage::s3::S3Config::new(&ep, "guaramq-unit", "us-east-1", "guaramq", "guaramq123")
                    .unwrap(),
            ),
            prefix: format!("recover-{}", now_ms()),
            keep_local: 1,
        }));
        c.tiering.as_ref().unwrap().client.ensure_bucket().unwrap();
        let tiered: Vec<u64>;
        {
            let (log, _) = ExchangeLog::open(&dir, c.clone()).unwrap();
            for v in 1..=60u64 {
                log.append(vec![ev("a", v)]).unwrap();
            }
            assert!(log.tier_segments(100).unwrap() >= 2);
            tiered = list_segments(&dir)
                .unwrap()
                .into_iter()
                .filter(|(_, f)| f.s3)
                .map(|(b, _)| b)
                .collect();
        }
        // Lose the local marker of one tiered segment and the local summary
        // of another: both come back from S3.
        fs::remove_file(dir.join(seg_name(tiered[0], "s3"))).unwrap();
        fs::remove_file(summary::path(&dir, tiered[1])).unwrap();
        let (log, _) = ExchangeLog::open(&dir, c).unwrap();
        let h = log.health();
        assert_eq!((h.state.as_str(), h.summaries_pending), ("healthy", 0), "{h:?}");
        assert!(dir.join(seg_name(tiered[0], "s3")).exists());
        assert!(summary::path(&dir, tiered[1]).exists());
        let all = log.read_from(1, 1000).unwrap();
        assert_eq!(all.len(), 60);
    }

    #[test]
    fn tiered_reads_never_restore_segments_as_local_files() {
        use super::super::cold_cache;
        let Ok(ep) = std::env::var("GUARAMQ_TEST_S3") else {
            return;
        };
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let mut c = cfg(MIN_SEGMENT_BYTES, 4);
        c.tiering = Some(Arc::new(Tiering {
            client: crate::storage::s3::S3Client::new(
                crate::storage::s3::S3Config::new(&ep, "guaramq-unit", "us-east-1", "guaramq", "guaramq123")
                    .unwrap(),
            ),
            prefix: format!("cold-{}", now_ms()),
            keep_local: 1,
        }));
        c.tiering.as_ref().unwrap().client.ensure_bucket().unwrap();
        let (log, _) = ExchangeLog::open(&dir, c).unwrap();
        for v in 1..=40u64 {
            for a in 0..3 {
                log.append(vec![ev(&format!("a{a}"), v)]).unwrap();
            }
        }
        let before = log.read_from(1, 10_000).unwrap();
        assert!(log.tier_segments(100).unwrap() >= 3);
        let tiered: Vec<u64> = list_segments(&dir).unwrap().into_iter().filter(|(_, f)| f.s3).map(|(b, _)| b).collect();
        let local_logs = || {
            fs::read_dir(&dir)
                .unwrap()
                .filter_map(|e| e.ok()?.file_name().into_string().ok())
                .filter(|n| n.contains(".log"))
                .filter(|n| tiered.iter().any(|b| n.starts_with(&format!("{b:020}"))))
                .collect::<Vec<_>>()
        };
        log.pool.lock().unwrap().clear();

        // A sequential read gets everything back and leaves no file behind.
        assert_eq!(log.read_from(1, 10_000).unwrap(), before);
        assert!(local_logs().is_empty(), "{:?}", local_logs());

        // A point read fetches only its batch with a range request.
        cold_cache::forget_log(log.id);
        let base = tiered[1];
        let s0 = cold_cache::stats();
        let e = log.read_from(base + 1, 1).unwrap();
        assert_eq!(e, vec![before[base as usize].clone()]);
        assert!(cold_cache::stats().range_reads > s0.range_reads);
        assert!(!cold_cache::contains(&(log.id, base)), "a point read does not download the segment");
        assert!(local_logs().is_empty());

        // A segment that keeps getting point reads is downloaded once.
        for i in 0..cold_cache::RANGE_READS_BEFORE_DOWNLOAD as u64 {
            let off = base + 1 + i % 3;
            assert_eq!(log.read_from(off, 1).unwrap()[0].global_offset, off);
        }
        assert!(cold_cache::contains(&(log.id, base)));
        assert!(local_logs().is_empty());

        // Aggregate reads across tiered segments.
        cold_cache::forget_log(log.id);
        let a1 = log.read_aggregate("a1", 1, 100).unwrap();
        assert_eq!(a1.iter().map(|e| e.version.unwrap()).collect::<Vec<_>>(), (1..=40).collect::<Vec<_>>());
        assert!(local_logs().is_empty());
    }

    /// Offsets the fine index still holds for `a0`..`a4`.
    fn fine_offsets(log: &ExchangeLog) -> Vec<u64> {
        (0..5)
            .flat_map(|a| log.agg_index.offsets(&format!("a{a}"), 0, usize::MAX).unwrap())
            .collect()
    }

    #[test]
    fn retention_deletes_the_index_rows_of_what_it_deletes() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let bases = multi_segment_log(&dir);
        let log = reopen(&dir);
        assert_eq!(log.agg_index.aggregate_rows().unwrap().0, 80);
        let start = log.truncate_before(bases[2] + 1).unwrap();
        let kept = fine_offsets(&log);
        assert!(!kept.is_empty() && kept.iter().all(|&o| o >= start), "{kept:?} below {start}");
        assert_eq!(kept.len() as u64, log.latest_offset() - start + 1, "every retained event keeps its row");
        // Reads and the version guard are unchanged.
        let a0 = log.read_aggregate("a0", 1, 100).unwrap();
        assert!(a0.iter().all(|e| e.global_offset >= start));
        assert_eq!(a0.last().unwrap().version, Some(16));
        assert_eq!(log.latest_version("a0").unwrap(), Some(16));
        assert!(log.append(vec![ev("a0", 16)]).is_err());
        log.append(vec![ev("a0", 17)]).unwrap();
        // A reset (raft catch-up) drops every row of the old log.
        let far = log.latest_offset() + 100;
        log.reset(far).unwrap();
        assert_eq!(log.agg_index.aggregate_rows().unwrap(), (0, 0));
        assert_eq!(log.latest_version("a1").unwrap(), Some(16), "versions kept across reset");
    }

    #[test]
    fn boot_deletes_the_rows_an_older_broker_left_below_the_log_start() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let bases = multi_segment_log(&dir);
        let log = reopen(&dir);
        let before: Vec<StoredEvent> = log.read_from(1, 1000).unwrap();
        let start = log.truncate_before(bases[2] + 1).unwrap();
        // What v0.2.0 left: the rows of the deleted events (it never pruned them).
        let stale: Vec<IndexEntry> =
            entries_of(&before).into_iter().filter(|e| e.global_offset < start).collect();
        assert!(!stale.is_empty());
        log.agg_index.record(&stale, log.latest_offset(), true, 0, 0).unwrap();
        // ...and recorded no marker.
        log.agg_index.set_pruned_below(0).unwrap();
        assert!(fine_offsets(&log).iter().any(|&o| o < start));
        drop(log);
        let log = reopen(&dir);
        assert!(fine_offsets(&log).iter().all(|&o| o >= start));
        assert_eq!(log.agg_index.pruned_below().unwrap(), start);
        assert_eq!(log.read_aggregate("a3", 1, 100).unwrap().last().unwrap().version, Some(16));
    }

    #[test]
    fn a_boot_whose_marker_covers_the_log_start_does_not_walk_the_aggregates() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let bases = multi_segment_log(&dir);
        let log = reopen(&dir);
        let start = log.truncate_before(bases[2] + 1).unwrap();
        assert_eq!(log.agg_index.pruned_below().unwrap(), start, "retention moved the marker");
        // A row below the start that only a walk over every aggregate finds.
        let planted = IndexEntry {
            aggregate_id: Some("a0".into()),
            version: Some(1),
            message_id: None,
            global_offset: 1,
            timestamp_ms: 0,
        };
        log.agg_index.record(&[planted], log.latest_offset(), true, 0, 0).unwrap();
        drop(log);
        let log = reopen(&dir);
        assert_eq!(log.agg_index.offsets("a0", 1, 1).unwrap(), vec![1], "boot skipped the walk");
    }

    #[test]
    fn retention_prunes_only_the_aggregates_of_the_deleted_segments() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let bases = multi_segment_log(&dir);
        let log = reopen(&dir);
        // An aggregate no deleted segment names: a pass that walked every
        // aggregate would delete its row; a targeted one never visits it.
        let ghost = IndexEntry {
            aggregate_id: Some("ghost".into()),
            version: Some(1),
            message_id: None,
            global_offset: 1,
            timestamp_ms: 0,
        };
        log.agg_index.record(&[ghost], log.latest_offset(), true, 0, 0).unwrap();
        let start = log.truncate_before(bases[2] + 1).unwrap();
        assert!(fine_offsets(&log).iter().all(|&o| o >= start));
        assert_eq!(log.agg_index.offsets("ghost", 1, 10).unwrap(), vec![1]);
    }

    #[test]
    fn index_prune_resumes_across_budgeted_commits() {
        let d = tempfile::tempdir().unwrap();
        let idx = AggregateIndex::open(d.path()).unwrap();
        let entry = |a: &str, v: u64, off: u64| IndexEntry {
            aggregate_id: Some(a.into()),
            version: Some(v),
            message_id: None,
            global_offset: off,
            timestamp_ms: 0,
        };
        let mut entries: Vec<IndexEntry> = (1..=25).map(|v| entry("a", v, v)).collect();
        entries.extend((1..=5).map(|v| entry("b", v, 25 + v)));
        idx.record(&entries, 30, true, 0, 0).unwrap();
        let names = ["a", "b"];
        // Offsets 1..=29 go; b's version 5 (offset 30) stays.
        assert_eq!(idx.prune_aggregates(&names, 30, 10).unwrap(), (10, 0));
        assert_eq!(idx.prune_aggregates(&names, 30, 10).unwrap(), (10, 0));
        assert_eq!(idx.prune_aggregates(&names, 30, 10).unwrap(), (9, 2));
        assert_eq!(idx.offsets("a", 1, 100).unwrap(), Vec::<u64>::new());
        assert_eq!(idx.offsets("b", 1, 100).unwrap(), vec![30]);
        assert_eq!(idx.latest_version("a").unwrap(), Some(25), "versions stay");
        // Page walk over every aggregate.
        assert_eq!(idx.aggregate_page(None, 1).unwrap(), vec!["a"]);
        assert_eq!(idx.aggregate_page(Some("a"), 10).unwrap(), vec!["b"]);
        assert!(idx.aggregate_page(Some("b"), 10).unwrap().is_empty());
    }

    #[test]
    fn retention_deletes_the_coarse_ranges_of_deleted_segments() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let bases = multi_segment_log(&dir);
        // Index lost: rebuilt from the summaries, so every closed segment
        // is a coarse range.
        fs::remove_dir_all(d.path().join("aggregate_idx")).unwrap();
        let log = reopen(&dir);
        let coarse = |log: &ExchangeLog| -> Vec<u64> {
            (0..5)
                .flat_map(|a| log.agg_index.coarse_ranges(&format!("a{a}"), 0).unwrap())
                .map(|(_, _, base)| base)
                .collect()
        };
        assert!(coarse(&log).iter().any(|&b| b < bases[2]));
        let start = log.truncate_before(bases[2] + 1).unwrap();
        let left = coarse(&log);
        assert!(!left.is_empty() && left.iter().all(|&b| b >= start), "{left:?} below {start}");
        let a2 = log.read_aggregate("a2", 1, 100).unwrap();
        assert!(a2.first().unwrap().global_offset >= start);
        assert_eq!(a2.last().unwrap().version, Some(16));
    }

    #[test]
    fn retention_deletes_the_objects_of_interrupted_uploads() {
        let d = tempfile::tempdir().unwrap();
        let root = d.path().join("x");
        let dir = root.join("segments");
        let bases = multi_segment_log(&dir);
        let open = || {
            let mut c = cfg(MIN_SEGMENT_BYTES, 4);
            // Nothing here talks to S3.
            let s3 = crate::storage::s3::S3Config::new("http://127.0.0.1:1", "b", "us-east-1", "k", "s").unwrap();
            let client = crate::storage::s3::S3Client::new(s3);
            c.tiering = Some(Arc::new(Tiering { client, prefix: "x".into(), keep_local: 1 }));
            ExchangeLog::open(&dir, c).unwrap().0
        };
        let recorded = || {
            let mut lines: Vec<String> = fs::read_dir(d.path().join(".s3-deletes"))
                .into_iter()
                .flatten()
                .flat_map(|e| fs::read_to_string(e.unwrap().path()).unwrap().lines().map(str::to_string).collect::<Vec<_>>())
                .collect();
            lines.sort_by_key(|l| l.split(' ').nth(1).unwrap().parse::<u64>().unwrap());
            lines
        };
        // No upload ever started: nothing to delete.
        let log = open();
        log.truncate_before(bases[1]).unwrap();
        assert!(recorded().is_empty());
        // From here on an upload may have been interrupted (no marker).
        let prefix = tier_objects::own_prefix(&root, log.cfg.tiering.as_deref().unwrap()).unwrap();
        log.truncate_before(bases[2]).unwrap();
        assert_eq!(recorded(), [format!("{prefix} {}", bases[1])]);
        // Stopped after recording the new start: the next boot does the same.
        let next = log.state.read().unwrap().closed.keys().nth(1).copied().unwrap();
        drop(log);
        write_log_start(&root, next).unwrap();
        drop(open());
        assert_eq!(recorded(), [format!("{prefix} {}", bases[1]), format!("{prefix} {}", bases[2])]);
    }

    #[test]
    fn retention_deletes_whole_segments_and_keeps_versions_across_rebuilds() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let bases = multi_segment_log(&dir);
        let log = reopen(&dir);
        let total: u64 = log.segment_sizes().iter().map(|s| s.2).sum();
        assert!(total > 0 && log.segment_sizes().len() == bases.len() + 1);
        // Cut in the middle of the third segment: only whole segments go.
        let cut = bases[2] + 1;
        let start = log.truncate_before(cut).unwrap();
        assert_eq!(start, bases[2]);
        assert_eq!(log.log_start(), bases[2]);
        assert!(!dir.join(seg_name(bases[0], "log")).exists() && !summary::path(&dir, bases[0]).exists());
        let first = log.read_from(1, 1).unwrap();
        assert_eq!(first[0].global_offset, bases[2], "reads below the start skip to it");
        assert_eq!(log.health().state, "healthy", "retention is not data loss");
        drop(log);
        // Boot: no false hole; index lost too: versions survive via retired_versions.
        fs::remove_dir_all(d.path().join("aggregate_idx")).unwrap();
        let log = reopen(&dir);
        assert_eq!(log.health().state, "healthy");
        assert_eq!(log.log_start(), bases[2]);
        for a in 0..5 {
            assert_eq!(log.latest_version(&format!("a{a}")).unwrap(), Some(16));
        }
        assert!(log.append(vec![ev("a0", 16)]).is_err());
        log.append(vec![ev("a0", 17)]).unwrap();
        drop(log);
        // Crash after recording the new start but before deleting files:
        // the next boot finishes the deletion.
        let log = reopen(&dir);
        let next = log.state.read().unwrap().closed.keys().nth(1).copied().unwrap();
        drop(log);
        write_log_start(d.path(), next).unwrap();
        let log = reopen(&dir);
        assert_eq!(log.log_start(), next);
        assert!(!dir.join(seg_name(bases[2], "log")).exists());
        assert_eq!(log.health().state, "healthy");
        // Reset (raft catch-up past retention): empty log at a new start.
        let far = log.latest_offset() + 100;
        log.reset(far).unwrap();
        assert_eq!((log.log_start(), log.latest_offset()), (far, far - 1));
        assert_eq!(log.append(vec![ev("a0", 18)]).unwrap()[0].global_offset, far);
        assert!(log.append(vec![ev("a1", 16)]).is_err(), "versions kept across reset");
        drop(log);
        let log = reopen(&dir);
        assert_eq!(log.read_from(1, 10).unwrap()[0].global_offset, far);
    }

    #[test]
    fn retention_closes_the_active_segment_and_can_empty_the_log() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let (log, _) = ExchangeLog::open(&dir, cfg(1 << 20, 4)).unwrap();
        for v in 1..=10 {
            log.append(vec![ev("a", v)]).unwrap();
        }
        // Part of the active segment expired: closed, and kept while it
        // holds an event that did not.
        assert_eq!(log.truncate_before(5).unwrap(), 1);
        assert_eq!(log.segment_count(), 2);
        assert_eq!(log.truncate_before(10).unwrap(), 1);
        assert_eq!(log.segment_count(), 2, "an empty active segment is not closed again");
        log.append(vec![ev("a", 11)]).unwrap();
        assert_eq!(log.truncate_before(11).unwrap(), 11);
        assert_eq!(log.read_from(1, 10).unwrap().len(), 1);
        // Everything expired: an empty log that keeps counting.
        assert_eq!(log.truncate_before(12).unwrap(), 12);
        assert_eq!((log.log_start(), log.latest_offset()), (12, 11));
        assert!(log.read_from(1, 10).unwrap().is_empty() && log.segment_sizes().is_empty());
        drop(log);
        let log = reopen(&dir);
        assert_eq!((log.log_start(), log.latest_offset()), (12, 11));
        assert_eq!(log.health().state, "healthy");
        drop(log);
        // The index is lost while no segment is left: versions survive.
        fs::remove_dir_all(d.path().join("aggregate_idx")).unwrap();
        let log = reopen(&dir);
        assert_eq!(log.latest_version("a").unwrap(), Some(11));
        assert_eq!(log.health().state, "healthy");
        assert!(log.append(vec![ev("a", 11)]).is_err());
        assert_eq!(log.append(vec![ev("a", 12)]).unwrap()[0].global_offset, 12);
    }

    /// The disk fills up while the segment is being closed: its summary may
    /// be on disk already, so later events must go to another segment.
    #[test]
    fn events_after_a_failed_rotation_survive_a_restart() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().join("segments");
        let (log, _) = ExchangeLog::open(&dir, cfg(1 << 20, 4)).unwrap();
        log.append(vec![ev("a", 1), ev("a", 2)]).unwrap();
        let blocker = dir.join(seg_name(3, "log"));
        fs::create_dir(&blocker).unwrap(); // the new segment cannot be created
        assert!(log.truncate_before(2).is_err());
        assert!(log.append(vec![ev("a", 3)]).is_err(), "not into the segment being closed");
        fs::remove_dir(&blocker).unwrap();
        log.append(vec![ev("a", 3)]).unwrap();
        drop(log);
        let log = reopen(&dir);
        let all: Vec<u64> = log.read_from(1, 10).unwrap().iter().map(|e| e.global_offset).collect();
        assert_eq!(all, [1, 2, 3]);
        assert_eq!(log.latest_version("a").unwrap(), Some(3));
    }

    #[test]
    fn append_read_and_reopen() {
        let d = tempfile::tempdir().unwrap();
        {
            let (log, rep) = ExchangeLog::open(d.path(), cfg(1 << 20, 4)).unwrap();
            assert_eq!(rep.next_offset, 1);
            let r = log.append(vec![ev("a", 1), ev("b", 1)]).unwrap();
            assert_eq!(r[0].global_offset, 1);
            assert_eq!(r[1].global_offset, 2);
            log.append(vec![ev("a", 2)]).unwrap();
            assert_eq!(log.latest_offset(), 3);
            let all = log.read_from(0, 100).unwrap();
            assert_eq!(
                all.iter().map(|e| e.global_offset).collect::<Vec<_>>(),
                vec![1, 2, 3]
            );
            let tail = log.read_from(2, 100).unwrap();
            assert_eq!(tail.len(), 2);
            assert_eq!(tail[0].global_offset, 2);
        }
        let (log, rep) = ExchangeLog::open(d.path(), cfg(1 << 20, 4)).unwrap();
        assert_eq!(rep.next_offset, 4);
        assert_eq!(log.latest_version("a").unwrap(), Some(2));
        assert_eq!(log.latest_version("b").unwrap(), Some(1));
    }

    #[test]
    fn version_continuity_is_enforced() {
        let d = tempfile::tempdir().unwrap();
        let (log, _) = ExchangeLog::open(d.path(), cfg(1 << 20, 4)).unwrap();
        log.append(vec![ev("a", 1)]).unwrap();
        assert!(matches!(
            log.append(vec![ev("a", 3)]),
            Err(StorageError::VersionConflict { current: 1, .. })
        ));
        assert!(matches!(
            log.append(vec![ev("b", 1), ev("b", 1)]),
            Err(StorageError::VersionConflict { .. })
        ));
        // Nothing was written by the rejected batches.
        assert_eq!(log.latest_offset(), 1);
    }

    #[test]
    fn rotation_and_lru_pool_bound_open_handles() {
        let d = tempfile::tempdir().unwrap();
        let (log, _) = ExchangeLog::open(d.path(), cfg(4096, 3)).unwrap();
        for v in 1..=400u64 {
            log.append(vec![ev("a", v)]).unwrap();
        }
        let segs = log.segment_count();
        assert!(segs > 10, "esperava muitos segmentos, obtive {segs}");
        // Full read of the whole history (replay) with a 3-handle pool.
        let mut cursor = 1;
        let mut seen = 0;
        loop {
            let page = log.read_from(cursor, 37).unwrap();
            if page.is_empty() {
                break;
            }
            for e in &page {
                assert_eq!(e.global_offset, cursor);
                assert_eq!(e.version, Some(cursor));
                cursor += 1;
                seen += 1;
            }
            assert!(log.open_segment_handles() <= 3);
        }
        assert_eq!(seen, 400);
        drop(log);
        let (log, rep) = ExchangeLog::open(d.path(), cfg(4096, 3)).unwrap();
        assert_eq!(rep.next_offset, 401);
        assert_eq!(rep.segments, segs);
        assert_eq!(log.read_from(399, 10).unwrap().len(), 2);
    }

    #[test]
    fn torn_tail_is_truncated_on_recovery() {
        let d = tempfile::tempdir().unwrap();
        {
            let (log, _) = ExchangeLog::open(d.path(), cfg(1 << 20, 4)).unwrap();
            for v in 1..=5 {
                log.append(vec![ev("a", v)]).unwrap();
            }
        }
        let log_path = d.path().join(seg_name(1, "log"));
        let full = fs::metadata(&log_path).unwrap().len();
        // Simulate a crash in the middle of writing the 6th batch plus a desynced .idx.
        let mut f = OpenOptions::new().append(true).open(&log_path).unwrap();
        f.write_all(&[0u8, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).unwrap();
        let mut i = OpenOptions::new()
            .append(true)
            .open(d.path().join(seg_name(1, "idx")))
            .unwrap();
        i.write_all(&[9, 9, 9, 9, 9, 9, 9, 9, 1]).unwrap();
        drop((f, i));
        let (log, rep) = ExchangeLog::open(d.path(), cfg(1 << 20, 4)).unwrap();
        assert_eq!(rep.truncated_bytes, 11);
        assert_eq!(rep.next_offset, 6);
        assert_eq!(fs::metadata(&log_path).unwrap().len(), full);
        assert_eq!(
            fs::metadata(d.path().join(seg_name(1, "idx")))
                .unwrap()
                .len(),
            5 * 8
        );
        // Keeps writing normally after the truncation.
        log.append(vec![ev("a", 6)]).unwrap();
        assert_eq!(log.read_from(1, 100).unwrap().len(), 6);
    }

    #[test]
    fn truncation_at_every_byte_of_last_batch_recovers() {
        let d = tempfile::tempdir().unwrap();
        {
            let (log, _) = ExchangeLog::open(d.path(), cfg(1 << 20, 4)).unwrap();
            log.append(vec![ev("a", 1)]).unwrap();
            log.append(vec![ev("a", 2), ev("b", 1)]).unwrap();
        }
        let log_path = d.path().join(seg_name(1, "log"));
        let original = fs::read(&log_path).unwrap();
        let first_batch_len = {
            let f = File::open(&log_path).unwrap();
            match master_log::read_batch_at(&f, 0, original.len() as u64, u32::MAX) {
                BatchRead::Ok { next_pos, .. } => next_pos as usize,
                other => panic!("{other:?}"),
            }
        };
        for cut in first_batch_len..original.len() {
            fs::write(&log_path, &original[..cut]).unwrap();
            let (log, rep) = ExchangeLog::open(d.path(), cfg(1 << 20, 4)).unwrap();
            assert_eq!(rep.next_offset, 2, "corte em {cut}");
            assert_eq!(log.latest_version("a").unwrap(), Some(1));
            assert_eq!(log.latest_version("b").unwrap(), None);
        }
    }

    #[test]
    fn dead_letter_copies_skip_version_tracking() {
        let d = tempfile::tempdir().unwrap();
        let (log, _) = ExchangeLog::open(d.path(), cfg(1 << 20, 4)).unwrap();
        let mut c = ev("a", 7);
        c.dead_letter_copy = true;
        log.append(vec![c.clone(), c]).unwrap();
        assert_eq!(log.latest_version("a").unwrap(), None);
        log.append(vec![ev("a", 1)]).unwrap();
        assert_eq!(log.latest_version("a").unwrap(), Some(1));
    }

    #[test]
    fn codec_toggle_and_cold_compaction_preserve_history() {
        let d = tempfile::tempdir().unwrap();
        let (log, _) = ExchangeLog::open(d.path(), cfg(16 * 1024, 4)).unwrap();
        let mut v = 0;
        let mut batch = |log: &ExchangeLog, n: u64| {
            let evs: Vec<_> = (0..n)
                .map(|_| {
                    v += 1;
                    ev("a", v)
                })
                .collect();
            log.append(evs).unwrap();
        };
        // none -> lz4 -> zstd -> none, toggled at runtime.
        for codec in [
            Codec::None,
            Codec::Lz4,
            Codec::Zstd,
            Codec::None,
            Codec::Lz4,
        ] {
            log.set_options(
                16 * 1024,
                CompressionPolicy {
                    hot: codec,
                    ..Default::default()
                },
            );
            for _ in 0..6 {
                batch(&log, 30);
            }
        }
        let total = v;
        let before: Vec<_> = log.read_from(1, 10_000).unwrap();
        assert_eq!(before.len() as u64, total);
        let closed = log.segment_count() - 1;
        assert!(closed >= 3);
        log.set_options(
            16 * 1024,
            CompressionPolicy {
                cold: Codec::Zstd,
                ..Default::default()
            },
        );
        assert_eq!(log.compact_cold(1000).unwrap(), closed);
        assert_eq!(
            log.compact_cold(1000).unwrap(),
            0,
            "marker prevents recompaction"
        );
        let after = log.read_from(1, 10_000).unwrap();
        assert_eq!(after, before);
        drop(log);
        // Reopen: boot scan decodes mixed/compacted segments.
        let (log, rep) = ExchangeLog::open(d.path(), cfg(16 * 1024, 4)).unwrap();
        assert_eq!(rep.next_offset, total + 1);
        assert_eq!(log.latest_version("a").unwrap(), Some(total));
        assert_eq!(log.read_from(1, 10_000).unwrap(), before);
    }

    #[test]
    fn crash_mid_compaction_is_recoverable() {
        let d = tempfile::tempdir().unwrap();
        let (log, _) = ExchangeLog::open(d.path(), cfg(4096, 4)).unwrap();
        for v in 1..=60 {
            log.append(vec![ev("a", v)]).unwrap();
        }
        let before = log.read_from(1, 1000).unwrap();
        drop(log);
        // Simulate a crash after step 2 (old .idx removed, leftover temp file).
        fs::remove_file(d.path().join(seg_name(1, "idx"))).unwrap();
        fs::write(d.path().join(seg_name(1, "log.compacting")), b"partial").unwrap();
        let (log, _) = ExchangeLog::open(d.path(), cfg(4096, 4)).unwrap();
        assert_eq!(log.read_from(1, 1000).unwrap(), before);
    }
}
