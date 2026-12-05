//! Process-wide cache of tiered segments read back from S3 (#49).
//!
//! A read of a tiered segment no longer restores it as a regular local file
//! (that left up to `--max-open-segments` segments per exchange on disk until
//! a tiering pass). Instead:
//!
//! - **Point reads** (a few events, as in aggregate reads, queue deliveries or
//!   the console) fetch only the batches they need with S3 range requests,
//!   located through the segment's `.idx` (kept in a small in-memory cache).
//! - **Sequential reads**, and a segment that keeps getting point reads
//!   ([`RANGE_READS_BEFORE_DOWNLOAD`]), download the whole segment into an
//!   unlinked temporary file. The open handle keeps it readable, the space is
//!   freed when the last reader drops it, and a crash leaves nothing behind.
//! - Those downloads live here, bounded by `--tiering-cache-bytes` in LRU
//!   order, and shrink to what is in use while the disk is near its circuit
//!   breaker ([`crate::storage::disk_near_limit`]).
//!
//! Entries are keyed by `(log id, segment base)`: the id is unique per opened
//! log, so a deleted and recreated exchange never reads stale segments.

use super::segment_manager::SegmentReader;
use crate::storage::IoThrottle;
use lru::LruCache;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, RwLock};

/// Default `--tiering-cache-bytes`.
pub const DEFAULT_CACHE_BYTES: u64 = 512 * 1024 * 1024;
/// In-memory `.idx` cache for range reads (16 bytes per batch).
const INDEX_CACHE_BYTES: u64 = 64 * 1024 * 1024;
/// Point reads of one tiered segment served by range requests before the
/// next one downloads the whole segment (a consumer working through old
/// history would otherwise make one request per event).
pub const RANGE_READS_BEFORE_DOWNLOAD: u32 = 8;
/// Largest read (in events) served by range requests.
pub const POINT_READ_MAX: usize = 16;
/// Segments whose point reads are being counted.
const TRACKED_SEGMENTS: usize = 4096;

pub type Key = (u64, u64);

static CAPACITY: AtomicU64 = AtomicU64::new(DEFAULT_CACHE_BYTES);
static THROTTLE: LazyLock<RwLock<Arc<IoThrottle>>> = LazyLock::new(|| RwLock::new(IoThrottle::unlimited()));
static NEXT_LOG_ID: AtomicU64 = AtomicU64::new(1);

static HITS: AtomicU64 = AtomicU64::new(0);
static DOWNLOADS: AtomicU64 = AtomicU64::new(0);
static DOWNLOADED_BYTES: AtomicU64 = AtomicU64::new(0);
static RANGE_READS: AtomicU64 = AtomicU64::new(0);

struct Inner {
    segments: LruCache<Key, Arc<SegmentReader>>,
    bytes: u64,
    indexes: LruCache<Key, Arc<Vec<(u64, u64)>>>,
    index_bytes: u64,
    point_reads: LruCache<Key, u32>,
}

static CACHE: LazyLock<Mutex<Inner>> = LazyLock::new(|| {
    Mutex::new(Inner {
        segments: LruCache::unbounded(),
        bytes: 0,
        indexes: LruCache::unbounded(),
        index_bytes: 0,
        point_reads: LruCache::new(std::num::NonZeroUsize::new(TRACKED_SEGMENTS).unwrap()),
    })
});

/// Sets `--tiering-cache-bytes` and the download rate (`--replay-io-limit-mbps`,
/// 0 = unlimited). Called once at startup.
pub fn configure(cache_bytes: u64, download_mbps: u64) {
    CAPACITY.store(cache_bytes, Ordering::Relaxed);
    *THROTTLE.write().unwrap() = IoThrottle::new(download_mbps);
}

/// Throttle of the bytes downloaded from S3.
pub fn throttle() -> Arc<IoThrottle> {
    THROTTLE.read().unwrap().clone()
}

/// A new id for an opened exchange log.
pub fn next_log_id() -> u64 {
    NEXT_LOG_ID.fetch_add(1, Ordering::Relaxed)
}

pub fn get(key: &Key) -> Option<Arc<SegmentReader>> {
    let r = CACHE.lock().unwrap().segments.get(key).cloned();
    if r.is_some() {
        HITS.fetch_add(1, Ordering::Relaxed);
    }
    r
}

pub fn contains(key: &Key) -> bool {
    CACHE.lock().unwrap().segments.contains(key)
}

/// Caches a downloaded segment, then evicts the least recently used ones
/// past the capacity (or all but this one while the disk is near its
/// limit). Evicted segments stay readable by whoever still holds them.
pub fn insert(key: Key, reader: Arc<SegmentReader>) {
    let mut c = CACHE.lock().unwrap();
    c.bytes += reader.bytes();
    if let Some((_, old)) = c.segments.push(key, reader) {
        c.bytes -= old.bytes();
    }
    let cap = CAPACITY.load(Ordering::Relaxed);
    let tight = crate::storage::disk_near_limit();
    while c.segments.len() > 1 && (tight || c.bytes > cap) {
        if let Some((_, old)) = c.segments.pop_lru() {
            c.bytes -= old.bytes();
        }
    }
}

/// Drops the cached data of one segment (deleted by retention).
pub fn forget(key: &Key) {
    let mut c = CACHE.lock().unwrap();
    if let Some(old) = c.segments.pop(key) {
        c.bytes -= old.bytes();
    }
    if let Some(old) = c.indexes.pop(key) {
        c.index_bytes -= index_bytes(&old);
    }
    c.point_reads.pop(key);
}

/// Drops everything cached for one log (exchange deleted or reset).
pub fn forget_log(log_id: u64) {
    let mut c = CACHE.lock().unwrap();
    let keys: Vec<Key> = c.segments.iter().map(|(k, _)| *k).filter(|k| k.0 == log_id).collect();
    for k in keys {
        if let Some(old) = c.segments.pop(&k) {
            c.bytes -= old.bytes();
        }
    }
    let keys: Vec<Key> = c.indexes.iter().map(|(k, _)| *k).filter(|k| k.0 == log_id).collect();
    for k in keys {
        if let Some(old) = c.indexes.pop(&k) {
            c.index_bytes -= index_bytes(&old);
        }
    }
}

fn index_bytes(index: &[(u64, u64)]) -> u64 {
    (index.len() * 16) as u64
}

pub fn index(key: &Key) -> Option<Arc<Vec<(u64, u64)>>> {
    CACHE.lock().unwrap().indexes.get(key).cloned()
}

pub fn insert_index(key: Key, index: Arc<Vec<(u64, u64)>>) {
    let mut c = CACHE.lock().unwrap();
    c.index_bytes += index_bytes(&index);
    if let Some((_, old)) = c.indexes.push(key, index) {
        c.index_bytes -= index_bytes(&old);
    }
    while c.indexes.len() > 1 && c.index_bytes > INDEX_CACHE_BYTES {
        if let Some((_, old)) = c.indexes.pop_lru() {
            c.index_bytes -= index_bytes(&old);
        }
    }
}

/// Counts a point read of a segment that is not cached; returns how many
/// it has had, this one included.
pub fn note_point_read(key: Key) -> u32 {
    let mut c = CACHE.lock().unwrap();
    let n = c.point_reads.get(&key).copied().unwrap_or(0) + 1;
    c.point_reads.put(key, n);
    n
}

pub fn record_download(bytes: u64) {
    DOWNLOADS.fetch_add(1, Ordering::Relaxed);
    DOWNLOADED_BYTES.fetch_add(bytes, Ordering::Relaxed);
}

pub fn record_range_read(bytes: u64) {
    RANGE_READS.fetch_add(1, Ordering::Relaxed);
    DOWNLOADED_BYTES.fetch_add(bytes, Ordering::Relaxed);
}

/// Counters and sizes for the metrics endpoint.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub cached_bytes: u64,
    pub cached_segments: u64,
    pub capacity_bytes: u64,
    pub hits: u64,
    pub downloads: u64,
    pub range_reads: u64,
    pub downloaded_bytes: u64,
}

pub fn stats() -> Stats {
    let c = CACHE.lock().unwrap();
    Stats {
        cached_bytes: c.bytes,
        cached_segments: c.segments.len() as u64,
        capacity_bytes: CAPACITY.load(Ordering::Relaxed),
        hits: HITS.load(Ordering::Relaxed),
        downloads: DOWNLOADS.load(Ordering::Relaxed),
        range_reads: RANGE_READS.load(Ordering::Relaxed),
        downloaded_bytes: DOWNLOADED_BYTES.load(Ordering::Relaxed),
    }
}

/// Appends the cache's Prometheus metrics to a `/metrics` response.
pub fn write_metrics(out: &mut String) {
    use std::fmt::Write;
    let s = stats();
    for (name, kind, v) in [
        ("broker_tiering_cache_bytes", "gauge", s.cached_bytes),
        ("broker_tiering_cache_segments", "gauge", s.cached_segments),
        ("broker_tiering_cache_capacity_bytes", "gauge", s.capacity_bytes),
        ("broker_tiering_cache_hits_total", "counter", s.hits),
        ("broker_tiering_downloads_total", "counter", s.downloads),
        ("broker_tiering_range_reads_total", "counter", s.range_reads),
        ("broker_tiering_downloaded_bytes_total", "counter", s.downloaded_bytes),
    ] {
        let _ = writeln!(out, "# TYPE {name} {kind}\n{name} {v}");
    }
}
