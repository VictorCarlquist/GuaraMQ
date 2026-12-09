//! Decoded batches kept in memory for the reads that follow.
//!
//! A queue delivery reads one event, yet the log stores events in batches:
//! without this cache every delivery would read, check and decompress the
//! whole batch again. Batches are cached decompressed, keyed by
//! `(log id, base offset)`, so the events read from one batch are slices of
//! one shared buffer (`Bytes`), never copies.
//!
//! Appends put the batch they just wrote, so live deliveries never touch the
//! disk. Reads put what they had to fetch. One budget for the whole broker
//! (`--batch-cache-bytes`), least recently used out first; `0` disables it.
//! Batches are immutable. A reset can reuse offsets, so the key carries the
//! log's generation, bumped by every reset: a reader still holding the old
//! files can only fill keys nobody reads again.

use bytes::Bytes;
use lru::LruCache;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

pub const DEFAULT_CAPACITY: u64 = 64 * 1024 * 1024;

/// `(log id, generation, batch base offset)`.
type Key = (u64, u64, u64);

struct Cache {
    lru: LruCache<Key, Bytes>,
    bytes: u64,
}

static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(|| Mutex::new(Cache { lru: LruCache::unbounded(), bytes: 0 }));
static CAPACITY: AtomicU64 = AtomicU64::new(DEFAULT_CAPACITY);
static HITS: AtomicU64 = AtomicU64::new(0);
static MISSES: AtomicU64 = AtomicU64::new(0);

pub fn configure(capacity_bytes: u64) {
    CAPACITY.store(capacity_bytes, Ordering::Relaxed);
    let mut c = CACHE.lock().unwrap();
    evict(&mut c, capacity_bytes);
}

fn evict(c: &mut Cache, cap: u64) {
    while c.bytes > cap {
        match c.lru.pop_lru() {
            Some((_, b)) => c.bytes -= b.len() as u64,
            None => break,
        }
    }
}

/// The decompressed records of batch `base` of log `log`, if cached.
pub fn get(log: u64, generation: u64, base: u64) -> Option<Bytes> {
    if CAPACITY.load(Ordering::Relaxed) == 0 {
        return None;
    }
    let hit = CACHE.lock().unwrap().lru.get(&(log, generation, base)).cloned();
    if hit.is_some() {
        HITS.fetch_add(1, Ordering::Relaxed);
    } else {
        MISSES.fetch_add(1, Ordering::Relaxed);
    }
    hit
}

/// Keeps a decompressed batch. A batch larger than a quarter of the budget
/// is not kept: it would push out everything else for one reader.
pub fn put(log: u64, generation: u64, base: u64, raw: Bytes) {
    let cap = CAPACITY.load(Ordering::Relaxed);
    let size = raw.len() as u64;
    if cap == 0 || size == 0 || size > cap / 4 {
        return;
    }
    let mut c = CACHE.lock().unwrap();
    if let Some(old) = c.lru.put((log, generation, base), raw) {
        c.bytes -= old.len() as u64;
    }
    c.bytes += size;
    evict(&mut c, cap);
}

/// Drops every batch of a log (closed, deleted or reset).
pub fn forget_log(log: u64) {
    let mut c = CACHE.lock().unwrap();
    let keys: Vec<Key> = c.lru.iter().map(|(k, _)| *k).filter(|k| k.0 == log).collect();
    for k in keys {
        if let Some(b) = c.lru.pop(&k) {
            c.bytes -= b.len() as u64;
        }
    }
}

/// `(bytes, batches, hits, misses)`.
pub fn stats() -> (u64, usize, u64, u64) {
    let c = CACHE.lock().unwrap();
    (c.bytes, c.lru.len(), HITS.load(Ordering::Relaxed), MISSES.load(Ordering::Relaxed))
}

pub fn write_metrics(out: &mut String) {
    use std::fmt::Write;
    let (bytes, batches, hits, misses) = stats();
    for (name, kind, v) in [
        ("broker_batch_cache_bytes", "gauge", bytes),
        ("broker_batch_cache_batches", "gauge", batches as u64),
        ("broker_batch_cache_capacity_bytes", "gauge", CAPACITY.load(Ordering::Relaxed)),
        ("broker_batch_cache_hits_total", "counter", hits),
        ("broker_batch_cache_misses_total", "counter", misses),
    ] {
        let _ = writeln!(out, "# TYPE {name} {kind}\n{name} {v}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The cache is process-wide: these tests use log ids nobody else does.

    #[test]
    fn keeps_batches_until_the_budget_and_forgets_logs() {
        let log = u64::MAX - 1;
        put(log, 0, 1, Bytes::from(vec![1u8; 1000]));
        put(log, 0, 2, Bytes::from(vec![2u8; 1000]));
        assert_eq!(get(log, 0, 1).unwrap()[0], 1);
        assert!(get(log, 0, 3).is_none());
        assert!(get(log, 1, 1).is_none(), "another generation");
        // Shared, not copied.
        let a = get(log, 0, 2).unwrap();
        let b = get(log, 0, 2).unwrap();
        assert_eq!(a.as_ptr(), b.as_ptr());
        forget_log(log);
        assert!(get(log, 0, 1).is_none() && get(log, 0, 2).is_none());
    }

    #[test]
    fn refuses_batches_above_a_quarter_of_the_budget() {
        let log = u64::MAX - 2;
        put(log, 0, 1, Bytes::from(vec![0u8; (DEFAULT_CAPACITY / 4 + 1) as usize]));
        assert!(get(log, 0, 1).is_none());
        forget_log(log);
    }
}
