//! Idempotency of producer retries (`x-message-id`).
//!
//! Two layers: an in-memory LRU of recent writes (hot path) in front of the
//! connector's persistent index (`EventLogStore::find_message_ids`), so a
//! retry is recognized even after the LRU evicted it or the broker restarted.
//!
//! Keys (both deduplicated within the exchange's `x-idempotency-window-ms`;
//! on Postgres, reusing an aggregate-scoped id after the window is rejected
//! by the spec's `UNIQUE (exchange_name, aggregate_id, message_id)`):
//! - `(AggregateId, x-message-id)`. If `expected_version` is present, the
//!   retry only matches the write of the same `expected + 1` transition;
//!   the `ExchangeActor` also checks that transition directly in the
//!   aggregate index, which covers the whole log regardless of the window.
//! - `(None, x-message-id)` for aggregate-less events.

use crate::storage::traits::{MessageHit, MessageKey, within_window};
use lru::LruCache;
use std::num::NonZeroUsize;

/// A persisted write identified by its [`MessageKey`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordedWrite {
    pub version: Option<u64>,
    pub global_offset: u64,
    pub timestamp_ms: u64,
}

impl From<MessageHit> for RecordedWrite {
    fn from(h: MessageHit) -> Self {
        Self {
            version: h.version,
            global_offset: h.global_offset,
            timestamp_ms: h.timestamp_ms,
        }
    }
}

/// Whether `write` (recorded under `key`) makes a publish with
/// `expected_version` a retry rather than a new event.
pub fn is_retry(
    key: &MessageKey,
    write: &RecordedWrite,
    expected_version: Option<u64>,
    window_ms: u64,
    now_ms: u64,
) -> bool {
    match (&key.aggregate_id, expected_version) {
        (_, None) => within_window(write.timestamp_ms, window_ms, now_ms),
        (Some(_), Some(e)) => write.version == Some(e + 1),
        (None, Some(_)) => within_window(write.timestamp_ms, window_ms, now_ms),
    }
}

pub struct IdempotencyCache {
    cache: LruCache<MessageKey, RecordedWrite>,
}

impl IdempotencyCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            cache: LruCache::new(NonZeroUsize::new(capacity.max(1)).unwrap()),
        }
    }

    pub fn get(&mut self, key: &MessageKey) -> Option<RecordedWrite> {
        self.cache.get(key).copied()
    }

    pub fn record(&mut self, key: MessageKey, write: RecordedWrite) {
        self.cache.put(key, write);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(agg: Option<&str>, m: &str) -> MessageKey {
        MessageKey {
            aggregate_id: agg.map(str::to_string),
            message_id: m.to_string(),
        }
    }

    #[test]
    fn aggregate_retry_matches_only_same_transition() {
        let mut c = IdempotencyCache::new(10);
        let w = RecordedWrite {
            version: Some(2),
            global_offset: 9,
            timestamp_ms: 1_000,
        };
        c.record(key(Some("pedido-1"), "m1"), w);
        let k = key(Some("pedido-1"), "m1");
        let hit = c.get(&k).unwrap();
        assert!(is_retry(&k, &hit, Some(1), 500, 1_200));
        assert!(is_retry(&k, &hit, None, 500, 1_200));
        assert!(!is_retry(&k, &hit, Some(2), 500, 1_200));
        assert!(c.get(&key(Some("pedido-1"), "m2")).is_none());
        assert!(c.get(&key(Some("pedido-2"), "m1")).is_none());
        // After the window only the version check still recognizes it.
        assert!(!is_retry(&k, &hit, None, 500, 9_000));
        assert!(is_retry(&k, &hit, Some(1), 500, 9_000));
    }

    #[test]
    fn aggregate_less_retry_respects_window() {
        let k = key(None, "m1");
        let w = RecordedWrite {
            version: None,
            global_offset: 3,
            timestamp_ms: 1_000,
        };
        assert!(is_retry(&k, &w, None, 500, 1_400));
        assert!(!is_retry(&k, &w, None, 500, 1_500));
        // Window 0 disables aggregate-less deduplication.
        assert!(!is_retry(&k, &w, None, 0, 1_000));
        assert_ne!(key(None, "m1"), key(Some(""), "m1"));
    }
}
