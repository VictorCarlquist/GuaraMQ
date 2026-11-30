//! Bounded LRU cache of `AggregateId -> current version` with fallback to
//! the `EventLogStore` (avoids RAM blow-up with millions of aggregates).

use crate::storage::traits::{EventLogStore, StorageError};
use lru::LruCache;
use std::num::NonZeroUsize;

pub struct VersionGuard {
    cache: LruCache<String, u64>,
}

impl VersionGuard {
    pub fn new(capacity: usize) -> Self {
        Self {
            cache: LruCache::new(NonZeroUsize::new(capacity.max(1)).unwrap()),
        }
    }

    /// Current version (0 = new aggregate).
    pub async fn current(
        &mut self,
        store: &dyn EventLogStore,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<u64, StorageError> {
        if let Some(v) = self.cache.get(aggregate_id) {
            return Ok(*v);
        }
        let v = store
            .latest_version(exchange, aggregate_id)
            .await?
            .unwrap_or(0);
        self.cache.put(aggregate_id.to_string(), v);
        Ok(v)
    }

    pub fn set(&mut self, aggregate_id: &str, version: u64) {
        self.cache.put(aggregate_id.to_string(), version);
    }

    /// Drops the entry (e.g. I/O failure after an optimistic reservation); the
    /// next lookup reloads it from the store.
    pub fn invalidate(&mut self, aggregate_id: &str) {
        self.cache.pop(aggregate_id);
    }
}
