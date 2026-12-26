//! Per-exchange connector routing (`x-storage-backend` declared on each
//! exchange). The broker core sees a single `EventLogStore`; this adapter
//! dispatches every call to the connector chosen when the exchange was
//! declared (`fs_log`, `embedded_kv`, `postgres`; `hybrid` exchanges keep their
//! events on `fs_log`).

use crate::storage::traits::{
    AggregateSnapshot, AppendReceipt, EventLogStore, ExchangeStorageOptions, NewEvent,
    StorageError, StoredEvent,
};
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

pub struct CompositeEventLog {
    default: String,
    backends: HashMap<String, Arc<dyn EventLogStore>>,
    routes: RwLock<HashMap<String, Arc<dyn EventLogStore>>>,
}

impl CompositeEventLog {
    pub fn new(default: &str, backends: HashMap<String, Arc<dyn EventLogStore>>) -> Self {
        Self {
            default: default.to_string(),
            backends,
            routes: RwLock::new(HashMap::new()),
        }
    }

    fn resolve_name<'a>(&'a self, requested: &'a str) -> &'a str {
        match requested {
            "" => &self.default,
            "hybrid" => "fs_log",
            other => other,
        }
    }

    fn route(&self, exchange: &str) -> Result<Arc<dyn EventLogStore>, StorageError> {
        self.routes
            .read()
            .unwrap()
            .get(exchange)
            .cloned()
            .ok_or_else(|| StorageError::ExchangeNotFound(exchange.into()))
    }
}

#[async_trait]
impl EventLogStore for CompositeEventLog {
    async fn sync_all(&self) -> Result<(), StorageError> {
        for store in self.backends.values() {
            store.sync_all().await?;
        }
        Ok(())
    }

    async fn open_exchange(
        &self,
        exchange: &str,
        options: ExchangeStorageOptions,
    ) -> Result<(), StorageError> {
        let name = self.resolve_name(&options.backend).to_string();
        let store = self.backends.get(&name).cloned().ok_or_else(|| {
            let mut available: Vec<&String> = self.backends.keys().collect();
            available.sort();
            StorageError::Unsupported(format!(
                "x-storage-backend '{}' indisponível neste modo do broker (disponíveis: {available:?})",
                options.backend
            ))
        })?;
        store.open_exchange(exchange, options).await?;
        self.routes
            .write()
            .unwrap()
            .insert(exchange.to_string(), store);
        Ok(())
    }

    async fn configure(
        &self,
        exchange: &str,
        options: ExchangeStorageOptions,
    ) -> Result<(), StorageError> {
        self.route(exchange)?.configure(exchange, options).await
    }

    async fn compact_cold(&self, max_segments: usize) -> Result<usize, StorageError> {
        let mut total = 0;
        for b in self.backends.values() {
            total += b.compact_cold(max_segments).await?;
        }
        Ok(total)
    }

    async fn delete_exchange(&self, exchange: &str) -> Result<(), StorageError> {
        let store = self.route(exchange)?;
        store.delete_exchange(exchange).await?;
        self.routes.write().unwrap().remove(exchange);
        Ok(())
    }

    async fn append(
        &self,
        exchange: &str,
        batch: Vec<NewEvent>,
    ) -> Result<Vec<AppendReceipt>, StorageError> {
        self.route(exchange)?.append(exchange, batch).await
    }

    async fn read_from(
        &self,
        exchange: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError> {
        self.route(exchange)?.read_from(exchange, from, limit).await
    }

    async fn read_many(&self, exchange: &str, offsets: &[u64]) -> Vec<Result<Option<StoredEvent>, StorageError>> {
        match self.route(exchange) {
            Ok(store) => store.read_many(exchange, offsets).await,
            Err(e) => offsets.iter().map(|_| Err(e.clone())).collect(),
        }
    }

    async fn latest_version(
        &self,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<Option<u64>, StorageError> {
        self.route(exchange)?
            .latest_version(exchange, aggregate_id)
            .await
    }

    async fn latest_global_offset(&self, exchange: &str) -> Result<u64, StorageError> {
        self.route(exchange)?.latest_global_offset(exchange).await
    }

    async fn truncate_before(&self, exchange: &str, before: u64) -> Result<u64, StorageError> {
        self.route(exchange)?.truncate_before(exchange, before).await
    }

    async fn reset_log(&self, exchange: &str, start: u64) -> Result<(), StorageError> {
        self.route(exchange)?.reset_log(exchange, start).await
    }

    async fn log_start(&self, exchange: &str) -> Result<u64, StorageError> {
        self.route(exchange)?.log_start(exchange).await
    }

    async fn segment_sizes(&self, exchange: &str) -> Result<Vec<(u64, u64, u64)>, StorageError> {
        self.route(exchange)?.segment_sizes(exchange).await
    }

    async fn first_within_size(&self, exchange: &str, max: u64, until: u64) -> Result<u64, StorageError> {
        self.route(exchange)?.first_within_size(exchange, max, until).await
    }

    async fn retired_versions(&self, exchange: &str) -> Result<Vec<(String, u64)>, StorageError> {
        self.route(exchange)?.retired_versions(exchange).await
    }

    async fn seed_versions(&self, exchange: &str, versions: &[(String, u64)]) -> Result<(), StorageError> {
        self.route(exchange)?.seed_versions(exchange, versions).await
    }

    async fn storage_health(
        &self,
        exchange: &str,
    ) -> Result<Option<crate::storage::traits::StorageHealth>, StorageError> {
        self.route(exchange)?.storage_health(exchange).await
    }

    async fn accept_data_loss(
        &self,
        exchange: &str,
    ) -> Result<crate::storage::traits::StorageHealth, StorageError> {
        self.route(exchange)?.accept_data_loss(exchange).await
    }

    async fn find_message_ids(
        &self,
        exchange: &str,
        keys: &[crate::storage::traits::MessageKey],
        window_ms: u64,
    ) -> Result<Vec<Option<crate::storage::traits::MessageHit>>, StorageError> {
        self.route(exchange)?
            .find_message_ids(exchange, keys, window_ms)
            .await
    }

    async fn read_aggregate(
        &self,
        exchange: &str,
        aggregate_id: &str,
        from_version: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError> {
        self.route(exchange)?
            .read_aggregate(exchange, aggregate_id, from_version, limit)
            .await
    }

    async fn save_snapshot(
        &self,
        exchange: &str,
        aggregate_id: &str,
        snapshot: AggregateSnapshot,
    ) -> Result<(), StorageError> {
        self.route(exchange)?
            .save_snapshot(exchange, aggregate_id, snapshot)
            .await
    }

    async fn load_snapshot(
        &self,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<Option<AggregateSnapshot>, StorageError> {
        self.route(exchange)?
            .load_snapshot(exchange, aggregate_id)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::connectors::embedded_kv::{KvDb, KvEventLog};
    use crate::storage::connectors::fs_log::conformance::{ev, run_event_log_suite};
    use crate::storage::connectors::fs_log::{FsLogConfig, FsLogStore};

    fn composite(d: &std::path::Path) -> CompositeEventLog {
        let mut b: HashMap<String, Arc<dyn EventLogStore>> = HashMap::new();
        b.insert(
            "fs_log".into(),
            Arc::new(FsLogStore::new(d.join("fs"), FsLogConfig::default()).unwrap()),
        );
        b.insert(
            "embedded_kv".into(),
            Arc::new(KvEventLog::new(KvDb::open(&d.join("kv")).unwrap())),
        );
        CompositeEventLog::new("fs_log", b)
    }

    #[tokio::test]
    async fn composite_passes_conformance_and_routes_per_exchange() {
        let d = tempfile::tempdir().unwrap();
        let c = composite(d.path());
        run_event_log_suite(&c).await;
        let kv = ExchangeStorageOptions {
            backend: "embedded_kv".into(),
            ..Default::default()
        };
        c.open_exchange("in_kv", kv).await.unwrap();
        c.open_exchange("in_fs", ExchangeStorageOptions::default())
            .await
            .unwrap();
        c.append("in_kv", vec![ev("a", 1, "k")]).await.unwrap();
        c.append("in_fs", vec![ev("a", 1, "k")]).await.unwrap();
        assert!(d.path().join("kv").join("guaramq.redb").exists());
        assert!(d.path().join("fs").join("in_fs").exists());
        assert!(!d.path().join("fs").join("in_kv").exists());
        let pg = ExchangeStorageOptions {
            backend: "postgres".into(),
            ..Default::default()
        };
        assert!(matches!(
            c.open_exchange("x", pg).await,
            Err(StorageError::Unsupported(_))
        ));
    }
}
