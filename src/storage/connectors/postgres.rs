//! **`postgres`** connector (PostgreSQL HA via `sqlx`) — Phase 2.
//!
//! Guarantees required by the specification (section 3.3):
//! 1. `VersionGuard` and idempotency as ACID constraints: partial `UNIQUE`
//!    indexes on `(exchange, aggregate_id, version)` and
//!    `(exchange, aggregate_id, message_id)`. Retries are recognized within
//!    the idempotency window like on the other connectors; reusing an
//!    aggregate-scoped id after it is rejected by that constraint.
//! 2. No concurrent `BIGSERIAL`: the `global_offset` counter is kept in memory,
//!    serialized per exchange (initialized with `COALESCE(MAX(global_offset), 0)`),
//!    and batches are inserted in order inside one transaction, so offsets
//!    become visible strictly in order without gaps.
//! 3. Leadership by lease instead of Multi-Raft: every write transaction
//!    re-validates the current `lease_epoch` (`FOR SHARE` on
//!    `leadership_leases`), so a zombie broker with an expired lease can
//!    never insert offsets or queue transitions.
//!
//! Segregated pools: a priority pool for the hot path (writes, queue state
//! and leases) and a bounded pool for historical reads/replays.

use super::log_size::{Counted, LogSizes};
use crate::core::message::MessageProperties;
use crate::core::value::{FieldValue, HeaderMap};
use crate::storage::traits::{
    AggregateQueueState, AggregateSnapshot, AppendReceipt, DlqEntry, EventLogStore,
    ExchangeStorageOptions, MessageHit, MessageKey, NewEvent, QueueRecoveredState, QueueStateChange, QueueStateStore,
    StorageError, StoredEvent, TopologySnapshot, TopologyStore,
};
use async_trait::async_trait;
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::{Postgres, Row, Transaction};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use tokio::sync::Mutex;

/// Stored bytes of an event, as TOAST left them; the payload is not read.
macro_rules! event_size {
    () => {
        "(pg_column_size(payload) + pg_column_size(properties) + pg_column_size(headers) \
          + octet_length(routing_key) + octet_length(COALESCE(aggregate_id, '')) \
          + octet_length(COALESCE(message_id, '')))"
    };
}

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS events (
    exchange_name    TEXT        NOT NULL,
    global_offset    BIGINT      NOT NULL,
    aggregate_id     TEXT,
    version          BIGINT,
    message_id       TEXT,
    routing_key      TEXT        NOT NULL,
    headers          JSONB       NOT NULL DEFAULT '{}'::jsonb,
    properties       BYTEA       NOT NULL,
    payload          BYTEA       NOT NULL,
    dead_letter_copy BOOLEAN     NOT NULL DEFAULT false,
    timestamp_ms     BIGINT      NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (exchange_name, global_offset)
);
CREATE UNIQUE INDEX IF NOT EXISTS events_version_guard
    ON events (exchange_name, aggregate_id, version)
    WHERE NOT dead_letter_copy AND aggregate_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS events_message_id
    ON events (exchange_name, aggregate_id, message_id)
    WHERE NOT dead_letter_copy AND aggregate_id IS NOT NULL AND message_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS events_lane_message_id
    ON events (exchange_name, message_id, timestamp_ms)
    WHERE NOT dead_letter_copy AND aggregate_id IS NULL AND message_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS exchanges_meta (exchange_name TEXT PRIMARY KEY);
ALTER TABLE exchanges_meta ADD COLUMN IF NOT EXISTS log_start BIGINT NOT NULL DEFAULT 1;
CREATE TABLE IF NOT EXISTS retired_versions (
    exchange_name TEXT   NOT NULL,
    aggregate_id  TEXT   NOT NULL,
    version       BIGINT NOT NULL,
    PRIMARY KEY (exchange_name, aggregate_id)
);
CREATE TABLE IF NOT EXISTS queue_cursors (
    queue_name TEXT NOT NULL, exchange_name TEXT NOT NULL, aggregate_id TEXT NOT NULL,
    last_ack_offset BIGINT NOT NULL,
    PRIMARY KEY (queue_name, exchange_name, aggregate_id)
);
CREATE TABLE IF NOT EXISTS queue_retries (
    queue_name TEXT NOT NULL, exchange_name TEXT NOT NULL, global_offset BIGINT NOT NULL,
    retry_count INT NOT NULL,
    PRIMARY KEY (queue_name, exchange_name, global_offset)
);
CREATE TABLE IF NOT EXISTS queue_state (
    queue_name   TEXT        NOT NULL,
    aggregate_id TEXT        NOT NULL,
    state        TEXT        NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (queue_name, aggregate_id)
);
CREATE TABLE IF NOT EXISTS queue_dlq (
    queue_name TEXT NOT NULL, aggregate_id TEXT NOT NULL, exchange_name TEXT NOT NULL,
    global_offset BIGINT NOT NULL, version BIGINT NOT NULL, reason TEXT NOT NULL,
    retry_count INT NOT NULL, copied BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (queue_name, exchange_name, global_offset)
);
CREATE TABLE IF NOT EXISTS queue_checkpoints (
    queue_name TEXT NOT NULL, exchange_name TEXT NOT NULL, global_offset BIGINT NOT NULL,
    PRIMARY KEY (queue_name, exchange_name)
);
CREATE TABLE IF NOT EXISTS topology (id INT PRIMARY KEY, snapshot JSONB NOT NULL);
CREATE TABLE IF NOT EXISTS aggregate_snapshots (
    exchange_name TEXT NOT NULL, aggregate_id TEXT NOT NULL, version BIGINT NOT NULL,
    content_type TEXT, payload BYTEA NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (exchange_name, aggregate_id)
);
CREATE TABLE IF NOT EXISTS leadership_leases (
    resource_key  TEXT        PRIMARY KEY,
    owner_node_id TEXT        NOT NULL,
    lease_epoch   BIGINT      NOT NULL,
    expires_at    TIMESTAMPTZ NOT NULL,
    leader_amqp   TEXT        NOT NULL DEFAULT '',
    leader_admin  TEXT        NOT NULL DEFAULT ''
);
ALTER TABLE leadership_leases ADD COLUMN IF NOT EXISTS leader_grpc TEXT NOT NULL DEFAULT '';
"#;

/// Identity of the lease that writes must hold.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fence {
    pub resource: String,
    pub node_id: String,
    pub epoch: u64,
}

#[derive(Clone, Debug)]
pub struct PostgresConfig {
    pub url: String,
    /// `db_pool_max_connections` for the hot path (writes + leases).
    pub hot_pool_max: u32,
    /// Bounded pool for replays/historical reads.
    pub replay_pool_max: u32,
}

/// Shared connection state for the three Postgres-backed stores.
#[derive(Clone)]
pub struct PgShared {
    pub hot: PgPool,
    pub replay: PgPool,
    fence: Arc<RwLock<Option<Fence>>>,
}

fn db_err(e: sqlx::Error) -> StorageError {
    if let sqlx::Error::Database(d) = &e
        && d.code().as_deref() == Some("23505")
    {
        if d.constraint() == Some("events_message_id") {
            return StorageError::MessageIdReused(
                "x-message-id already used by another event of this aggregate".into(),
            );
        }
        return StorageError::VersionConflict {
            aggregate_id: d.constraint().unwrap_or("unique").to_string(),
            expected: 0,
            current: 0,
        };
    }
    StorageError::Io(format!("postgres: {e}"))
}

impl PgShared {
    pub async fn connect(cfg: &PostgresConfig) -> Result<Self, StorageError> {
        let hot = PgPoolOptions::new()
            .max_connections(cfg.hot_pool_max.max(2))
            .acquire_timeout(std::time::Duration::from_secs(5))
            .connect(&cfg.url)
            .await
            .map_err(db_err)?;
        let replay = PgPoolOptions::new()
            .max_connections(cfg.replay_pool_max.max(1))
            .acquire_timeout(std::time::Duration::from_secs(10))
            .connect(&cfg.url)
            .await
            .map_err(db_err)?;
        // Concurrent nodes may boot together: serialize DDL with an advisory lock.
        let mut tx = hot.begin().await.map_err(db_err)?;
        sqlx::query("SELECT pg_advisory_xact_lock(7340501)")
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::raw_sql(SCHEMA)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(Self {
            hot,
            replay,
            fence: Arc::new(RwLock::new(None)),
        })
    }

    /// Sets the lease every subsequent write must hold.
    pub fn set_fence(&self, fence: Option<Fence>) {
        *self.fence.write().unwrap() = fence;
    }

    /// Fencing check inside the write transaction.
    async fn check_fence(
        &self,
        tx: &mut Transaction<'static, Postgres>,
    ) -> Result<(), StorageError> {
        let fence = self.fence.read().unwrap().clone();
        let Some(f) = fence else {
            return Ok(());
        };
        let row = sqlx::query(
            "SELECT 1 FROM leadership_leases WHERE resource_key = $1 AND owner_node_id = $2 \
             AND lease_epoch = $3 AND expires_at > now() FOR SHARE",
        )
        .bind(&f.resource)
        .bind(&f.node_id)
        .bind(f.epoch as i64)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        match row {
            Some(_) => Ok(()),
            None => Err(StorageError::NotLeader),
        }
    }
}

/// Human-readable JSON for the auditable `headers` column.
fn audit_json(v: &FieldValue) -> serde_json::Value {
    use serde_json::Value as J;
    match v {
        FieldValue::Void => J::Null,
        FieldValue::Bool(b) => J::Bool(*b),
        FieldValue::I8(n) => (*n).into(),
        FieldValue::U8(n) => (*n).into(),
        FieldValue::I16(n) => (*n).into(),
        FieldValue::U16(n) => (*n).into(),
        FieldValue::I32(n) => (*n).into(),
        FieldValue::U32(n) => (*n).into(),
        FieldValue::I64(n) => (*n).into(),
        FieldValue::F32(n) => serde_json::Number::from_f64(*n as f64)
            .map(J::Number)
            .unwrap_or(J::Null),
        FieldValue::F64(n) => serde_json::Number::from_f64(*n)
            .map(J::Number)
            .unwrap_or(J::Null),
        FieldValue::Decimal { scale, value } => J::String(format!("{value}e-{scale}")),
        FieldValue::LongStr(_) | FieldValue::Bytes(_) => v
            .as_string()
            .map(J::String)
            .unwrap_or_else(|| J::String(format!("{v:?}"))),
        FieldValue::Timestamp(t) => (*t).into(),
        FieldValue::Table(t) => audit_headers(t),
        FieldValue::Array(a) => J::Array(a.iter().map(audit_json).collect()),
    }
}

fn audit_headers(h: &HeaderMap) -> serde_json::Value {
    serde_json::Value::Object(h.iter().map(|(k, v)| (k.clone(), audit_json(v))).collect())
}

/// `EventLogStore` over the `events` table.
pub struct PostgresEventLog {
    db: PgShared,
    /// exchange -> next global_offset (`None` = must reload from the DB).
    counters: Mutex<HashMap<String, Option<u64>>>,
    sizes: LogSizes,
}

impl PostgresEventLog {
    pub fn new(db: PgShared) -> Self {
        Self {
            db,
            counters: Mutex::new(HashMap::new()),
            sizes: Default::default(),
        }
    }

    async fn max_offset(&self, exchange: &str) -> Result<u64, StorageError> {
        let row = sqlx::query(
            "SELECT GREATEST(COALESCE((SELECT MAX(global_offset) FROM events WHERE exchange_name = $1), 0), \
             COALESCE((SELECT log_start - 1 FROM exchanges_meta WHERE exchange_name = $1), 0)) AS m",
        )
        .bind(exchange)
        .fetch_one(&self.db.hot)
        .await
        .map_err(db_err)?;
        Ok(row.try_get::<i64, _>("m").map_err(db_err)? as u64)
    }
}

fn row_to_event(r: &sqlx::postgres::PgRow) -> Result<StoredEvent, StorageError> {
    let props: Vec<u8> = r.try_get("properties").map_err(db_err)?;
    let properties: MessageProperties =
        postcard::from_bytes(&props).map_err(|e| StorageError::Codec(e.to_string()))?;
    Ok(StoredEvent {
        global_offset: r.try_get::<i64, _>("global_offset").map_err(db_err)? as u64,
        timestamp_ms: r.try_get::<i64, _>("timestamp_ms").map_err(db_err)? as u64,
        aggregate_id: r.try_get("aggregate_id").map_err(db_err)?,
        version: r
            .try_get::<Option<i64>, _>("version")
            .map_err(db_err)?
            .map(|v| v as u64),
        message_id: r.try_get("message_id").map_err(db_err)?,
        routing_key: r.try_get("routing_key").map_err(db_err)?,
        properties,
        payload: r.try_get::<Vec<u8>, _>("payload").map_err(db_err)?.into(),
        dead_letter_copy: r.try_get("dead_letter_copy").map_err(db_err)?,
    })
}

#[async_trait]
impl EventLogStore for PostgresEventLog {
    async fn open_exchange(
        &self,
        exchange: &str,
        _options: ExchangeStorageOptions,
    ) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO exchanges_meta (exchange_name) VALUES ($1) ON CONFLICT DO NOTHING",
        )
        .bind(exchange)
        .execute(&self.db.hot)
        .await
        .map_err(db_err)?;
        self.counters
            .lock()
            .await
            .insert(exchange.to_string(), None);
        self.sizes.forget(exchange);
        Ok(())
    }

    async fn configure(
        &self,
        exchange: &str,
        _options: ExchangeStorageOptions,
    ) -> Result<(), StorageError> {
        // Compression is left to TOAST; segment size does not apply.
        if self.counters.lock().await.contains_key(exchange) {
            Ok(())
        } else {
            Err(StorageError::ExchangeNotFound(exchange.into()))
        }
    }

    async fn delete_exchange(&self, exchange: &str) -> Result<(), StorageError> {
        let mut counters = self.counters.lock().await;
        let mut tx = self.db.hot.begin().await.map_err(db_err)?;
        self.db.check_fence(&mut tx).await?;
        sqlx::query("DELETE FROM events WHERE exchange_name = $1")
            .bind(exchange)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query("DELETE FROM aggregate_snapshots WHERE exchange_name = $1")
            .bind(exchange)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query("DELETE FROM retired_versions WHERE exchange_name = $1")
            .bind(exchange)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query("DELETE FROM exchanges_meta WHERE exchange_name = $1")
            .bind(exchange)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        counters.remove(exchange);
        self.sizes.forget(exchange);
        Ok(())
    }

    async fn append(
        &self,
        exchange: &str,
        batch: Vec<NewEvent>,
    ) -> Result<Vec<AppendReceipt>, StorageError> {
        if batch.is_empty() {
            return Ok(vec![]);
        }
        // Serialized per exchange: one writer, offsets allocated in memory.
        let mut counters = self.counters.lock().await;
        let slot = counters
            .get_mut(exchange)
            .ok_or_else(|| StorageError::ExchangeNotFound(exchange.into()))?;
        let next = match *slot {
            Some(n) => n,
            None => self.max_offset(exchange).await? + 1,
        };
        // Any failure below invalidates the counter (commit outcome unknown).
        *slot = None;
        let mut tx = self.db.hot.begin().await.map_err(db_err)?;
        self.db.check_fence(&mut tx).await?;
        let mut overlay: HashMap<&str, u64> = HashMap::new();
        for e in &batch {
            if e.dead_letter_copy {
                continue;
            }
            if let (Some(a), Some(v)) = (&e.aggregate_id, e.version) {
                let cur = match overlay.get(a.as_str()) {
                    Some(c) => *c,
                    None => {
                        let r = sqlx::query(
                            "SELECT GREATEST(COALESCE((SELECT MAX(version) FROM events \
                               WHERE exchange_name = $1 AND aggregate_id = $2 AND NOT dead_letter_copy), 0), \
                             COALESCE((SELECT version FROM retired_versions \
                               WHERE exchange_name = $1 AND aggregate_id = $2), 0)) AS v",
                        )
                        .bind(exchange)
                        .bind(a)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(db_err)?;
                        r.try_get::<i64, _>("v").map_err(db_err)? as u64
                    }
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
        for (i, e) in batch.iter().enumerate() {
            let props = postcard::to_stdvec(&e.properties)
                .map_err(|e| StorageError::Codec(e.to_string()))?;
            sqlx::query(
                "INSERT INTO events (exchange_name, global_offset, aggregate_id, version, message_id, \
                 routing_key, headers, properties, payload, dead_letter_copy, timestamp_ms) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            )
            .bind(exchange)
            .bind((next + i as u64) as i64)
            .bind(&e.aggregate_id)
            .bind(e.version.map(|v| v as i64))
            .bind(&e.message_id)
            .bind(&e.routing_key)
            .bind(sqlx::types::Json(audit_headers(&e.properties.headers)))
            .bind(props)
            .bind(e.payload.as_ref())
            .bind(e.dead_letter_copy)
            .bind(e.timestamp_ms as i64)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;
        *slot = Some(next + batch.len() as u64);
        Ok((0..batch.len() as u64)
            .map(|i| AppendReceipt {
                global_offset: next + i,
            })
            .collect())
    }

    async fn read_from(
        &self,
        exchange: &str,
        from_offset: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError> {
        if !self.counters.lock().await.contains_key(exchange) {
            return Err(StorageError::ExchangeNotFound(exchange.into()));
        }
        let rows = sqlx::query(
            "SELECT global_offset, timestamp_ms, aggregate_id, version, message_id, routing_key, \
             properties, payload, dead_letter_copy FROM events \
             WHERE exchange_name = $1 AND global_offset >= $2 ORDER BY global_offset LIMIT $3",
        )
        .bind(exchange)
        .bind(from_offset.max(1) as i64)
        .bind(limit as i64)
        .fetch_all(&self.db.replay)
        .await
        .map_err(db_err)?;
        rows.iter().map(row_to_event).collect()
    }

    async fn latest_version(
        &self,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<Option<u64>, StorageError> {
        let r = sqlx::query(
            "SELECT NULLIF(GREATEST(COALESCE((SELECT MAX(version) FROM events \
               WHERE exchange_name = $1 AND aggregate_id = $2 AND NOT dead_letter_copy), 0), \
             COALESCE((SELECT version FROM retired_versions WHERE exchange_name = $1 AND aggregate_id = $2), 0)), 0) AS v",
        )
        .bind(exchange)
        .bind(aggregate_id)
        .fetch_one(&self.db.hot)
        .await
        .map_err(db_err)?;
        Ok(r.try_get::<Option<i64>, _>("v")
            .map_err(db_err)?
            .map(|v| v as u64))
    }

    async fn truncate_before(&self, exchange: &str, before: u64) -> Result<u64, StorageError> {
        // Serialized with appends (same per-exchange writer lock).
        let counters = self.counters.lock().await;
        if !counters.contains_key(exchange) {
            return Err(StorageError::ExchangeNotFound(exchange.into()));
        }
        let mut tx = self.db.hot.begin().await.map_err(db_err)?;
        self.db.check_fence(&mut tx).await?;
        sqlx::query(
            "INSERT INTO retired_versions (exchange_name, aggregate_id, version) \
             SELECT exchange_name, aggregate_id, MAX(version) FROM events \
             WHERE exchange_name = $1 AND global_offset < $2 AND aggregate_id IS NOT NULL \
               AND version IS NOT NULL AND NOT dead_letter_copy \
             GROUP BY exchange_name, aggregate_id \
             ON CONFLICT (exchange_name, aggregate_id) \
             DO UPDATE SET version = GREATEST(retired_versions.version, EXCLUDED.version)",
        )
        .bind(exchange)
        .bind(before as i64)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let gone = sqlx::query(concat!(
            "WITH gone AS (DELETE FROM events WHERE exchange_name = $1 AND global_offset < $2 \
             RETURNING global_offset, ",
            event_size!(),
            " AS size) SELECT MIN(global_offset) AS first, COALESCE(SUM(size), 0)::bigint AS bytes FROM gone",
        ))
        .bind(exchange)
        .bind(before as i64)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let row = sqlx::query(
            "UPDATE exchanges_meta SET log_start = GREATEST(log_start, $2) \
             WHERE exchange_name = $1 RETURNING log_start",
        )
        .bind(exchange)
        .bind(before as i64)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let start = row.try_get::<i64, _>("log_start").map_err(db_err)? as u64;
        tx.commit().await.map_err(db_err)?;
        if let Some(first) = gone.try_get::<Option<i64>, _>("first").map_err(db_err)? {
            let bytes = gone.try_get::<i64, _>("bytes").map_err(db_err)? as u64;
            self.sizes.deleted(exchange, first as u64, start, bytes);
        }
        drop(counters);
        Ok(start)
    }

    async fn first_within_size(&self, exchange: &str, max: u64, until: u64) -> Result<u64, StorageError> {
        let start = self.log_start(exchange).await?;
        let head = self.max_offset(exchange).await?;
        let (mut counted, token) = self.sizes.resume(exchange, start, head);
        let row = sqlx::query(concat!(
            "SELECT COALESCE(SUM(",
            event_size!(),
            "), 0)::bigint AS bytes FROM events \
             WHERE exchange_name = $1 AND global_offset > $2 AND global_offset <= $3",
        ))
        .bind(exchange)
        .bind(counted.upto as i64)
        .bind(head as i64)
        .fetch_one(&self.db.replay)
        .await
        .map_err(db_err)?;
        let new = row.try_get::<i64, _>("bytes").map_err(db_err)? as u64;
        counted = Counted { from: start, upto: head, bytes: counted.bytes + new };
        self.sizes.save(exchange, counted, token);
        let until = until.min(head).max(start);
        if counted.bytes <= max || until == start {
            return Ok(start);
        }
        // Follows the primary key and stops at the first event that is enough.
        let row = sqlx::query(concat!(
            "SELECT global_offset FROM (SELECT global_offset, SUM(",
            event_size!(),
            ") OVER (ORDER BY global_offset ROWS UNBOUNDED PRECEDING) AS gone FROM events \
             WHERE exchange_name = $1 AND global_offset >= $2 AND global_offset < $3) t \
             WHERE gone >= $4 ORDER BY global_offset LIMIT 1",
        ))
        .bind(exchange)
        .bind(start as i64)
        .bind(until as i64)
        .bind((counted.bytes - max) as i64)
        .fetch_optional(&self.db.replay)
        .await
        .map_err(db_err)?;
        match row {
            Some(r) => Ok(r.try_get::<i64, _>("global_offset").map_err(db_err)? as u64 + 1),
            None => Ok(until),
        }
    }

    /// Drops every event and restarts the log at `start` (restore of a
    /// backup taken after retention, Raft catch-up). Versions of the dropped
    /// events move to `retired_versions`.
    async fn reset_log(&self, exchange: &str, start: u64) -> Result<(), StorageError> {
        let mut counters = self.counters.lock().await;
        let slot = counters
            .get_mut(exchange)
            .ok_or_else(|| StorageError::ExchangeNotFound(exchange.into()))?;
        *slot = None;
        let mut tx = self.db.hot.begin().await.map_err(db_err)?;
        self.db.check_fence(&mut tx).await?;
        sqlx::query(
            "INSERT INTO retired_versions (exchange_name, aggregate_id, version) \
             SELECT exchange_name, aggregate_id, MAX(version) FROM events \
             WHERE exchange_name = $1 AND aggregate_id IS NOT NULL \
               AND version IS NOT NULL AND NOT dead_letter_copy \
             GROUP BY exchange_name, aggregate_id \
             ON CONFLICT (exchange_name, aggregate_id) \
             DO UPDATE SET version = GREATEST(retired_versions.version, EXCLUDED.version)",
        )
        .bind(exchange)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query("DELETE FROM events WHERE exchange_name = $1")
            .bind(exchange)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query("UPDATE exchanges_meta SET log_start = $2 WHERE exchange_name = $1")
            .bind(exchange)
            .bind(start as i64)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        *slot = Some(start);
        self.sizes.forget(exchange);
        Ok(())
    }

    async fn retired_versions(&self, exchange: &str) -> Result<Vec<(String, u64)>, StorageError> {
        let rows = sqlx::query("SELECT aggregate_id, version FROM retired_versions WHERE exchange_name = $1 ORDER BY aggregate_id")
            .bind(exchange)
            .fetch_all(&self.db.hot)
            .await
            .map_err(db_err)?;
        rows.iter()
            .map(|r| {
                Ok((
                    r.try_get::<String, _>("aggregate_id").map_err(db_err)?,
                    r.try_get::<i64, _>("version").map_err(db_err)? as u64,
                ))
            })
            .collect()
    }

    async fn seed_versions(&self, exchange: &str, versions: &[(String, u64)]) -> Result<(), StorageError> {
        if versions.is_empty() {
            return Ok(());
        }
        let counters = self.counters.lock().await;
        if !counters.contains_key(exchange) {
            return Err(StorageError::ExchangeNotFound(exchange.into()));
        }
        let (aggs, vers): (Vec<String>, Vec<i64>) = versions.iter().map(|(a, v)| (a.clone(), *v as i64)).unzip();
        let mut tx = self.db.hot.begin().await.map_err(db_err)?;
        self.db.check_fence(&mut tx).await?;
        sqlx::query(
            "INSERT INTO retired_versions (exchange_name, aggregate_id, version) \
             SELECT $1, a, v FROM UNNEST($2::text[], $3::bigint[]) AS t(a, v) \
             ON CONFLICT (exchange_name, aggregate_id) \
             DO UPDATE SET version = GREATEST(retired_versions.version, EXCLUDED.version)",
        )
        .bind(exchange)
        .bind(&aggs)
        .bind(&vers)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        drop(counters);
        Ok(())
    }

    async fn log_start(&self, exchange: &str) -> Result<u64, StorageError> {
        let row = sqlx::query("SELECT log_start FROM exchanges_meta WHERE exchange_name = $1")
            .bind(exchange)
            .fetch_optional(&self.db.hot)
            .await
            .map_err(db_err)?
            .ok_or_else(|| StorageError::ExchangeNotFound(exchange.into()))?;
        Ok(row.try_get::<i64, _>("log_start").map_err(db_err)? as u64)
    }

    async fn find_message_ids(
        &self,
        exchange: &str,
        keys: &[MessageKey],
        window_ms: u64,
    ) -> Result<Vec<Option<MessageHit>>, StorageError> {
        let mut out = vec![None; keys.len()];
        if window_ms == 0 {
            return Ok(out);
        }
        let cutoff = crate::storage::traits::now_ms().saturating_sub(window_ms) as i64;
        let (mut agg_i, mut aggs, mut agg_mids) = (Vec::new(), Vec::new(), Vec::new());
        let (mut lane_i, mut lane_mids) = (Vec::new(), Vec::new());
        for (i, k) in keys.iter().enumerate() {
            match &k.aggregate_id {
                Some(a) => {
                    agg_i.push(i as i64);
                    aggs.push(a.clone());
                    agg_mids.push(k.message_id.clone());
                }
                None => {
                    lane_i.push(i as i64);
                    lane_mids.push(k.message_id.clone());
                }
            }
        }
        let mut fill = |rows: Vec<sqlx::postgres::PgRow>| -> Result<(), StorageError> {
            for r in rows {
                let i: i64 = r.try_get("i").map_err(db_err)?;
                out[i as usize] = Some(MessageHit {
                    global_offset: r.try_get::<i64, _>("global_offset").map_err(db_err)? as u64,
                    version: r
                        .try_get::<Option<i64>, _>("version")
                        .map_err(db_err)?
                        .map(|v| v as u64),
                    timestamp_ms: r.try_get::<i64, _>("timestamp_ms").map_err(db_err)? as u64,
                });
            }
            Ok(())
        };
        if !agg_i.is_empty() {
            let rows = sqlx::query(
                "SELECT k.i, e.global_offset, e.version, e.timestamp_ms
                 FROM UNNEST($2::bigint[], $3::text[], $4::text[]) AS k(i, agg, mid)
                 JOIN events e
                   ON e.exchange_name = $1 AND e.aggregate_id = k.agg
                  AND e.message_id = k.mid AND NOT e.dead_letter_copy
                  AND e.timestamp_ms > $5",
            )
            .bind(exchange)
            .bind(&agg_i)
            .bind(&aggs)
            .bind(&agg_mids)
            .bind(cutoff)
            .fetch_all(&self.db.hot)
            .await
            .map_err(db_err)?;
            fill(rows)?;
        }
        if !lane_i.is_empty() {
            let rows = sqlx::query(
                "SELECT k.i, e.global_offset, e.version, e.timestamp_ms
                 FROM UNNEST($2::bigint[], $3::text[]) AS k(i, mid)
                 JOIN LATERAL (
                   SELECT global_offset, version, timestamp_ms FROM events
                   WHERE exchange_name = $1 AND aggregate_id IS NULL AND message_id = k.mid
                     AND NOT dead_letter_copy AND timestamp_ms > $4
                   ORDER BY global_offset DESC LIMIT 1
                 ) e ON true",
            )
            .bind(exchange)
            .bind(&lane_i)
            .bind(&lane_mids)
            .bind(cutoff)
            .fetch_all(&self.db.hot)
            .await
            .map_err(db_err)?;
            fill(rows)?;
        }
        Ok(out)
    }

    async fn read_aggregate(
        &self,
        exchange: &str,
        aggregate_id: &str,
        from_version: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError> {
        let rows = sqlx::query(
            "SELECT global_offset, timestamp_ms, aggregate_id, version, message_id, routing_key, \
             properties, payload, dead_letter_copy FROM events \
             WHERE exchange_name = $1 AND aggregate_id = $2 AND version >= $3 AND NOT dead_letter_copy \
             ORDER BY version LIMIT $4",
        )
        .bind(exchange)
        .bind(aggregate_id)
        .bind(from_version as i64)
        .bind(limit as i64)
        .fetch_all(&self.db.replay)
        .await
        .map_err(db_err)?;
        rows.iter().map(row_to_event).collect()
    }

    async fn save_snapshot(
        &self,
        exchange: &str,
        aggregate_id: &str,
        snapshot: AggregateSnapshot,
    ) -> Result<(), StorageError> {
        let mut tx = self.db.hot.begin().await.map_err(db_err)?;
        self.db.check_fence(&mut tx).await?;
        sqlx::query(
            "INSERT INTO aggregate_snapshots (exchange_name, aggregate_id, version, content_type, payload) \
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT (exchange_name, aggregate_id) DO UPDATE SET \
             version = EXCLUDED.version, content_type = EXCLUDED.content_type, payload = EXCLUDED.payload, created_at = now()",
        )
        .bind(exchange)
        .bind(aggregate_id)
        .bind(snapshot.version as i64)
        .bind(&snapshot.content_type)
        .bind(&snapshot.payload)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)
    }

    async fn load_snapshot(
        &self,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<Option<AggregateSnapshot>, StorageError> {
        let row = sqlx::query(
            "SELECT version, content_type, payload FROM aggregate_snapshots WHERE exchange_name = $1 AND aggregate_id = $2",
        )
        .bind(exchange)
        .bind(aggregate_id)
        .fetch_optional(&self.db.hot)
        .await
        .map_err(db_err)?;
        match row {
            None => Ok(None),
            Some(r) => Ok(Some(AggregateSnapshot {
                version: r.try_get::<i64, _>("version").map_err(db_err)? as u64,
                content_type: r.try_get("content_type").map_err(db_err)?,
                payload: r.try_get("payload").map_err(db_err)?,
            })),
        }
    }

    async fn latest_global_offset(&self, exchange: &str) -> Result<u64, StorageError> {
        if !self.counters.lock().await.contains_key(exchange) {
            return Err(StorageError::ExchangeNotFound(exchange.into()));
        }
        self.max_offset(exchange).await
    }
}

/// `QueueStateStore` over the `queue_*` tables (auditable via SQL).
pub struct PostgresQueueState {
    db: PgShared,
}

impl PostgresQueueState {
    pub fn new(db: PgShared) -> Self {
        Self { db }
    }
}

fn state_str(s: AggregateQueueState) -> &'static str {
    match s {
        AggregateQueueState::Active => "Active",
        AggregateQueueState::Quarantined => "Quarantined",
        AggregateQueueState::DrainingDLQ => "DrainingDLQ",
    }
}

#[async_trait]
impl QueueStateStore for PostgresQueueState {
    async fn apply(&self, queue: &str, changes: Vec<QueueStateChange>) -> Result<(), StorageError> {
        if changes.is_empty() {
            return Ok(());
        }
        let mut tx = self.db.hot.begin().await.map_err(db_err)?;
        self.db.check_fence(&mut tx).await?;
        for c in &changes {
            let q = match c {
                QueueStateChange::Ack { exchange, aggregate_id, offset } => {
                    sqlx::query(
                        "INSERT INTO queue_cursors VALUES ($1, $2, $3, $4) ON CONFLICT (queue_name, exchange_name, aggregate_id) \
                         DO UPDATE SET last_ack_offset = GREATEST(queue_cursors.last_ack_offset, EXCLUDED.last_ack_offset)",
                    )
                    .bind(queue)
                    .bind(exchange)
                    .bind(aggregate_id)
                    .bind(*offset as i64)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    sqlx::query("DELETE FROM queue_retries WHERE queue_name = $1 AND exchange_name = $2 AND global_offset = $3")
                        .bind(queue)
                        .bind(exchange)
                        .bind(*offset as i64)
                }
                QueueStateChange::Retry { exchange, offset, count } if *count == 0 => {
                    sqlx::query("DELETE FROM queue_retries WHERE queue_name = $1 AND exchange_name = $2 AND global_offset = $3")
                        .bind(queue)
                        .bind(exchange)
                        .bind(*offset as i64)
                }
                QueueStateChange::Retry { exchange, offset, count } => sqlx::query(
                    "INSERT INTO queue_retries VALUES ($1, $2, $3, $4) ON CONFLICT (queue_name, exchange_name, global_offset) \
                     DO UPDATE SET retry_count = EXCLUDED.retry_count",
                )
                .bind(queue)
                .bind(exchange)
                .bind(*offset as i64)
                .bind(*count as i32),
                QueueStateChange::AggregateState { aggregate_id, state: AggregateQueueState::Active } => {
                    sqlx::query("DELETE FROM queue_state WHERE queue_name = $1 AND aggregate_id = $2")
                        .bind(queue)
                        .bind(aggregate_id)
                }
                QueueStateChange::AggregateState { aggregate_id, state } => sqlx::query(
                    "INSERT INTO queue_state (queue_name, aggregate_id, state) VALUES ($1, $2, $3) \
                     ON CONFLICT (queue_name, aggregate_id) DO UPDATE SET state = EXCLUDED.state, updated_at = now()",
                )
                .bind(queue)
                .bind(aggregate_id)
                .bind(state_str(*state)),
                QueueStateChange::DeadLettered { aggregate_id, exchange, offset, version, reason, retry_count } => {
                    sqlx::query("DELETE FROM queue_retries WHERE queue_name = $1 AND exchange_name = $2 AND global_offset = $3")
                        .bind(queue)
                        .bind(exchange)
                        .bind(*offset as i64)
                        .execute(&mut *tx)
                        .await
                        .map_err(db_err)?;
                    sqlx::query(
                        "INSERT INTO queue_dlq VALUES ($1, $2, $3, $4, $5, $6, $7, false) \
                         ON CONFLICT (queue_name, exchange_name, global_offset) DO UPDATE SET \
                         reason = EXCLUDED.reason, retry_count = EXCLUDED.retry_count, copied = false",
                    )
                    .bind(queue)
                    .bind(aggregate_id)
                    .bind(exchange)
                    .bind(*offset as i64)
                    .bind(*version as i64)
                    .bind(reason)
                    .bind(*retry_count as i32)
                }
                QueueStateChange::DeadLetterCopied { exchange, offset } => {
                    sqlx::query("UPDATE queue_dlq SET copied = true WHERE queue_name = $1 AND exchange_name = $2 AND global_offset = $3")
                        .bind(queue)
                        .bind(exchange)
                        .bind(*offset as i64)
                }
                QueueStateChange::DlqEntryDone { aggregate_id, exchange, offset } => sqlx::query(
                    "DELETE FROM queue_dlq WHERE queue_name = $1 AND aggregate_id = $2 AND exchange_name = $3 AND global_offset = $4",
                )
                .bind(queue)
                .bind(aggregate_id)
                .bind(exchange)
                .bind(*offset as i64),
                QueueStateChange::Checkpoint { exchange, offset } => {
                    sqlx::query(
                        "INSERT INTO queue_checkpoints VALUES ($1, $2, $3) ON CONFLICT (queue_name, exchange_name) \
                         DO UPDATE SET global_offset = GREATEST(queue_checkpoints.global_offset, EXCLUDED.global_offset)",
                    )
                    .bind(queue)
                    .bind(exchange)
                    .bind(*offset as i64)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    // Cursors below the checkpoint are never needed again
                    // (see `prune_cursors`).
                    sqlx::query(
                        "DELETE FROM queue_cursors WHERE queue_name = $1 AND exchange_name = $2 \
                         AND last_ack_offset < \
                         (SELECT global_offset FROM queue_checkpoints WHERE queue_name = $1 AND exchange_name = $2)",
                    )
                    .bind(queue)
                    .bind(exchange)
                }
            };
            q.execute(&mut *tx).await.map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)
    }

    async fn load_recovered_state(&self, queue: &str) -> Result<QueueRecoveredState, StorageError> {
        let pool = &self.db.hot;
        let mut st = QueueRecoveredState::default();
        // Cursors below the checkpoint are not needed (rows written before
        // every checkpoint pruned them stay until the next one).
        for r in sqlx::query(
            "SELECT c.exchange_name, c.aggregate_id, c.last_ack_offset FROM queue_cursors c \
             LEFT JOIN queue_checkpoints k ON k.queue_name = c.queue_name AND k.exchange_name = c.exchange_name \
             WHERE c.queue_name = $1 AND c.last_ack_offset >= COALESCE(k.global_offset, 0)",
        )
            .bind(queue)
            .fetch_all(pool)
            .await
            .map_err(db_err)?
        {
            st.ack_cursors.insert(
                (r.try_get("exchange_name").map_err(db_err)?, r.try_get("aggregate_id").map_err(db_err)?),
                r.try_get::<i64, _>("last_ack_offset").map_err(db_err)? as u64,
            );
        }
        for r in sqlx::query("SELECT exchange_name, global_offset, retry_count FROM queue_retries WHERE queue_name = $1")
            .bind(queue)
            .fetch_all(pool)
            .await
            .map_err(db_err)?
        {
            st.retries.insert(
                (
                    r.try_get("exchange_name").map_err(db_err)?,
                    r.try_get::<i64, _>("global_offset").map_err(db_err)? as u64,
                ),
                r.try_get::<i32, _>("retry_count").map_err(db_err)? as u32,
            );
        }
        for r in sqlx::query("SELECT aggregate_id, state FROM queue_state WHERE queue_name = $1")
            .bind(queue)
            .fetch_all(pool)
            .await
            .map_err(db_err)?
        {
            let s: String = r.try_get("state").map_err(db_err)?;
            let state = match s.as_str() {
                "Quarantined" => AggregateQueueState::Quarantined,
                "DrainingDLQ" => AggregateQueueState::DrainingDLQ,
                _ => continue,
            };
            st.aggregate_states
                .insert(r.try_get("aggregate_id").map_err(db_err)?, state);
        }
        for r in sqlx::query(
            "SELECT aggregate_id, exchange_name, global_offset, version, reason, retry_count, copied \
             FROM queue_dlq WHERE queue_name = $1 ORDER BY version, global_offset",
        )
        .bind(queue)
        .fetch_all(pool)
        .await
        .map_err(db_err)?
        {
            let agg: String = r.try_get("aggregate_id").map_err(db_err)?;
            st.dlq_entries.entry(agg).or_default().push(DlqEntry {
                exchange: r.try_get("exchange_name").map_err(db_err)?,
                offset: r.try_get::<i64, _>("global_offset").map_err(db_err)? as u64,
                version: r.try_get::<i64, _>("version").map_err(db_err)? as u64,
                reason: r.try_get("reason").map_err(db_err)?,
                retry_count: r.try_get::<i32, _>("retry_count").map_err(db_err)? as u32,
                copied: r.try_get("copied").map_err(db_err)?,
            });
        }
        for r in sqlx::query(
            "SELECT exchange_name, global_offset FROM queue_checkpoints WHERE queue_name = $1",
        )
        .bind(queue)
        .fetch_all(pool)
        .await
        .map_err(db_err)?
        {
            st.checkpoints.insert(
                r.try_get("exchange_name").map_err(db_err)?,
                r.try_get::<i64, _>("global_offset").map_err(db_err)? as u64,
            );
        }
        Ok(st)
    }

    async fn delete_queue(&self, queue: &str) -> Result<(), StorageError> {
        let mut tx = self.db.hot.begin().await.map_err(db_err)?;
        self.db.check_fence(&mut tx).await?;
        for table in [
            "queue_cursors",
            "queue_retries",
            "queue_state",
            "queue_dlq",
            "queue_checkpoints",
        ] {
            let sql = sqlx::AssertSqlSafe(format!("DELETE FROM {table} WHERE queue_name = $1"));
            sqlx::query(sql)
                .bind(queue)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)
    }
}

/// `TopologyStore` over the `topology` table (local equivalent of "Group 0").
pub struct PostgresTopology {
    db: PgShared,
}

impl PostgresTopology {
    pub fn new(db: PgShared) -> Self {
        Self { db }
    }
}

#[async_trait]
impl TopologyStore for PostgresTopology {
    async fn load(&self) -> Result<TopologySnapshot, StorageError> {
        let row = sqlx::query("SELECT snapshot FROM topology WHERE id = 1")
            .fetch_optional(&self.db.hot)
            .await
            .map_err(db_err)?;
        match row {
            None => Ok(TopologySnapshot::default()),
            Some(r) => {
                let v: sqlx::types::Json<serde_json::Value> =
                    r.try_get("snapshot").map_err(db_err)?;
                serde_json::from_value(v.0).map_err(|e| StorageError::Codec(e.to_string()))
            }
        }
    }

    async fn save(&self, snapshot: &TopologySnapshot) -> Result<(), StorageError> {
        let v = serde_json::to_value(snapshot).map_err(|e| StorageError::Codec(e.to_string()))?;
        let mut tx = self.db.hot.begin().await.map_err(db_err)?;
        self.db.check_fence(&mut tx).await?;
        sqlx::query("INSERT INTO topology (id, snapshot) VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET snapshot = EXCLUDED.snapshot")
            .bind(sqlx::types::Json(v))
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)
    }
}

/// Conformance suite and Postgres-specific tests. They run only when
/// `GUARAMQ_TEST_PG_URL` points to a disposable database.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::connectors::fs_log::conformance::{ev, run_event_log_suite};

    async fn fresh() -> Option<PgShared> {
        let base = std::env::var("GUARAMQ_TEST_PG_URL").ok()?;
        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&base)
            .await
            .ok()?;
        let name = format!(
            "gmq_unit_{}",
            std::process::id() as u64 * 1000 + rand_suffix()
        );
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&admin)
            .await
            .ok()?;
        let url = format!("{}/{}", base.rsplit_once('/').unwrap().0, name);
        PgShared::connect(&PostgresConfig {
            url,
            hot_pool_max: 4,
            replay_pool_max: 2,
        })
        .await
        .ok()
    }

    fn rand_suffix() -> u64 {
        use std::sync::atomic::{AtomicU64, Ordering};
        static N: AtomicU64 = AtomicU64::new(0);
        N.fetch_add(1, Ordering::Relaxed)
    }

    #[tokio::test]
    async fn postgres_passes_conformance_suite() {
        let Some(db) = fresh().await else {
            eprintln!("GUARAMQ_TEST_PG_URL not set: skipping");
            return;
        };
        run_event_log_suite(&PostgresEventLog::new(db)).await;
    }

    #[tokio::test]
    async fn no_offset_gaps_under_concurrency() {
        let Some(db) = fresh().await else { return };
        let log = Arc::new(PostgresEventLog::new(db));
        log.open_exchange("c", Default::default()).await.unwrap();
        let mut tasks = vec![];
        for t in 0..8 {
            let log = log.clone();
            tasks.push(tokio::spawn(async move {
                for v in 1..=25 {
                    log.append("c", vec![ev(&format!("agg{t}"), v, "k")])
                        .await
                        .unwrap();
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let all = log.read_from("c", 0, 1000).await.unwrap();
        let offsets: Vec<u64> = all.iter().map(|e| e.global_offset).collect();
        assert_eq!(offsets, (1..=200).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn fence_blocks_writes_without_lease() {
        let Some(db) = fresh().await else { return };
        let log = PostgresEventLog::new(db.clone());
        log.open_exchange("f", Default::default()).await.unwrap();
        db.set_fence(Some(Fence {
            resource: "cluster".into(),
            node_id: "n1".into(),
            epoch: 7,
        }));
        assert_eq!(
            log.append("f", vec![ev("a", 1, "k")]).await,
            Err(StorageError::NotLeader)
        );
        sqlx::query("INSERT INTO leadership_leases VALUES ('cluster', 'n1', 7, now() + interval '10 seconds', '', '')")
            .execute(&db.hot)
            .await
            .unwrap();
        log.append("f", vec![ev("a", 1, "k")]).await.unwrap();
        // A newer epoch (another node took over) fences the old one.
        sqlx::query("UPDATE leadership_leases SET lease_epoch = 8, owner_node_id = 'n2'")
            .execute(&db.hot)
            .await
            .unwrap();
        assert_eq!(
            log.append("f", vec![ev("a", 2, "k")]).await,
            Err(StorageError::NotLeader)
        );
        let qs = PostgresQueueState::new(db.clone());
        assert_eq!(
            qs.commit_ack("q", "f", 1, "a").await,
            Err(StorageError::NotLeader)
        );
    }

    #[tokio::test]
    async fn queue_state_roundtrip() {
        let Some(db) = fresh().await else { return };
        let qs = PostgresQueueState::new(db);
        qs.apply(
            "q",
            vec![
                QueueStateChange::Ack {
                    exchange: "e".into(),
                    aggregate_id: "a".into(),
                    offset: 5,
                },
                QueueStateChange::Ack {
                    exchange: "e".into(),
                    aggregate_id: "a".into(),
                    offset: 3,
                },
                QueueStateChange::Retry {
                    exchange: "e".into(),
                    offset: 9,
                    count: 2,
                },
                QueueStateChange::AggregateState {
                    aggregate_id: "b".into(),
                    state: AggregateQueueState::Quarantined,
                },
                QueueStateChange::DeadLettered {
                    aggregate_id: "b".into(),
                    exchange: "e".into(),
                    offset: 7,
                    version: 1,
                    reason: "rejected_no_requeue".into(),
                    retry_count: 0,
                },
                QueueStateChange::DeadLetterCopied {
                    exchange: "e".into(),
                    offset: 7,
                },
                QueueStateChange::Ack {
                    exchange: "e".into(),
                    aggregate_id: format!("{}e:4", crate::queue::LANE_PREFIX),
                    offset: 4,
                },
                QueueStateChange::Ack {
                    exchange: "e".into(),
                    aggregate_id: "z".into(),
                    offset: 8,
                },
                QueueStateChange::Checkpoint {
                    exchange: "e".into(),
                    offset: 6,
                },
            ],
        )
        .await
        .unwrap();
        let st = qs.load_recovered_state("q").await.unwrap();
        assert_eq!(
            st.ack_cursors.len(),
            1,
            "cursors below the checkpoint (aggregate and lane) are pruned"
        );
        assert_eq!(st.ack_cursors[&("e".to_string(), "z".to_string())], 8);
        assert_eq!(st.retries[&("e".to_string(), 9)], 2);
        assert_eq!(st.aggregate_states["b"], AggregateQueueState::Quarantined);
        assert!(st.dlq_entries["b"][0].copied);
        assert_eq!(st.checkpoints["e"], 6);
        qs.delete_queue("q").await.unwrap();
        assert_eq!(
            qs.load_recovered_state("q").await.unwrap(),
            QueueRecoveredState::default()
        );
    }
}
