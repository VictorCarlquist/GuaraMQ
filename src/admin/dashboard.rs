//! Admin dashboard: a log browser and queue inspector served at `/ui`.
//!
//! Unlike a classic broker panel — whose "get message" pops the head of a
//! queue and requeues it — every view here is read-only: queues only hold
//! pointers into exchange logs, and logs are never consumed. So the panel
//! can browse any position of a log, both directions, by offset, time,
//! aggregate or text, and show a queue's real internal state (sub-queues per
//! aggregate, in-flight locks, quarantine, DLQ, retries, backlog) without
//! touching it.
//!
//! | Route | Content |
//! |---|---|
//! | `GET /ui` | The dashboard (single page, no external assets) |
//! | `GET /admin/overview` | Mode, cluster, exchanges (heads, storage state), queues (metrics, bindings) |
//! | `GET /admin/exchanges/{x}/events` | Log page: `?before=` (newest first, default) / `?from=` / `?at_ms=` / `?aggregate=&from_version=` / `?q=&scan=` / `?partition=&limit=` |
//! | `GET /admin/exchanges/{x}/events/{offset}` | One event in full (`?partition=`) |
//! | `GET /admin/queues/{q}/inspect` | Sub-queues (deepest first), in flight, consumers, DLQ, retries, backlog (`?limit=`) |
//! | `GET /admin/queues/{q}/pending` | Pending pointers in queue order with their events (`?aggregate=&skip=&limit=`) |
//! | `POST /admin/queues/{q}/purge` | Drops the queue's pending pointers (the log is untouched) |
//! | `GET /admin/stats/overview` | Last 10 min, every 5 s: messages queued (ready/unacked) and rates (publish/deliver/redeliver/ack) over all queues |
//! | `GET /admin/stats/queues/{q}`, `GET /admin/stats/exchanges/{x}` | Same series for one queue / one exchange (publish rate, head) |
//! | `GET /admin/stats/latest` | Latest rates of every queue and exchange (list views) |
//!
//! Every route works in all deployment modes: the single-group `Broker` and
//! the Multi-Raft node implement [`DashboardBackend`].

use crate::core::error::CoreError;
use crate::core::value::{FieldValue, HeaderMap};
use crate::queue::inspect::{PendingPage, QueueInspection};
use crate::storage::traits::{EventLogStore, StorageError, StoredEvent};
use async_trait::async_trait;
use axum::extract::{FromRef, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

const UI: &str = include_str!("ui/index.html");

/// Internal exchanges (e.g. the `amq.gmq.tx` transaction intent log) are
/// broker machinery, not user topology: the console lists them separately
/// from user exchanges and excludes them from the counters. The default
/// exchange (`""`) holds user events and is not internal.
pub(crate) fn is_internal_exchange(name: &str) -> bool {
    name.starts_with("amq.gmq.")
}

/// A logical exchange shown in the console: not a physical partition
/// (`name~pN`) and, unless `internal` is set, not broker-internal.
pub(crate) fn is_listed_exchange(name: &str, internal: bool) -> bool {
    !name.contains('~') && is_internal_exchange(name) == internal
}
const MAX_LIMIT: usize = 500;
const DEFAULT_SCAN: usize = 20_000;
const MAX_SCAN: usize = 500_000;

/// What the dashboard needs from a deployment.
#[async_trait]
pub trait DashboardBackend: Send + Sync + 'static {
    async fn overview(&self) -> Value;
    /// Physical logs behind an exchange (one per partition); `NotFound` if
    /// the exchange does not exist.
    async fn physical(&self, exchange: &str) -> Result<Vec<String>, CoreError>;
    /// Physical log holding an aggregate's events.
    async fn physical_for_aggregate(&self, exchange: &str, aggregate: &str) -> Result<String, CoreError>;
    /// Returns once `store` has every event of the exchange that was
    /// confirmed before the call.
    async fn confirm_reads(&self, exchange: &str) -> Result<(), CoreError>;
    /// Read access to the log of a physical exchange.
    fn store(&self, physical: &str) -> Arc<dyn EventLogStore>;
    async fn inspect(&self, queue: &str, limit: usize) -> Result<QueueInspection, CoreError>;
    async fn pending(&self, queue: &str, aggregate: Option<String>, skip: usize, limit: usize) -> Result<PendingPage, CoreError>;
    async fn purge(&self, queue: &str) -> Result<u32, CoreError>;
    /// Metrics of every queue and head of every (logical) exchange, for the
    /// chart sampler.
    async fn sample(&self) -> (Vec<crate::queue::metrics::QueueMetricsSnapshot>, Vec<(String, u64)>);
}

pub type Backend = Arc<dyn DashboardBackend>;

#[derive(Clone)]
struct Dash {
    backend: Backend,
    stats: Arc<super::stats::Stats>,
}

impl FromRef<Dash> for Backend {
    fn from_ref(d: &Dash) -> Backend {
        d.backend.clone()
    }
}

impl FromRef<Dash> for Arc<super::stats::Stats> {
    fn from_ref(d: &Dash) -> Self {
        d.stats.clone()
    }
}

/// Dashboard routes; also starts the chart sampler.
pub fn router(backend: Backend) -> Router {
    let stats = Arc::new(super::stats::Stats::default());
    let (b, s) = (backend.clone(), stats.clone());
    tokio::spawn(async move {
        loop {
            let (queues, exchanges) = b.sample().await;
            s.record(crate::storage::traits::now_ms(), queues, exchanges);
            tokio::time::sleep(super::stats::INTERVAL).await;
        }
    });
    Router::new()
        .route("/admin/stats/overview", get(stats_overview))
        .route("/admin/stats/latest", get(stats_latest))
        .route("/admin/stats/queues/{q}", get(stats_queue))
        .route("/admin/stats/exchanges/{x}", get(stats_exchange))
        .route("/admin/stats/exchanges/", get(stats_default_exchange))
        .route("/", get(|| async { Redirect::temporary("/ui") }))
        .route("/ui", get(|| async { Html(UI) }))
        .route("/admin/overview", get(overview))
        .route("/admin/exchanges/{x}/events", get(events))
        .route("/admin/exchanges/{x}/events/{offset}", get(event_detail))
        .route("/admin/queues/{q}/inspect", get(inspect))
        .route("/admin/queues/{q}/pending", get(pending))
        .route("/admin/queues/{q}/purge", post(purge))
        .with_state(Dash { backend, stats })
}

type StatsState = State<Arc<super::stats::Stats>>;

fn series(v: Vec<Value>) -> Response {
    Json(json!({"interval_ms": super::stats::INTERVAL.as_millis() as u64, "series": v})).into_response()
}

async fn stats_overview(State(s): StatsState) -> Response {
    series(s.overall())
}

async fn stats_latest(State(s): StatsState) -> Response {
    Json(s.latest()).into_response()
}

async fn stats_queue(State(s): StatsState, Path(q): Path<String>) -> Response {
    series(s.queue(&q).unwrap_or_default())
}

async fn stats_exchange(State(s): StatsState, Path(x): Path<String>) -> Response {
    series(s.exchange(&x).unwrap_or_default())
}

async fn stats_default_exchange(State(s): StatsState) -> Response {
    series(s.exchange("").unwrap_or_default())
}

fn err(e: CoreError) -> Response {
    let code = match e {
        CoreError::NotFound(_) => StatusCode::NOT_FOUND,
        CoreError::NotLeader(_) => StatusCode::SERVICE_UNAVAILABLE,
        CoreError::PreconditionFailed(_) => StatusCode::BAD_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (code, Json(json!({"error": e.to_string()}))).into_response()
}

fn storage_err(e: StorageError) -> Response {
    match e {
        StorageError::DataLoss { from, to } => (
            StatusCode::GONE,
            Json(json!({"error": e.to_string(), "lost_from": from, "lost_to": to})),
        )
            .into_response(),
        StorageError::ExchangeNotFound(x) => err(CoreError::NotFound(format!("no exchange '{x}'"))),
        other => err(CoreError::Internal(other.to_string())),
    }
}

/// Header value as JSON (strings decoded when they are UTF-8).
pub fn field_json(v: &FieldValue) -> Value {
    match v {
        FieldValue::Void => Value::Null,
        FieldValue::Bool(b) => json!(b),
        FieldValue::I8(n) => json!(n),
        FieldValue::U8(n) => json!(n),
        FieldValue::I16(n) => json!(n),
        FieldValue::U16(n) => json!(n),
        FieldValue::I32(n) => json!(n),
        FieldValue::U32(n) => json!(n),
        FieldValue::I64(n) => json!(n),
        FieldValue::F32(n) => json!(n),
        FieldValue::F64(n) => json!(n),
        FieldValue::Decimal { scale, value } => json!(*value as f64 / 10f64.powi(*scale as i32)),
        FieldValue::LongStr(b) => match std::str::from_utf8(b) {
            Ok(s) => json!(s),
            Err(_) => json!({"bytes_b64": crate::storage::payload_serde::encode_b64(b)}),
        },
        FieldValue::Bytes(b) => json!({"bytes_b64": crate::storage::payload_serde::encode_b64(b)}),
        FieldValue::Timestamp(t) => json!(t),
        FieldValue::Table(t) => headers_json(t),
        FieldValue::Array(a) => Value::Array(a.iter().map(field_json).collect()),
    }
}

/// Arguments as `k=v, k=v` with plain values (dashboard display).
pub fn args_text(h: &HeaderMap) -> String {
    h.iter()
        .map(|(k, v)| match field_json(v) {
            Value::String(s) => format!("{k}={s}"),
            other => format!("{k}={other}"),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub fn headers_json(h: &HeaderMap) -> Value {
    Value::Object(h.iter().map(|(k, v)| (k.clone(), field_json(v))).collect())
}

fn preview(e: &StoredEvent) -> String {
    match std::str::from_utf8(&e.payload) {
        Ok(s) => {
            let mut p: String = s.chars().take(160).collect();
            if s.chars().count() > 160 {
                p.push('…');
            }
            p
        }
        Err(_) => format!("<binary, {} bytes>", e.payload.len()),
    }
}

fn event_summary(e: &StoredEvent) -> Value {
    json!({
        "offset": e.global_offset,
        "timestamp_ms": e.timestamp_ms,
        "aggregate_id": e.aggregate_id,
        "version": e.version,
        "message_id": e.message_id,
        "routing_key": e.routing_key,
        "content_type": e.properties.content_type,
        "size": e.payload.len(),
        "headers": headers_json(&e.properties.headers),
        "dead_letter_copy": e.dead_letter_copy,
        "preview": preview(e),
    })
}

fn event_full(e: &StoredEvent) -> Value {
    let mut v = event_summary(e);
    let p = &e.properties;
    let text = std::str::from_utf8(&e.payload).ok();
    let as_json = text.and_then(|t| serde_json::from_str::<Value>(t).ok());
    v["payload_text"] = json!(text);
    v["payload_json"] = as_json.unwrap_or(Value::Null);
    v["payload_b64"] = json!(crate::storage::payload_serde::encode_b64(&e.payload));
    v["properties"] = json!({
        "content_type": p.content_type,
        "content_encoding": p.content_encoding,
        "delivery_mode": p.delivery_mode,
        "priority": p.priority,
        "correlation_id": p.correlation_id,
        "reply_to": p.reply_to,
        "expiration": p.expiration,
        "message_id": p.message_id,
        "timestamp": p.timestamp,
        "type": p.kind,
        "user_id": p.user_id,
        "app_id": p.app_id,
    });
    v
}

async fn overview(State(b): State<Backend>) -> Response {
    Json(b.overview().await).into_response()
}

#[derive(Deserialize, Default)]
struct EventsQuery {
    partition: Option<usize>,
    limit: Option<usize>,
    /// Newest first, offsets strictly below `before` (default: the head).
    before: Option<u64>,
    /// Oldest first from this offset.
    from: Option<u64>,
    /// Oldest first from the first event written at or after this time.
    at_ms: Option<u64>,
    aggregate: Option<String>,
    from_version: Option<u64>,
    /// Text search in routing keys, ids, headers and UTF-8 payloads.
    q: Option<String>,
    /// Events examined per search request.
    scan: Option<usize>,
    /// Answer with what this node has, without asking the leader.
    #[serde(default)]
    stale: bool,
}

/// First offset whose event was written at or after `ts` (binary search
/// over the log: logs are append-only, so timestamps are non-decreasing up
/// to clock adjustments).
async fn offset_at(store: &dyn EventLogStore, x: &str, ts: u64, head: u64) -> Result<u64, StorageError> {
    let (mut lo, mut hi) = (1u64, head + 1);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        match store.read_from(x, mid, 1).await {
            Ok(page) => match page.first() {
                Some(e) if e.timestamp_ms < ts => lo = e.global_offset + 1,
                Some(_) => hi = mid,
                None => hi = mid,
            },
            // A lost range: look on the side after it.
            Err(StorageError::DataLoss { to, .. }) => lo = to + 1,
            Err(e) => return Err(e),
        }
    }
    Ok(lo)
}

fn matches(e: &StoredEvent, q: &str) -> bool {
    let q = q.to_lowercase();
    let hit = |s: &str| s.to_lowercase().contains(&q);
    hit(&e.routing_key)
        || e.aggregate_id.as_deref().is_some_and(hit)
        || e.message_id.as_deref().is_some_and(hit)
        || hit(&headers_json(&e.properties.headers).to_string())
        || std::str::from_utf8(&e.payload).is_ok_and(hit)
}

async fn events(State(b): State<Backend>, Path(x): Path<String>, Query(p): Query<EventsQuery>) -> Response {
    let limit = p.limit.unwrap_or(50).clamp(1, MAX_LIMIT);
    if !p.stale
        && let Err(e) = b.confirm_reads(&x).await
    {
        return err(e);
    }
    let partitions = match b.physical(&x).await {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    // Aggregate view: through the aggregate index, in version order.
    if let Some(agg) = p.aggregate.as_deref().filter(|a| !a.is_empty()) {
        let physical = match b.physical_for_aggregate(&x, agg).await {
            Ok(v) => v,
            Err(e) => return err(e),
        };
        let store = b.store(&physical);
        return match store
            .read_aggregate(&physical, agg, p.from_version.unwrap_or(1), limit)
            .await
        {
            Ok(evs) => Json(json!({
                "exchange": x,
                "physical": physical,
                "partitions": partitions.len(),
                "mode": "aggregate",
                "events": evs.iter().map(event_summary).collect::<Vec<_>>(),
                "next_from_version": evs.last().and_then(|e| e.version).map(|v| v + 1),
            }))
            .into_response(),
            Err(e) => storage_err(e),
        };
    }
    let idx = p.partition.unwrap_or(0).min(partitions.len().saturating_sub(1));
    let physical = partitions[idx].clone();
    let store = b.store(&physical);
    let head = match store.latest_global_offset(&physical).await {
        Ok(h) => h,
        Err(e) => return storage_err(e),
    };
    let log_start = store.log_start(&physical).await.unwrap_or(1);
    let forward_from = match (p.from, p.at_ms) {
        (Some(f), _) => Some(f.max(1)),
        (None, Some(ts)) => match offset_at(&*store, &physical, ts, head).await {
            Ok(o) => Some(o),
            Err(e) => return storage_err(e),
        },
        (None, None) => None,
    };
    let q = p.q.as_deref().filter(|s| !s.is_empty());
    let scan = p.scan.unwrap_or(DEFAULT_SCAN).clamp(1, MAX_SCAN);
    let mut out: Vec<StoredEvent> = Vec::new();
    let mut scanned = 0usize;
    let mut lost: Option<(u64, u64)> = None;
    let (direction, next_cursor) = if let Some(start) = forward_from {
        // From the log start on: with nothing left in the log, there is no
        // next page to ask for.
        let mut cursor = start.max(log_start);
        while out.len() < limit && cursor <= head && (q.is_none() || scanned < scan) {
            let want = if q.is_some() { 1024 } else { limit - out.len() };
            match store.read_from(&physical, cursor, want).await {
                Ok(page) => {
                    let Some(last) = page.last() else { break };
                    cursor = last.global_offset + 1;
                    scanned += page.len();
                    for e in page {
                        if out.len() < limit && q.is_none_or(|q| matches(&e, q)) {
                            out.push(e);
                        }
                    }
                }
                Err(StorageError::DataLoss { from, to }) => {
                    lost.get_or_insert((from, to));
                    cursor = to + 1;
                }
                Err(e) => return storage_err(e),
            }
        }
        ("forward", (cursor <= head).then_some(cursor))
    } else {
        // Newest first: walk back page by page from `before`.
        let mut before = p.before.unwrap_or(head + 1).min(head + 1);
        while out.len() < limit && before > log_start && (q.is_none() || scanned < scan) {
            let step = if q.is_some() { 1024 } else { (limit - out.len()) as u64 };
            let from = before.saturating_sub(step).max(log_start);
            match store.read_from(&physical, from, (before - from) as usize).await {
                Ok(page) => {
                    let mut page: Vec<StoredEvent> = page.into_iter().filter(|e| e.global_offset < before).collect();
                    scanned += page.len();
                    page.reverse();
                    for e in page {
                        if out.len() < limit && q.is_none_or(|q| matches(&e, q)) {
                            out.push(e);
                        }
                    }
                    before = from;
                }
                Err(StorageError::DataLoss { from: lf, to }) => {
                    lost.get_or_insert((lf, to));
                    before = lf;
                }
                Err(e) => return storage_err(e),
            }
        }
        ("backward", (before > log_start).then_some(before))
    };
    Json(json!({
        "exchange": x,
        "physical": physical,
        "partition": idx,
        "partitions": partitions.len(),
        "head": head,
        "log_start": log_start,
        "mode": direction,
        "query": q,
        "scanned": scanned,
        "events": out.iter().map(event_summary).collect::<Vec<_>>(),
        // Cursor to continue in the same direction (`from` or `before`).
        "next": next_cursor,
        "lost_range": lost.map(|(f, t)| json!({"from": f, "to": t})),
    }))
    .into_response()
}

#[derive(Deserialize, Default)]
struct DetailQuery {
    partition: Option<usize>,
    #[serde(default)]
    stale: bool,
}

async fn event_detail(
    State(b): State<Backend>,
    Path((x, offset)): Path<(String, u64)>,
    Query(p): Query<DetailQuery>,
) -> Response {
    if !p.stale
        && let Err(e) = b.confirm_reads(&x).await
    {
        return err(e);
    }
    let partitions = match b.physical(&x).await {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let physical = partitions[p.partition.unwrap_or(0).min(partitions.len().saturating_sub(1))].clone();
    match b.store(&physical).read_from(&physical, offset, 1).await {
        Ok(page) => match page.into_iter().find(|e| e.global_offset == offset) {
            Some(e) => {
                let mut v = event_full(&e);
                v["exchange"] = json!(x);
                v["physical"] = json!(physical);
                Json(v).into_response()
            }
            None => err(CoreError::NotFound(format!("offset {offset} not in '{physical}'"))),
        },
        Err(e) => storage_err(e),
    }
}

#[derive(Deserialize, Default)]
struct InspectQuery {
    limit: Option<usize>,
}

async fn inspect(State(b): State<Backend>, Path(q): Path<String>, Query(p): Query<InspectQuery>) -> Response {
    match b.inspect(&q, p.limit.unwrap_or(100).clamp(1, 5000)).await {
        Ok(i) => Json(i).into_response(),
        Err(e) => err(e),
    }
}

#[derive(Deserialize, Default)]
struct PendingQuery {
    aggregate: Option<String>,
    skip: Option<usize>,
    limit: Option<usize>,
}

/// Pending pointers with the events they point to (read from the logs).
async fn pending(State(b): State<Backend>, Path(q): Path<String>, Query(p): Query<PendingQuery>) -> Response {
    let page = match b
        .pending(
            &q,
            p.aggregate.filter(|a| !a.is_empty()),
            p.skip.unwrap_or(0),
            p.limit.unwrap_or(50).clamp(1, MAX_LIMIT),
        )
        .await
    {
        Ok(page) => page,
        Err(e) => return err(e),
    };
    let mut entries = Vec::with_capacity(page.entries.len());
    for e in &page.entries {
        let event = b
            .store(&e.exchange)
            .read_from(&e.exchange, e.offset, 1)
            .await
            .ok()
            .and_then(|v| v.into_iter().find(|x| x.global_offset == e.offset));
        let mut v = serde_json::to_value(e).unwrap_or(Value::Null);
        v["event"] = event.as_ref().map(event_summary).unwrap_or(Value::Null);
        entries.push(v);
    }
    Json(json!({"queue": q, "total": page.total, "entries": entries})).into_response()
}

async fn purge(State(b): State<Backend>, Path(q): Path<String>) -> Response {
    match b.purge(&q).await {
        Ok(n) => Json(json!({"queue": q, "purged": n})).into_response(),
        Err(e) => err(e),
    }
}

// ---------------------------------------------------------------------------
// Single-group backend
// ---------------------------------------------------------------------------

pub struct BrokerBackend(pub crate::core::Broker);

#[async_trait]
impl DashboardBackend for BrokerBackend {
    async fn overview(&self) -> Value {
        let b = &self.0;
        let topo = b.topology().await;
        let metrics = b.all_queue_metrics();
        let mut exchanges = Vec::new();
        let mut internal_exchanges = Vec::new();
        for e in topo.exchanges.iter().filter(|e| !e.name.contains('~')) {
            let physical = b.physical_exchanges(&e.name);
            let mut head = 0;
            for p in &physical {
                head += b.event_store().latest_global_offset(p).await.unwrap_or(0);
            }
            let health = b.storage_health(&e.name).await.ok().map(|parts| {
                let worst = parts
                    .iter()
                    .filter_map(|(_, h)| h.as_ref().map(|h| h.state.clone()))
                    .find(|s| s != "healthy")
                    .unwrap_or_else(|| "healthy".into());
                json!(worst)
            });
            let entry = json!({
                "name": e.name,
                "kind": e.kind.to_string(),
                "durable": e.durable,
                "arguments": args_text(&e.arguments),
                "partitions": physical.len(),
                "head": head,
                "storage": health,
            });
            if is_internal_exchange(&e.name) {
                internal_exchanges.push(entry);
            } else {
                exchanges.push(entry);
            }
        }
        let queues: Vec<Value> = topo
            .queues
            .iter()
            .map(|q| {
                let m = metrics.iter().find(|m| m.queue == q.name);
                let bindings: Vec<Value> = topo
                    .bindings
                    .iter()
                    .filter(|bd| bd.queue == q.name)
                    .map(|bd| {
                        (
                            crate::core::broker::logical_name(&bd.exchange).to_string(),
                            bd.binding_key.clone(),
                            args_text(&bd.arguments),
                        )
                    })
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .map(|(x, k, a)| json!({"exchange": x, "key": k, "arguments": a}))
                    .collect();
                json!({
                    "name": q.name,
                    "durable": q.durable,
                    "arguments": args_text(&q.arguments),
                    "metrics": m,
                    "bindings": bindings,
                })
            })
            .collect();
        json!({
            "mode": "single-group",
            "node_id": b.node_id(),
            "leader_epoch": b.leader_epoch(),
            "groups": [],
            "exchanges": exchanges,
            "internal_exchanges": internal_exchanges,
            "queues": queues,
        })
    }

    async fn physical(&self, exchange: &str) -> Result<Vec<String>, CoreError> {
        if !self.0.exchange_exists(exchange) {
            return Err(CoreError::NotFound(format!("no exchange '{exchange}'")));
        }
        Ok(self.0.physical_exchanges(exchange))
    }

    async fn physical_for_aggregate(&self, exchange: &str, aggregate: &str) -> Result<String, CoreError> {
        if !self.0.exchange_exists(exchange) {
            return Err(CoreError::NotFound(format!("no exchange '{exchange}'")));
        }
        Ok(self.0.physical_for_aggregate(exchange, aggregate))
    }

    async fn confirm_reads(&self, _exchange: &str) -> Result<(), CoreError> {
        self.0.confirm_reads().await.map(|_| ())
    }

    fn store(&self, _physical: &str) -> Arc<dyn EventLogStore> {
        self.0.event_store()
    }

    async fn inspect(&self, queue: &str, limit: usize) -> Result<QueueInspection, CoreError> {
        self.0.inspect_queue(queue, limit).await
    }

    async fn pending(&self, queue: &str, aggregate: Option<String>, skip: usize, limit: usize) -> Result<PendingPage, CoreError> {
        self.0.queue_pending(queue, aggregate, skip, limit).await
    }

    async fn purge(&self, queue: &str) -> Result<u32, CoreError> {
        self.0.purge_queue(queue, 0).await
    }

    async fn sample(&self) -> (Vec<crate::queue::metrics::QueueMetricsSnapshot>, Vec<(String, u64)>) {
        let b = &self.0;
        let topo = b.topology().await;
        let mut heads = Vec::new();
        for e in topo.exchanges.iter().filter(|e| is_listed_exchange(&e.name, false)) {
            let mut head = 0;
            for p in b.physical_exchanges(&e.name) {
                head += b.event_store().latest_global_offset(&p).await.unwrap_or(0);
            }
            heads.push((e.name.clone(), head));
        }
        (b.all_queue_metrics(), heads)
    }
}

#[cfg(test)]
mod tests {
    use super::{is_internal_exchange, is_listed_exchange};

    #[test]
    fn internal_exchanges_are_separated_from_user_exchanges() {
        assert!(is_internal_exchange("amq.gmq.tx"));
        assert!(!is_internal_exchange(""));
        assert!(!is_internal_exchange("amq.direct"));
        assert!(!is_internal_exchange("orders"));

        assert!(is_listed_exchange("orders", false));
        assert!(is_listed_exchange("", false));
        assert!(!is_listed_exchange("amq.gmq.tx", false));
        assert!(is_listed_exchange("amq.gmq.tx", true));
        // Physical partitions are never listed, internal or not.
        assert!(!is_listed_exchange("orders~p0", false));
        assert!(!is_listed_exchange("amq.gmq.tx~p0", true));
    }
}
