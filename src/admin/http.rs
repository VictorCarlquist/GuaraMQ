//! HTTP endpoints (axum).
//!
//! | Route | Description |
//! |------|-----------|
//! | `GET /health` | Liveness |
//! | `GET /admin/cluster` | Mode, serving node, leader and epoch (Raft term in single-group Raft) |
//! | `GET /keda/queues/{name}` | `{"queue","active_aggregates","in_flight","quarantined",...}` |
//! | `GET /metrics` | Prometheus gauges per queue |
//! | `GET /api/queues/{vhost}/{name}` | RabbitMQ API emulation for legacy KEDA `rabbitmq` scalers (`messages_ready` = `active_aggregates`) |
//! | `GET /admin/queues` | Metrics for every queue |
//! | `GET /admin/topology` | Exchanges, queues and bindings |
//! | `POST /admin/queues/{name}/redrive` | Optional body `{"aggregate_id": "..."}` |
//! | `GET /admin/exchanges/{x}/aggregates/{id}` | `ReadAggregate`: latest snapshot + following events (`?from_version=&limit=`) |
//! | `PUT /admin/exchanges/{x}/aggregates/{id}/snapshot` | `{"version": n, "content_type": "...", "payload": <json or string>}` |
//! | `PATCH /admin/exchanges/{name}/config` | `{"x-compression-codec": "lz4", ...}` (codec toggle without downtime) |
//! | `GET /admin/exchanges/{name}/storage` | Log integrity per partition: `healthy` / `degraded` / `writes_blocked`, lost ranges |
//! | `POST /admin/exchanges/{name}/storage/accept-loss` | Operator acknowledges the lost ranges: reads skip them, writes are unblocked |
//! | `POST /admin/backup` | Incremental logical backup into `--backup-dir/<name>` (body `{"name": "..."}`, default `default`) |
//! | `GET /admin/backups` | Backups under `--backup-dir` |
//! | `GET /admin/consumer-groups` | Stream consumer groups: members, partition owners, positions, lag |
//! | `PUT /admin/consumer-groups/{g}/offsets` | `{"exchange", "partition"?, "offset": "first"\|"last"\|"next"\|N\|{"timestamp_ms": T}}` (seek / reset) |
//! | `DELETE /admin/consumer-groups/{g}?exchange=X` | Forget a group without active members |

use crate::core::{Broker, CoreError};
use crate::queue::metrics::QueueMetricsSnapshot;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;
use std::fmt::Write;

pub fn router(broker: Broker) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/admin/cluster", get(cluster_info))
        .route("/api/queues/{vhost}/{name}", get(rabbitmq_queue))
        .route(
            "/admin/exchanges/{exchange}/aggregates/{id}",
            get(read_aggregate),
        )
        .route(
            "/admin/exchanges/{exchange}/aggregates/{id}/snapshot",
            axum::routing::put(put_snapshot),
        )
        .route("/keda/queues/{name}", get(keda_queue))
        .route("/metrics", get(metrics))
        .route("/admin/queues", get(list_queues))
        .route("/admin/topology", get(topology))
        .route("/admin/queues/{name}/redrive", post(redrive))
        .route("/admin/exchanges/{name}/config", patch(configure_exchange))
        .route("/admin/exchanges/{name}/storage", get(storage_health))
        .route(
            "/admin/exchanges/{name}/storage/accept-loss",
            post(accept_data_loss),
        )
        .route("/admin/backup", post(run_backup))
        .route("/admin/consumer-groups", get(list_groups))
        .route("/admin/consumer-groups/{g}/offsets", axum::routing::put(reset_group))
        .route("/admin/consumer-groups/{g}", axum::routing::delete(delete_group))
        .route("/admin/backups", get(list_backups))
        .with_state(broker)
}

fn health_json(physical: &str, h: Option<&crate::storage::traits::StorageHealth>) -> serde_json::Value {
    match h {
        Some(h) => json!({"exchange": physical, "state": h.state, "lost": h.lost, "summaries_pending": h.summaries_pending}),
        None => json!({"exchange": physical, "state": "untracked"}),
    }
}

async fn storage_health(State(b): State<Broker>, Path(name): Path<String>) -> Response {
    match b.storage_health(&name).await {
        Ok(parts) => Json(json!({
            "exchange": name,
            "partitions": parts.iter().map(|(p, h)| health_json(p, h.as_ref())).collect::<Vec<_>>(),
        }))
        .into_response(),
        Err(CoreError::NotFound(m)) => (StatusCode::NOT_FOUND, Json(json!({"error": m}))).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

async fn accept_data_loss(State(b): State<Broker>, Path(name): Path<String>) -> Response {
    match b.accept_data_loss(&name).await {
        Ok(parts) => Json(json!({
            "exchange": name,
            "partitions": parts.iter().map(|(p, h)| health_json(p, Some(h))).collect::<Vec<_>>(),
        }))
        .into_response(),
        Err(CoreError::NotFound(m)) => (StatusCode::NOT_FOUND, Json(json!({"error": m}))).into_response(),
        Err(CoreError::PreconditionFailed(m)) => (StatusCode::BAD_REQUEST, Json(json!({"error": m}))).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize, Default)]
pub struct BackupReq {
    #[serde(default)]
    pub name: Option<String>,
}

fn core_error(e: CoreError) -> Response {
    let code = match &e {
        CoreError::NotFound(_) => StatusCode::NOT_FOUND,
        CoreError::PreconditionFailed(_) => StatusCode::BAD_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (code, Json(json!({"error": e.to_string()}))).into_response()
}

async fn run_backup(State(b): State<Broker>, body: Option<Json<BackupReq>>) -> Response {
    let name = body.and_then(|Json(r)| r.name).unwrap_or_else(|| "default".into());
    match b.backup(&name).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => core_error(e),
    }
}

async fn list_backups(State(b): State<Broker>) -> Response {
    match b.list_backups() {
        Ok(l) => Json(json!({"backups": l})).into_response(),
        Err(e) => core_error(e),
    }
}

async fn list_groups(State(b): State<Broker>) -> Response {
    match b.consumer_groups().await {
        Ok(g) => Json(json!({"groups": g})).into_response(),
        Err(e) => core_error(e),
    }
}

#[derive(Deserialize)]
pub(crate) struct ResetReq {
    pub exchange: String,
    #[serde(default)]
    pub partition: Option<usize>,
    pub offset: serde_json::Value,
}

pub(crate) fn start_of(v: &serde_json::Value) -> Result<crate::core::broker::StartAt, CoreError> {
    use crate::core::broker::StartAt;
    match v {
        serde_json::Value::String(s) => match s.as_str() {
            "first" => Ok(StartAt::First),
            "last" => Ok(StartAt::Last),
            "next" => Ok(StartAt::Next),
            other => other
                .parse()
                .map(StartAt::Offset)
                .map_err(|_| CoreError::PreconditionFailed(format!("offset inválido: {other}"))),
        },
        serde_json::Value::Number(n) => n
            .as_u64()
            .map(StartAt::Offset)
            .ok_or_else(|| CoreError::PreconditionFailed("offset inválido".into())),
        serde_json::Value::Object(o) => o
            .get("timestamp_ms")
            .and_then(|t| t.as_u64())
            .map(StartAt::Timestamp)
            .ok_or_else(|| CoreError::PreconditionFailed("use {\"timestamp_ms\": <ms>}".into())),
        _ => Err(CoreError::PreconditionFailed("offset: first, last, next, número ou {\"timestamp_ms\": ...}".into())),
    }
}

async fn reset_group(State(b): State<Broker>, Path(g): Path<String>, Json(r): Json<ResetReq>) -> Response {
    let start = match start_of(&r.offset) {
        Ok(s) => s,
        Err(e) => return core_error(e),
    };
    match b.reset_group(&g, &r.exchange, r.partition, start).await {
        Ok(()) => list_groups(State(b)).await,
        Err(e) => core_error(e),
    }
}

#[derive(Deserialize)]
pub(crate) struct GroupExchange {
    pub exchange: String,
}

async fn delete_group(
    State(b): State<Broker>,
    Path(g): Path<String>,
    axum::extract::Query(q): axum::extract::Query<GroupExchange>,
) -> Response {
    match b.delete_group(&g, &q.exchange).await {
        Ok(()) => Json(json!({"deleted": g})).into_response(),
        Err(e) => core_error(e),
    }
}

async fn keda_queue(State(b): State<Broker>, Path(name): Path<String>) -> Response {
    match b.queue_metrics(&name) {
        Some(m) => Json(m).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": format!("fila '{name}' não encontrada")})),
        )
            .into_response(),
    }
}

async fn list_queues(State(b): State<Broker>) -> Response {
    Json(b.all_queue_metrics()).into_response()
}

async fn topology(State(b): State<Broker>) -> Response {
    Json(b.topology().await).into_response()
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

async fn metrics(State(b): State<Broker>) -> Response {
    let queues = b.all_queue_metrics();
    let mut out = String::new();
    type Gauge = (&'static str, &'static str, fn(&QueueMetricsSnapshot) -> u64);
    let gauges: [Gauge; 10] = [
        (
            "broker_queue_active_aggregates",
            "Agregados com trabalho pendente ou em voo (fora da quarentena)",
            |m| m.active_aggregates,
        ),
        ("broker_queue_in_flight", "Locks em voo", |m| m.in_flight),
        (
            "broker_queue_quarantined_aggregates",
            "Agregados em quarentena",
            |m| m.quarantined,
        ),
        (
            "broker_queue_draining_aggregates",
            "Agregados em DrainingDLQ",
            |m| m.draining,
        ),
        ("broker_queue_messages_ready", "Mensagens prontas", |m| {
            m.messages_ready
        }),
        (
            "broker_queue_paged_out",
            "Pending events left in the log past --queue-resident-limit",
            |m| m.paged_out,
        ),
        ("broker_queue_consumers", "Consumidores ativos", |m| {
            m.consumers
        }),
        (
            "broker_queue_max_aggregate_depth",
            "Profundidade da maior sub-fila (hot key)",
            |m| m.max_aggregate_depth,
        ),
        ("broker_queue_dlq_pointers", "Ponteiros na DLQ", |m| {
            m.dlq_pointers
        }),
        (
            "broker_queue_dead_lettered_total",
            "Eventos enviados à DLQ desde o boot",
            |m| m.dead_lettered_total,
        ),
    ];
    for (name, help, f) in gauges {
        let _ = writeln!(out, "# HELP {name} {help}");
        let _ = writeln!(out, "# TYPE {name} gauge");
        for q in &queues {
            let _ = writeln!(
                out,
                "{name}{{queue=\"{}\"}} {}",
                escape_label(&q.queue),
                f(q)
            );
        }
    }
    let health = b.all_storage_health().await;
    let _ = writeln!(out, "# HELP broker_exchange_lost_ranges Faixas de offsets perdidas (segmento ausente) ainda não confirmadas");
    let _ = writeln!(out, "# TYPE broker_exchange_lost_ranges gauge");
    for (x, h) in &health {
        let n = h.lost.iter().filter(|r| !r.accepted).count();
        let _ = writeln!(out, "broker_exchange_lost_ranges{{exchange=\"{}\"}} {n}", escape_label(x));
    }
    let _ = writeln!(out, "# HELP broker_exchange_writes_blocked Escrita bloqueada por perda sem resumo");
    let _ = writeln!(out, "# TYPE broker_exchange_writes_blocked gauge");
    for (x, h) in &health {
        let blocked = (h.state == "writes_blocked") as u8;
        let _ = writeln!(out, "broker_exchange_writes_blocked{{exchange=\"{}\"}} {blocked}", escape_label(x));
    }
    let _ = writeln!(out, "# HELP broker_exchange_summaries_pending Segmentos fechados aguardando resumo");
    let _ = writeln!(out, "# TYPE broker_exchange_summaries_pending gauge");
    for (x, h) in &health {
        let _ = writeln!(out, "broker_exchange_summaries_pending{{exchange=\"{}\"}} {}", escape_label(x), h.summaries_pending);
    }
    let disk = b.disk_guard();
    let _ = writeln!(out, "# TYPE broker_disk_usage_pct gauge");
    let _ = writeln!(out, "broker_disk_usage_pct {}", disk.usage_pct());
    let _ = writeln!(out, "# TYPE broker_disk_circuit_breaker_tripped gauge");
    let _ = writeln!(
        out,
        "broker_disk_circuit_breaker_tripped {}",
        disk.is_tripped() as u8
    );
    let _ = writeln!(out, "# TYPE broker_memory_anon_rss_bytes gauge");
    let _ = writeln!(out, "broker_memory_anon_rss_bytes {}", crate::storage::memory::rss_bytes());
    let _ = writeln!(out, "# TYPE broker_memory_high_watermark_bytes gauge");
    let _ = writeln!(out, "broker_memory_high_watermark_bytes {}", crate::storage::memory::watermark());
    let _ = writeln!(out, "# TYPE broker_memory_circuit_breaker_tripped gauge");
    let _ = writeln!(
        out,
        "broker_memory_circuit_breaker_tripped {}",
        crate::storage::memory::is_tripped() as u8
    );
    let _ = writeln!(out, "# TYPE broker_leader_epoch gauge");
    let _ = writeln!(out, "broker_leader_epoch {}", b.leader_epoch());
    crate::storage::connectors::fs_log::cold_cache::write_metrics(&mut out);
    crate::storage::io_lanes::write_metrics(&mut out);
    crate::cluster::raft_wal::write_metrics(&mut out);
    crate::cluster::raft_pipeline::write_metrics(&mut out);
    crate::storage::connectors::fs_log::batch_cache::write_metrics(&mut out);
    crate::alloc_stats::write_metrics(&mut out);
    ([("content-type", "text/plain; version=0.0.4")], out).into_response()
}

#[derive(Deserialize, Default)]
struct RedriveBody {
    aggregate_id: Option<String>,
}

async fn redrive(
    State(b): State<Broker>,
    Path(name): Path<String>,
    body: Option<Json<RedriveBody>>,
) -> Response {
    let agg = body.and_then(|Json(b)| b.aggregate_id);
    match b.redrive(&name, agg.clone()).await {
        Ok(n) => Json(json!({"queue": name, "aggregate_id": agg, "redriven_aggregates": n}))
            .into_response(),
        Err(CoreError::NotFound(m)) => {
            (StatusCode::NOT_FOUND, Json(json!({"error": m}))).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

/// Converts a JSON object into broker arguments (strings, integers, booleans).
pub(crate) fn json_args(v: &serde_json::Value) -> Result<crate::core::value::HeaderMap, String> {
    use crate::core::value::FieldValue;
    let obj = v.as_object().ok_or("o corpo deve ser um objeto JSON")?;
    obj.iter()
        .map(|(k, v)| {
            let fv = match v {
                serde_json::Value::String(s) => FieldValue::str(s),
                serde_json::Value::Bool(b) => FieldValue::Bool(*b),
                serde_json::Value::Number(n) => {
                    FieldValue::I64(n.as_i64().ok_or_else(|| format!("{k}: número inválido"))?)
                }
                _ => return Err(format!("{k}: tipo não suportado")),
            };
            Ok((k.clone(), fv))
        })
        .collect()
}

/// Answer of `PATCH /admin/exchanges/{name}/config`.
pub(crate) fn configured_json(def: &crate::storage::traits::ExchangeDef) -> serde_json::Value {
    json!({
        "exchange": def.name,
        "arguments": crate::core::broker::describe_args(&def.arguments),
    })
}

async fn configure_exchange(
    State(b): State<Broker>,
    Path(name): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> Response {
    let args = match json_args(&body) {
        Ok(a) => a,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({"error": e}))).into_response(),
    };
    match b.configure_exchange(&name, args).await {
        Ok(def) => Json(configured_json(&def)).into_response(),
        Err(CoreError::NotFound(m)) => {
            (StatusCode::NOT_FOUND, Json(json!({"error": m}))).into_response()
        }
        Err(CoreError::PreconditionFailed(m)) => {
            (StatusCode::BAD_REQUEST, Json(json!({"error": m}))).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

async fn cluster_info(State(b): State<Broker>) -> Response {
    // Lease and single-group Raft followers proxy admin requests to the leader.
    Json(json!({
        "mode": b.cluster_mode(),
        "node_id": b.node_id(),
        "leader_node_id": b.node_id(),
        "leader_epoch": b.leader_epoch(),
    }))
    .into_response()
}

/// Emulates RabbitMQ's management API so legacy KEDA `rabbitmq` triggers work
/// unchanged; `messages_ready` carries `active_aggregates` (the real
/// parallelism), never the raw message count.
async fn rabbitmq_queue(
    State(b): State<Broker>,
    Path((vhost, name)): Path<(String, String)>,
) -> Response {
    match b.queue_metrics(&name) {
        Some(m) => Json(json!({
            "name": name,
            "vhost": vhost,
            "messages_ready": m.active_aggregates,
            "messages": m.active_aggregates,
            "messages_unacknowledged": m.in_flight,
            "consumers": m.consumers,
            "message_stats": {"publish_details": {"rate": 0.0}},
        }))
        .into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "Object Not Found", "reason": "Not Found"})),
        )
            .into_response(),
    }
}

fn payload_json(bytes: &[u8], content_type: Option<&str>) -> serde_json::Value {
    if content_type.is_some_and(|c| c.contains("json"))
        && let Ok(v) = serde_json::from_slice::<serde_json::Value>(bytes)
    {
        return v;
    }
    match std::str::from_utf8(bytes) {
        Ok(s) => serde_json::Value::String(s.to_string()),
        Err(_) => json!({"hex": bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()}),
    }
}

#[derive(Deserialize)]
pub(crate) struct ReadAggregateQuery {
    pub(crate) from_version: Option<u64>,
    limit: Option<usize>,
}

impl ReadAggregateQuery {
    pub(crate) fn limit(&self) -> usize {
        self.limit.unwrap_or(1000).min(100_000)
    }
}

/// Answer of `GET /admin/exchanges/{x}/aggregates/{id}`.
pub(crate) async fn aggregate_json(
    b: &Broker,
    exchange: &str,
    id: &str,
    from_version: Option<u64>,
    limit: usize,
) -> Result<serde_json::Value, CoreError> {
    b.confirm_reads().await?;
    let (snapshot, events) = b.read_aggregate(exchange, id, from_version, limit).await?;
    Ok(json!({
        "exchange": exchange,
        "aggregate_id": id,
        "snapshot": snapshot.map(|s| json!({
            "version": s.version,
            "content_type": s.content_type,
            "payload": payload_json(&s.payload, s.content_type.as_deref()),
        })),
        "events": events.iter().map(|e| json!({
            "global_offset": e.global_offset,
            "version": e.version,
            "routing_key": e.routing_key,
            "timestamp_ms": e.timestamp_ms,
            "message_id": e.message_id,
            "content_type": e.properties.content_type,
            "payload": payload_json(&e.payload, e.properties.content_type.as_deref()),
        })).collect::<Vec<_>>(),
    }))
}

/// Status and body of an aggregate route.
pub(crate) fn aggregate_answer(r: Result<serde_json::Value, CoreError>) -> Response {
    let (code, body) = match r {
        Ok(v) => (StatusCode::OK, v),
        Err(CoreError::NotFound(m)) => (StatusCode::NOT_FOUND, json!({"error": m})),
        Err(CoreError::PreconditionFailed(m)) => (StatusCode::BAD_REQUEST, json!({"error": m})),
        Err(e @ CoreError::NotLeader(_)) => (StatusCode::SERVICE_UNAVAILABLE, json!({"error": e.to_string()})),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, json!({"error": e.to_string()})),
    };
    (code, Json(body)).into_response()
}

async fn read_aggregate(
    State(b): State<Broker>,
    Path((exchange, id)): Path<(String, String)>,
    axum::extract::Query(q): axum::extract::Query<ReadAggregateQuery>,
) -> Response {
    aggregate_answer(aggregate_json(&b, &exchange, &id, q.from_version, q.limit()).await)
}

#[derive(Deserialize)]
pub(crate) struct SnapshotBody {
    pub(crate) version: u64,
    content_type: Option<String>,
    payload: serde_json::Value,
}

impl SnapshotBody {
    pub(crate) fn into_snapshot(self) -> crate::storage::traits::AggregateSnapshot {
        let (payload, content_type) = match self.payload {
            serde_json::Value::String(s) => (s.into_bytes(), self.content_type),
            other => (
                serde_json::to_vec(&other).unwrap_or_default(),
                self.content_type.or_else(|| Some("application/json".into())),
            ),
        };
        crate::storage::traits::AggregateSnapshot { version: self.version, content_type, payload }
    }
}

/// Answer of `PUT /admin/exchanges/{x}/aggregates/{id}/snapshot`.
pub(crate) fn snapshot_json(exchange: &str, id: &str, version: u64) -> serde_json::Value {
    json!({"exchange": exchange, "aggregate_id": id, "version": version})
}

async fn put_snapshot(
    State(b): State<Broker>,
    Path((exchange, id)): Path<(String, String)>,
    Json(body): Json<SnapshotBody>,
) -> Response {
    let version = body.version;
    let r = b.save_snapshot(&exchange, &id, body.into_snapshot()).await;
    aggregate_answer(r.map(|()| snapshot_json(&exchange, &id, version)))
}
