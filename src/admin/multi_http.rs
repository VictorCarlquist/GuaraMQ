//! Admin/observability endpoints of a Multi-Raft node.
//!
//! | Route | Content |
//! |---|---|
//! | `GET /health` | `ok` |
//! | `GET /admin/cluster` | Per group: leader, term, role, log/applied index; event cache and router counters |
//! | `GET /admin/placement/{name}` | Hash tag, owning group and its current leader |
//! | `GET /keda/queues/{name}` | Queue metrics from the owning group's leader (any node answers; 404 unknown queue, 503 no leader) |
//! | `GET /api/queues/{vhost}/{name}` | The same, in the RabbitMQ management format KEDA's `rabbitmq` scaler reads |
//! | `GET /metrics` | Prometheus: group leadership/terms, cache, router, queues led here |
//! | `POST /admin/groups/{g}/transfer-leader/{node}` | Manual leadership hand-over (sent to the group leader) |
//! | `GET /admin/queues` | Metrics of every queue, from each group's leader (503 if a group has none) |
//! | `PATCH /admin/exchanges/{x}/config` | Runtime arguments (codecs, segment size, retention), applied by the owning group's leader |
//! | `POST /admin/queues/{q}/redrive` | DLQ redrive on the owning group's leader (`{"aggregate_id": ...}` optional) |
//! | `GET /admin/exchanges/{x}/aggregates/{id}`, `PUT .../snapshot` | An aggregate, read and written on the owning group's leader |
//! | `GET /admin/exchanges/{x}/storage`, `POST .../storage/accept-loss` | This node's replica integrity |
//! | `GET/PUT/DELETE /admin/consumer-groups...` | Stream consumer groups of every Raft group (served by each group's leader) |
//! | `POST /admin/backup`, `GET /admin/backups` | Backup of every group from this node's replicas (`<backup-dir>/<name>/group-<g>`) |
//!
//! Plus the dashboard (`/ui` and its read-only APIs, see `admin::dashboard`).

use crate::cluster::multi::node::MultiNode;
use crate::cluster::multi::placement;
use crate::admin::dashboard::{DashboardBackend, is_internal_exchange, is_listed_exchange};
use crate::cluster::multi::bus::{AdminOp, AdminResult};
use crate::core::CoreError;
use crate::core::api::BrokerApi;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use openraft::async_runtime::WatchReceiver;
use serde_json::json;
use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::net::TcpListener;

pub async fn run(
    listener: TcpListener,
    node: Arc<MultiNode>,
    auth: Option<Arc<crate::auth::Auth>>,
    tls: Option<Arc<tokio_rustls::rustls::ServerConfig>>,
) -> std::io::Result<()> {
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/admin/cluster", get(cluster))
        .route("/admin/placement/{name}", get(placement_of))
        .route("/keda/queues/{name}", get(keda_queue))
        .route("/api/queues/{vhost}/{name}", get(rabbitmq_queue))
        .route("/metrics", get(metrics))
        .route("/admin/groups/{g}/transfer-leader/{to}", post(transfer))
        .route("/admin/queues", get(list_queues))
        .route("/admin/queues/{q}/redrive", post(redrive))
        .route("/admin/exchanges/{x}/config", patch(configure_exchange))
        .route("/admin/exchanges/{x}/aggregates/{id}", get(read_aggregate))
        .route("/admin/exchanges/{x}/aggregates/{id}/snapshot", axum::routing::put(put_snapshot))
        .route("/admin/exchanges/{x}/storage", get(storage))
        .route("/admin/exchanges/{x}/storage/accept-loss", post(accept_loss))
        .route("/admin/backup", post(run_backup))
        .route("/admin/backups", get(list_backups))
        .route("/admin/consumer-groups", get(list_groups))
        .route("/admin/consumer-groups/{g}/offsets", axum::routing::put(reset_group))
        .route("/admin/consumer-groups/{g}", axum::routing::delete(delete_group))
        .with_state(node.clone());
    let members = crate::admin::membership_http::groups_router(Arc::new(NodeGroups(node.clone())));
    let ui = crate::admin::dashboard::router(Arc::new(MultiBackend(node)));
    let app = crate::auth::http::protect(app.merge(members).merge(ui), auth);
    crate::tls::serve_http(listener, app, tls).await
}

struct NodeGroups(Arc<MultiNode>);

impl crate::admin::membership_http::GroupResolver for NodeGroups {
    fn me(&self) -> crate::cluster::raft_node::NodeId {
        self.0.me
    }
    fn book(&self) -> crate::cluster::membership::PeerBook {
        self.0.book.clone()
    }
    fn liveness(&self) -> std::time::Duration {
        self.0.liveness
    }
    fn raft(&self, group: u32) -> Option<crate::cluster::raft_node::GuaraRaft> {
        self.0.slots.get(group as usize).map(|s| s.raft.clone())
    }
}

fn groups_json(n: &MultiNode) -> Vec<serde_json::Value> {
    n.slots
        .iter()
        .map(|s| {
            let m = s.raft.metrics().borrow_watched().clone();
            json!({
                "group": s.id,
                // Leader known to peers when the group is not replicated here.
                "leader": s.current_leader(),
                "replicated_here": s.is_member(),
                "voters": m.membership_config.membership().voter_ids().collect::<Vec<_>>(),
                "term": m.current_term,
                "state": format!("{:?}", m.state),
                "last_log_index": m.last_log_index,
                "applied_index": m.last_applied.map(|l| l.index),
                "serving_here": s.leader_broker().is_some(),
            })
        })
        .collect()
}

async fn cluster(State(n): State<Arc<MultiNode>>) -> Response {
    let (entries, bytes, evicted) = n.router.cache.stats();
    let st = &n.router.stats;
    Json(json!({
        "mode": "multi-raft",
        "node_id": n.me,
        "groups": groups_json(&n),
        "event_cache": {"entries": entries, "bytes": bytes, "evicted": evicted},
        "router": {
            "local": st.local.load(Ordering::Relaxed),
            "forwarded": st.forwarded.load(Ordering::Relaxed),
            "retries": st.retries.load(Ordering::Relaxed),
            "resubscribed": st.resubscribed.load(Ordering::Relaxed),
            "replica_waits": st.replica_waits.load(Ordering::Relaxed),
        },
    }))
    .into_response()
}

async fn placement_of(State(n): State<Arc<MultiNode>>, Path(name): Path<String>) -> Response {
    let g = n.router.placement.group_of(&name);
    let leader = n.slots[g as usize].current_leader();
    Json(json!({"name": name, "tag": placement::tag(&name), "group": g, "leader": leader})).into_response()
}

async fn keda_queue(State(n): State<Arc<MultiNode>>, Path(name): Path<String>) -> Response {
    match n.router.queue_metrics_checked(&name).await {
        Ok(Some(m)) => Json(m).into_response(),
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({"error": format!("fila '{name}' não encontrada")}))).into_response(),
        // Never 0 without a leader: KEDA keeps the current replica count.
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error": format!("fila '{name}' indisponível: {e}")})),
        )
            .into_response(),
    }
}

/// The subset of the RabbitMQ management API that KEDA's `rabbitmq` scaler
/// reads, as on a single node (`messages_ready` = active aggregates).
async fn rabbitmq_queue(State(n): State<Arc<MultiNode>>, Path((vhost, name)): Path<(String, String)>) -> Response {
    match n.router.queue_metrics_checked(&name).await {
        Ok(Some(m)) => Json(json!({
            "name": name,
            "vhost": vhost,
            "messages_ready": m.active_aggregates,
            "messages": m.active_aggregates,
            "messages_unacknowledged": m.in_flight,
            "consumers": m.consumers,
            "message_stats": {"publish_details": {"rate": 0.0}},
        }))
        .into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "Object Not Found", "reason": "Not Found"})),
        )
            .into_response(),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error": "Service Unavailable", "reason": e.to_string()})),
        )
            .into_response(),
    }
}

async fn transfer(State(n): State<Arc<MultiNode>>, Path((g, to)): Path<(u32, u64)>) -> Response {
    let Some(slot) = n.slots.get(g as usize) else {
        return (StatusCode::NOT_FOUND, Json(json!({"error": "unknown group"}))).into_response();
    };
    if slot.current_leader() != Some(n.me) {
        return (
            StatusCode::CONFLICT,
            Json(json!({"error": "not the leader of this group", "leader": slot.current_leader()})),
        )
            .into_response();
    }
    match slot.raft.trigger().transfer_leader(to).await {
        Ok(()) => Json(json!({"group": g, "transfer_to": to})).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

async fn metrics(State(n): State<Arc<MultiNode>>) -> Response {
    let mut out = String::new();
    let _ = writeln!(out, "# TYPE broker_raft_group_leader gauge");
    let _ = writeln!(out, "# TYPE broker_raft_group_term gauge");
    let mut led = 0;
    for s in &n.slots {
        let m = s.raft.metrics().borrow_watched().clone();
        let here = (m.current_leader == Some(n.me)) as u8;
        led += here as usize;
        let _ = writeln!(out, "broker_raft_group_leader{{group=\"{}\"}} {here}", s.id);
        let _ = writeln!(out, "broker_raft_group_term{{group=\"{}\"}} {}", s.id, m.current_term);
    }
    let _ = writeln!(out, "# TYPE broker_raft_groups_led gauge");
    let _ = writeln!(out, "broker_raft_groups_led {led}");
    let (entries, bytes, evicted) = n.router.cache.stats();
    let _ = writeln!(out, "# TYPE broker_event_cache_bytes gauge\nbroker_event_cache_bytes {bytes}");
    let _ = writeln!(out, "# TYPE broker_event_cache_entries gauge\nbroker_event_cache_entries {entries}");
    let _ = writeln!(out, "# TYPE broker_event_cache_evicted_total counter\nbroker_event_cache_evicted_total {evicted}");
    let st = &n.router.stats;
    for (name, v) in [
        ("broker_router_forwarded_total", st.forwarded.load(Ordering::Relaxed)),
        ("broker_router_local_total", st.local.load(Ordering::Relaxed)),
        ("broker_router_retries_total", st.retries.load(Ordering::Relaxed)),
        ("broker_router_resubscribed_total", st.resubscribed.load(Ordering::Relaxed)),
        ("broker_router_replica_waits_total", st.replica_waits.load(Ordering::Relaxed)),
    ] {
        let _ = writeln!(out, "# TYPE {name} counter\n{name} {v}");
    }
    let _ = writeln!(out, "# TYPE broker_queue_active_aggregates gauge");
    for s in &n.slots {
        if let Some(b) = s.leader_broker() {
            for q in b.all_queue_metrics() {
                let _ = writeln!(
                    out,
                    "broker_queue_active_aggregates{{queue=\"{}\",group=\"{}\"}} {}",
                    q.queue.replace('"', "\\\""),
                    s.id,
                    q.active_aggregates
                );
            }
        }
    }
    use crate::storage::memory;
    let _ = writeln!(out, "# TYPE broker_memory_anon_rss_bytes gauge\nbroker_memory_anon_rss_bytes {}", memory::rss_bytes());
    let _ = writeln!(
        out,
        "# TYPE broker_memory_high_watermark_bytes gauge\nbroker_memory_high_watermark_bytes {}",
        memory::watermark()
    );
    let _ = writeln!(
        out,
        "# TYPE broker_memory_circuit_breaker_tripped gauge\nbroker_memory_circuit_breaker_tripped {}",
        memory::is_tripped() as u8
    );
    crate::storage::connectors::fs_log::cold_cache::write_metrics(&mut out);
    crate::storage::io_lanes::write_metrics(&mut out);
    crate::cluster::raft_wal::write_metrics(&mut out);
    crate::cluster::raft_pipeline::write_metrics(&mut out);
    crate::storage::connectors::fs_log::batch_cache::write_metrics(&mut out);
    crate::alloc_stats::write_metrics(&mut out);
    ([("content-type", "text/plain; version=0.0.4")], out).into_response()
}

#[derive(serde::Deserialize, Default)]
struct RedriveBody {
    aggregate_id: Option<String>,
}

async fn redrive(
    State(n): State<Arc<MultiNode>>,
    Path(q): Path<String>,
    body: Option<Json<RedriveBody>>,
) -> Response {
    let agg = body.and_then(|Json(b)| b.aggregate_id);
    let g = n.router.placement.group_of(&q);
    match n
        .router
        .admin(g, AdminOp::Redrive { queue: q.clone(), aggregate: agg.clone() })
        .await
    {
        Ok(AdminResult::Count(c)) => Json(json!({"queue": q, "aggregate_id": agg, "redriven_aggregates": c})).into_response(),
        Ok(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "unexpected reply"}))).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

/// Physical logs of an exchange in this node's replica of its group.
async fn physical_of(n: &MultiNode, exchange: &str) -> Result<Vec<String>, CoreError> {
    let g = n.router.placement.group_of(exchange);
    let topo = n.slots[g as usize]
        .local
        .topology
        .load()
        .await
        .map_err(|e| CoreError::Internal(e.to_string()))?;
    let prefix = format!("{exchange}~p");
    let mut parts: Vec<(usize, String)> = topo
        .exchanges
        .iter()
        .filter_map(|e| {
            e.name
                .strip_prefix(&prefix)
                .and_then(|i| i.parse::<usize>().ok())
                .map(|i| (i, e.name.clone()))
        })
        .collect();
    parts.sort();
    if !parts.is_empty() {
        return Ok(parts.into_iter().map(|(_, n)| n).collect());
    }
    if topo.exchanges.iter().any(|e| e.name == exchange) || exchange.is_empty() {
        return Ok(vec![exchange.to_string()]);
    }
    Err(CoreError::NotFound(format!("no exchange '{exchange}'")))
}

/// The lists `op` returns on the leader of every Raft group, as one. An
/// error if a group does not answer: a partial list would look complete.
async fn from_every_group(n: &MultiNode, op: AdminOp) -> Result<Vec<serde_json::Value>, String> {
    let mut all = Vec::new();
    for g in 0..n.slots.len() as u32 {
        match n.router.admin(g, op.clone()).await {
            Ok(AdminResult::Json(s)) => {
                if let Ok(serde_json::Value::Array(v)) = serde_json::from_str(&s) {
                    all.extend(v);
                }
            }
            Ok(_) => {}
            Err(e) => return Err(format!("grupo {g}: {e}")),
        }
    }
    Ok(all)
}

/// Consumer groups of every Raft group.
async fn list_groups(State(n): State<Arc<MultiNode>>) -> Response {
    match from_every_group(&n, AdminOp::ConsumerGroups).await {
        Ok(all) => Json(json!({"groups": all})).into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"error": e}))).into_response(),
    }
}

async fn list_queues(State(n): State<Arc<MultiNode>>) -> Response {
    match from_every_group(&n, AdminOp::Queues).await {
        Ok(all) => Json(all).into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"error": e}))).into_response(),
    }
}

async fn configure_exchange(
    State(n): State<Arc<MultiNode>>,
    Path(exchange): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> Response {
    let changes = match crate::admin::http::json_args(&body) {
        Ok(a) => a,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({"error": e}))).into_response(),
    };
    let g = n.router.placement.group_of(&exchange);
    let (code, body) = match n.router.admin(g, AdminOp::ConfigureExchange { exchange, changes }).await {
        Ok(AdminResult::Json(s)) => (StatusCode::OK, serde_json::from_str(&s).unwrap_or_default()),
        Ok(_) => (StatusCode::INTERNAL_SERVER_ERROR, json!({"error": "unexpected reply"})),
        Err(CoreError::NotFound(m)) => (StatusCode::NOT_FOUND, json!({"error": m})),
        Err(CoreError::PreconditionFailed(m)) => (StatusCode::BAD_REQUEST, json!({"error": m})),
        Err(e @ CoreError::NotLeader(_)) => (StatusCode::SERVICE_UNAVAILABLE, json!({"error": e.to_string()})),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, json!({"error": e.to_string()})),
    };
    (code, Json(body)).into_response()
}

/// Runs an aggregate operation on the leader of the exchange's group.
async fn on_leader(n: &MultiNode, exchange: &str, op: AdminOp) -> Response {
    let r = match n.router.admin(n.router.placement.group_of(exchange), op).await {
        Ok(AdminResult::Json(s)) => serde_json::from_str(&s).map_err(|e| CoreError::Internal(e.to_string())),
        Ok(_) => Err(CoreError::Internal("unexpected reply".into())),
        Err(e) => Err(e),
    };
    crate::admin::http::aggregate_answer(r)
}

async fn read_aggregate(
    State(n): State<Arc<MultiNode>>,
    Path((exchange, aggregate)): Path<(String, String)>,
    axum::extract::Query(q): axum::extract::Query<crate::admin::http::ReadAggregateQuery>,
) -> Response {
    let (from_version, limit) = (q.from_version, q.limit());
    on_leader(&n, &exchange.clone(), AdminOp::ReadAggregate { exchange, aggregate, from_version, limit }).await
}

async fn put_snapshot(
    State(n): State<Arc<MultiNode>>,
    Path((exchange, aggregate)): Path<(String, String)>,
    Json(body): Json<crate::admin::http::SnapshotBody>,
) -> Response {
    let snapshot = body.into_snapshot();
    on_leader(&n, &exchange.clone(), AdminOp::SaveSnapshot { exchange, aggregate, snapshot }).await
}

async fn reset_group(
    State(n): State<Arc<MultiNode>>,
    Path(group): Path<String>,
    Json(r): Json<crate::admin::http::ResetReq>,
) -> Response {
    let start = match crate::admin::http::start_of(&r.offset) {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    };
    let g = n.router.placement.group_of(&r.exchange);
    let op = AdminOp::ResetConsumerGroup { group, exchange: r.exchange, partition: r.partition, start };
    match n.router.admin(g, op).await {
        Ok(_) => list_groups(State(n)).await,
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

async fn delete_group(
    State(n): State<Arc<MultiNode>>,
    Path(group): Path<String>,
    axum::extract::Query(q): axum::extract::Query<crate::admin::http::GroupExchange>,
) -> Response {
    let g = n.router.placement.group_of(&q.exchange);
    match n.router.admin(g, AdminOp::DeleteConsumerGroup { group: group.clone(), exchange: q.exchange }).await {
        Ok(_) => Json(json!({"deleted": group})).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
    }
}

async fn run_backup(
    State(n): State<Arc<MultiNode>>,
    body: Option<Json<crate::admin::http::BackupReq>>,
) -> Response {
    let name = body.and_then(|Json(r)| r.name).unwrap_or_else(|| "default".into());
    match n.backup(&name).await {
        Ok(groups) => Json(json!({
            "name": name,
            "node": n.me,
            "groups": groups.iter().map(|(g, r)| json!({"group": g, "report": r})).collect::<Vec<_>>(),
        }))
        .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"error": e}))).into_response(),
    }
}

async fn list_backups(State(n): State<Arc<MultiNode>>) -> Response {
    match &n.backup_dir {
        Some(root) => Json(json!({"backups": crate::backup::list(root)})).into_response(),
        None => (StatusCode::BAD_REQUEST, Json(json!({"error": "backups desativados: inicie o broker com --backup-dir <diretório>"}))).into_response(),
    }
}

async fn storage(State(n): State<Arc<MultiNode>>, Path(x): Path<String>) -> Response {
    let parts = match physical_of(&n, &x).await {
        Ok(p) => p,
        Err(e) => return (StatusCode::NOT_FOUND, Json(json!({"error": e.to_string()}))).into_response(),
    };
    let mut out = Vec::new();
    for p in parts {
        let store = &n.slots[n.router.placement.group_of(&p) as usize].local.events;
        let h = store.storage_health(&p).await.ok().flatten();
        out.push(match h {
            Some(h) => json!({"exchange": p, "state": h.state, "lost": h.lost, "summaries_pending": h.summaries_pending}),
            None => json!({"exchange": p, "state": "untracked"}),
        });
    }
    Json(json!({"exchange": x, "node": n.me, "partitions": out})).into_response()
}

async fn accept_loss(State(n): State<Arc<MultiNode>>, Path(x): Path<String>) -> Response {
    let parts = match physical_of(&n, &x).await {
        Ok(p) => p,
        Err(e) => return (StatusCode::NOT_FOUND, Json(json!({"error": e.to_string()}))).into_response(),
    };
    let mut out = Vec::new();
    for p in parts {
        let store = &n.slots[n.router.placement.group_of(&p) as usize].local.events;
        match store.accept_data_loss(&p).await {
            Ok(h) => out.push(json!({"exchange": p, "state": h.state})),
            Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({"error": e.to_string()}))).into_response(),
        }
    }
    Json(json!({"exchange": x, "partitions": out})).into_response()
}

/// Dashboard backend of a Multi-Raft node: topology and logs from this
/// node's replica of each group (any node answers), queue state from the
/// owning group's leader.
pub struct MultiBackend(pub Arc<MultiNode>);

#[async_trait::async_trait]
impl DashboardBackend for MultiBackend {
    async fn overview(&self) -> serde_json::Value {
        let n = &self.0;
        let mut exchanges = Vec::new();
        let mut internal_exchanges = Vec::new();
        let mut queues = Vec::new();
        for slot in &n.slots {
            let Ok(topo) = slot.local.topology.load().await else { continue };
            let leader = slot.current_leader();
            for e in topo.exchanges.iter().filter(|e| !e.name.contains('~')) {
                let parts = physical_of(n, &e.name).await.unwrap_or_else(|_| vec![e.name.clone()]);
                let mut head = 0;
                let mut state = "healthy".to_string();
                for p in &parts {
                    head += slot.local.events.latest_global_offset(p).await.unwrap_or(0);
                    if let Ok(Some(h)) = slot.local.events.storage_health(p).await
                        && h.state != "healthy"
                    {
                        state = h.state;
                    }
                }
                let entry = json!({
                    "name": e.name,
                    "kind": e.kind.to_string(),
                    "durable": e.durable,
                    "arguments": crate::admin::dashboard::args_text(&e.arguments),
                    "partitions": parts.len(),
                    "head": head,
                    "storage": state,
                    "group": slot.id,
                    "leader": leader,
                });
                if is_internal_exchange(&e.name) {
                    internal_exchanges.push(entry);
                } else {
                    exchanges.push(entry);
                }
            }
            for q in &topo.queues {
                let metrics = n.router.queue_metrics(&q.name).await;
                let bindings: Vec<serde_json::Value> = topo
                    .bindings
                    .iter()
                    .filter(|b| b.queue == q.name)
                    .map(|b| {
                        (
                            crate::core::broker::logical_name(&b.exchange).to_string(),
                            b.binding_key.clone(),
                            crate::admin::dashboard::args_text(&b.arguments),
                        )
                    })
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .map(|(x, k, a)| json!({"exchange": x, "key": k, "arguments": a}))
                    .collect();
                queues.push(json!({
                    "name": q.name,
                    "durable": q.durable,
                    "arguments": crate::admin::dashboard::args_text(&q.arguments),
                    "metrics": metrics,
                    "bindings": bindings,
                    "group": slot.id,
                    "leader": leader,
                }));
            }
        }
        json!({
            "mode": "multi-raft",
            "node_id": n.me,
            "groups": groups_json(n),
            "exchanges": exchanges,
            "internal_exchanges": internal_exchanges,
            "queues": queues,
        })
    }

    async fn physical(&self, exchange: &str) -> Result<Vec<String>, CoreError> {
        physical_of(&self.0, exchange).await
    }

    async fn physical_for_aggregate(&self, exchange: &str, aggregate: &str) -> Result<String, CoreError> {
        let parts = physical_of(&self.0, exchange).await?;
        Ok(if parts.len() > 1 {
            parts[crate::core::broker::partition_of(aggregate, parts.len())].clone()
        } else {
            parts[0].clone()
        })
    }

    /// The leader says how far the log goes, and this node's copy catches up.
    async fn confirm_reads(&self, exchange: &str) -> Result<(), CoreError> {
        let g = self.0.router.placement.group_of(exchange);
        let slot = &self.0.slots[g as usize];
        if !slot.is_member() {
            let nodes = slot.current_leader().map_or("the nodes that do".to_string(), |l| format!("node {l}"));
            return Err(CoreError::NotLeader(format!("this node does not replicate raft group {g}: ask {nodes}")));
        }
        let index = match self.0.router.admin(g, AdminOp::ReadIndex).await? {
            AdminResult::Count(i) => i,
            _ => return Err(CoreError::Internal("unexpected reply".into())),
        };
        slot.raft
            .wait(Some(crate::cluster::metadata_group::CONFIRM_READS))
            .applied_index_at_least(Some(index), "confirmed read")
            .await
            .map(|_| ())
            .map_err(|_| CoreError::NotLeader(format!("this node is behind in raft group {g}")))
    }

    fn store(&self, physical: &str) -> Arc<dyn crate::storage::traits::EventLogStore> {
        let g = self.0.router.placement.group_of(physical);
        self.0.slots[g as usize].local.events.clone()
    }

    async fn inspect(&self, queue: &str, limit: usize) -> Result<crate::queue::inspect::QueueInspection, CoreError> {
        let g = self.0.router.placement.group_of(queue);
        match self.0.router.admin(g, AdminOp::Inspect { queue: queue.into(), limit }).await? {
            AdminResult::Inspection(i) => Ok(i),
            _ => Err(CoreError::Internal("unexpected reply".into())),
        }
    }

    async fn pending(
        &self,
        queue: &str,
        aggregate: Option<String>,
        skip: usize,
        limit: usize,
    ) -> Result<crate::queue::inspect::PendingPage, CoreError> {
        let g = self.0.router.placement.group_of(queue);
        match self
            .0
            .router
            .admin(g, AdminOp::Pending { queue: queue.into(), aggregate, skip, limit })
            .await?
        {
            AdminResult::Pending(p) => Ok(p),
            _ => Err(CoreError::Internal("unexpected reply".into())),
        }
    }

    async fn sample(&self) -> (Vec<crate::queue::metrics::QueueMetricsSnapshot>, Vec<(String, u64)>) {
        let n = &self.0;
        let mut queues = Vec::new();
        let mut heads = Vec::new();
        for slot in &n.slots {
            let Ok(topo) = slot.local.topology.load().await else { continue };
            for e in topo.exchanges.iter().filter(|e| is_listed_exchange(&e.name, false)) {
                let mut head = 0;
                for p in physical_of(n, &e.name).await.unwrap_or_else(|_| vec![e.name.clone()]) {
                    head += slot.local.events.latest_global_offset(&p).await.unwrap_or(0);
                }
                heads.push((e.name.clone(), head));
            }
            // Groups led here answer in-process; the others over the bus.
            if let Some(b) = slot.leader_broker() {
                queues.extend(b.all_queue_metrics());
            } else {
                for q in &topo.queues {
                    if let Some(m) = n.router.queue_metrics(&q.name).await {
                        queues.push(m);
                    }
                }
            }
        }
        (queues, heads)
    }

    async fn purge(&self, queue: &str) -> Result<u32, CoreError> {
        let g = self.0.router.placement.group_of(queue);
        match self.0.router.admin(g, AdminOp::Purge { queue: queue.into() }).await? {
            AdminResult::Count(c) => Ok(c as u32),
            _ => Err(CoreError::Internal("unexpected reply".into())),
        }
    }
}

