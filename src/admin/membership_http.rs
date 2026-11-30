//! Raft membership endpoints.
//!
//! Single group (served by the leader's admin, reached through the proxy):
//!
//! | Route | Effect |
//! |---|---|
//! | `GET /admin/cluster/members` | Leader, voters, learners and node addresses |
//! | `POST /admin/cluster/members` | `{"node_id", "raft", "amqp", "admin", "grpc"}`: 202, then (in the background) learner, catch-up, promotion; progress in `GET` |
//! | `DELETE /admin/cluster/members/{id}` | Remove (refused without a live majority left) |
//! | `POST /admin/cluster/members/{id}/resync` | The node leaves, wipes its replica on restart and rejoins |
//!
//! Multi-Raft: the same under `/admin/groups/{g}/members` on any node.

use crate::cluster::membership::{self, PeerBook};
use crate::cluster::raft_node::{GroupId, GuaraRaft, NodeId, PeerInfo};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

/// Resolves the Raft instance of a group on this node.
pub trait GroupResolver: Send + Sync {
    fn me(&self) -> NodeId;
    fn book(&self) -> PeerBook;
    fn liveness(&self) -> Duration;
    fn raft(&self, group: GroupId) -> Option<GuaraRaft>;
}

/// Single-group resolver.
pub struct Single {
    pub raft: GuaraRaft,
    pub me: NodeId,
    pub book: PeerBook,
    pub liveness: Duration,
}

impl GroupResolver for Single {
    fn me(&self) -> NodeId {
        self.me
    }
    fn book(&self) -> PeerBook {
        self.book.clone()
    }
    fn liveness(&self) -> Duration {
        self.liveness
    }
    fn raft(&self, group: GroupId) -> Option<GuaraRaft> {
        (group == 0).then(|| self.raft.clone())
    }
}

type Ctl = Arc<dyn GroupResolver>;

#[derive(Deserialize)]
pub struct AddReq {
    pub node_id: NodeId,
    pub raft: String,
    #[serde(default)]
    pub amqp: String,
    #[serde(default)]
    pub admin: String,
    #[serde(default)]
    pub grpc: String,
}

fn bad(code: StatusCode, e: impl ToString) -> Response {
    (code, Json(json!({"error": e.to_string()}))).into_response()
}

#[allow(clippy::result_large_err)]
fn raft_of(c: &Ctl, g: GroupId) -> Result<GuaraRaft, Response> {
    c.raft(g).ok_or_else(|| bad(StatusCode::NOT_FOUND, format!("grupo {g} inexistente")))
}

async fn list(c: &Ctl, g: GroupId) -> Response {
    let raft = match raft_of(c, g) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let mut m = membership::members(&raft);
    let here = m.nodes.contains_key(&c.me());
    if !here {
        // Not replicated here: ask a node that replicates the group.
        if let Some(remote) = membership::remote_members(&c.book(), c.me(), g).await {
            m = remote;
        }
    }
    let ops: Vec<serde_json::Value> = OPS
        .lock()
        .unwrap()
        .iter()
        .filter(|((og, _), _)| *og == g)
        .map(|((_, id), st)| json!({"node": id, "status": st}))
        .collect();
    Json(json!({
        "group": g,
        "node": c.me(),
        "replicated_here": here,
        "members": m,
        "operations": ops,
    }))
    .into_response()
}

/// Background additions started here: `(group, node) -> status`.
static OPS: std::sync::Mutex<std::collections::BTreeMap<(GroupId, NodeId), String>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

async fn add(c: &Ctl, g: GroupId, req: AddReq) -> Response {
    let raft = match raft_of(c, g) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let info = PeerInfo {
        raft: req.raft,
        amqp: req.amqp,
        admin: req.admin,
        grpc: req.grpc,
    };
    let id = req.node_id;
    {
        let mut ops = OPS.lock().unwrap();
        if ops.get(&(g, id)).is_some_and(|s| s == "adding") {
            return (StatusCode::ACCEPTED, Json(json!({"group": g, "node": id, "status": "adding"}))).into_response();
        }
        ops.insert((g, id), "adding".into());
    }
    tracing::warn!(target: "audit", group = g, node = id, "raft membership: node addition requested");
    let (me, book) = (c.me(), c.book());
    tokio::spawn(async move {
        let status = match membership::add_via_leader(&raft, me, g, &book, id, info).await {
            Ok(()) => "voter".to_string(),
            Err(e) => format!("falhou: {e}"),
        };
        tracing::info!(group = g, node = id, %status, "raft membership: addition finished");
        OPS.lock().unwrap().insert((g, id), status);
    });
    (StatusCode::ACCEPTED, Json(json!({"group": g, "node": id, "status": "adding"}))).into_response()
}

async fn remove(c: &Ctl, g: GroupId, id: NodeId) -> Response {
    let raft = match raft_of(c, g) {
        Ok(r) => r,
        Err(e) => return e,
    };
    match membership::remove_via_leader(&raft, c.me(), g, &c.book(), id, c.liveness()).await {
        Ok(()) => {
            tracing::warn!(target: "audit", group = g, node = id, "raft membership: node removed");
            list(c, g).await
        }
        Err(e) => bad(StatusCode::CONFLICT, e),
    }
}

async fn resync(c: &Ctl, g: GroupId, id: NodeId) -> Response {
    match membership::order_resync(&c.book(), id, g).await {
        Ok(()) => {
            tracing::warn!(target: "audit", group = g, node = id, "raft membership: resync ordered");
            Json(json!({"group": g, "node": id, "resync": "started"})).into_response()
        }
        Err(e) => bad(StatusCode::CONFLICT, e),
    }
}

/// `/admin/cluster/members` (single group, group 0).
pub fn single_router(ctl: Ctl) -> Router {
    Router::new()
        .route(
            "/admin/cluster/members",
            get(|State(c): State<Ctl>| async move { list(&c, 0).await })
                .post(|State(c): State<Ctl>, Json(r): Json<AddReq>| async move { add(&c, 0, r).await }),
        )
        .route(
            "/admin/cluster/members/{id}",
            axum::routing::delete(|State(c): State<Ctl>, Path(id): Path<NodeId>| async move { remove(&c, 0, id).await }),
        )
        .route(
            "/admin/cluster/members/{id}/resync",
            post(|State(c): State<Ctl>, Path(id): Path<NodeId>| async move { resync(&c, 0, id).await }),
        )
        .with_state(ctl)
}

/// `/admin/groups/{g}/members` (Multi-Raft).
pub fn groups_router(ctl: Ctl) -> Router {
    Router::new()
        .route(
            "/admin/groups/{g}/members",
            get(|State(c): State<Ctl>, Path(g): Path<GroupId>| async move { list(&c, g).await }).post(
                |State(c): State<Ctl>, Path(g): Path<GroupId>, Json(r): Json<AddReq>| async move { add(&c, g, r).await },
            ),
        )
        .route(
            "/admin/groups/{g}/members/{id}",
            axum::routing::delete(|State(c): State<Ctl>, Path((g, id)): Path<(GroupId, NodeId)>| async move {
                remove(&c, g, id).await
            }),
        )
        .route(
            "/admin/groups/{g}/members/{id}/resync",
            post(|State(c): State<Ctl>, Path((g, id)): Path<(GroupId, NodeId)>| async move { resync(&c, g, id).await }),
        )
        .with_state(ctl)
}
