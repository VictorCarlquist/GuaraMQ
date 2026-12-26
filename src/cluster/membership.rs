//! Dynamic Raft membership: add / remove / resync replicas at runtime.
//!
//! - **Add**: the node joins as a *learner* (it catches up through the
//!   snapshot by reference and log replication without counting for the
//!   quorum), then is promoted to voter. One voter changes per step, so no
//!   joint configuration is needed.
//! - **Remove**: refused when the remaining voters would not hold a live
//!   majority (the cluster must keep committing after the change).
//! - **Resync**: a replica whose local data has a hole (lost segment) cannot
//!   be repaired in place without risking committed entries. It is removed
//!   from the membership, wipes its group data on the next start (marker
//!   file) and rejoins as a fresh learner: the snapshot brings it back, then
//!   it is promoted again. Triggered automatically by the replica's own
//!   integrity check or by the operator.
//! - **Join**: a node starting with empty Raft state asks the peers to be
//!   added; only the leader acts, and only for node ids the cluster already
//!   knows (static peers or any past membership). New ids are added by the
//!   operator (`POST /admin/cluster/members`).
//!
//! The peer book (`PeerBook`) follows the replicated membership, so nodes
//! added at runtime are reachable for snapshot fetches, the broker bus and
//! client redirects.

use crate::cluster::raft_node::{GroupId, GuaraRaft, NodeId, PeerInfo};
use openraft::ChangeMembers;
use openraft::async_runtime::WatchReceiver;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

/// Every peer this node knows about: the static `--raft-peers` plus each
/// node that ever appeared in a membership of any group.
pub type PeerBook = Arc<RwLock<BTreeMap<NodeId, PeerInfo>>>;

/// Upper bound of one membership change (it needs a quorum of the new
/// configuration).
const CHANGE_TIMEOUT: Duration = Duration::from_secs(15);

pub fn new_book(peers: &BTreeMap<NodeId, PeerInfo>) -> PeerBook {
    Arc::new(RwLock::new(peers.clone()))
}

/// Keeps `book` up to date with the membership of `raft`.
pub fn track(raft: GuaraRaft, book: PeerBook) {
    tokio::spawn(async move {
        let mut metrics = raft.metrics();
        loop {
            {
                let m = metrics.borrow_watched();
                let mut b = book.write().unwrap();
                for (id, node) in m.membership_config.membership().nodes() {
                    if b.get(id) != Some(node) {
                        b.insert(*id, node.clone());
                    }
                }
            }
            if metrics.changed().await.is_err() {
                return;
            }
        }
    });
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Members {
    pub leader: Option<NodeId>,
    pub voters: Vec<NodeId>,
    pub learners: Vec<NodeId>,
    pub nodes: BTreeMap<NodeId, PeerInfo>,
}

pub fn members(raft: &GuaraRaft) -> Members {
    let m = raft.metrics().borrow_watched().clone();
    let mem = m.membership_config.membership();
    Members {
        leader: m.current_leader,
        voters: mem.voter_ids().collect(),
        learners: mem.non_write_voter_ids().collect(),
        nodes: mem.nodes().map(|(k, v)| (*k, v.clone())).collect(),
    }
}

fn is_leader(raft: &GuaraRaft, me: NodeId) -> bool {
    let m = raft.metrics().borrow_watched().clone();
    m.current_leader == Some(me) && m.state == openraft::ServerState::Leader
}

/// How many of `voters` are live, counting only acks of heartbeats the leader
/// sent *after* this call started (the leader itself always counts). A recent
/// ack is not enough: a node that crashed a moment ago still has one, and
/// removing a voter on its account leaves a configuration that can never
/// commit. Returns as soon as `needed` voters confirmed, otherwise after
/// `window` (an election timeout: a live voter acks many heartbeats meanwhile).
async fn confirmed_live(raft: &GuaraRaft, me: NodeId, voters: &[NodeId], needed: usize, window: Duration) -> usize {
    use openraft::Instant;
    let start = std::time::Instant::now();
    loop {
        let since_start = start.elapsed();
        let m = raft.metrics().borrow_watched().clone();
        let acked_after_start = |id: &NodeId| {
            m.heartbeat
                .as_ref()
                .and_then(|hb| hb.get(id))
                .and_then(|at| at.as_ref())
                .is_some_and(|at| at.elapsed() < since_start)
        };
        let live = voters.iter().filter(|v| **v == me || acked_after_start(v)).count();
        if live >= needed || since_start >= window {
            return live;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Adds `id` as a learner (blocks until it caught up), then promotes it.
pub async fn add(raft: &GuaraRaft, me: NodeId, id: NodeId, info: PeerInfo) -> Result<Members, String> {
    if !is_leader(raft, me) {
        return Err("este nó não é o líder do grupo".into());
    }
    let cur = members(raft);
    if cur.voters.contains(&id) {
        return Ok(cur);
    }
    if cur.nodes.get(&id).is_some_and(|n| *n != info) {
        // Address change of a known node: re-register it.
        raft.change_membership(ChangeMembers::SetNodes(BTreeMap::from([(id, info.clone())])), true)
            .await
            .map_err(|e| e.to_string())?;
    }
    tracing::info!(node = id, "membership: adicionando learner (aguardando alcançar o líder)");
    raft.add_learner(id, info, true).await.map_err(|e| e.to_string())?;
    tokio::time::timeout(CHANGE_TIMEOUT, raft.change_membership(ChangeMembers::AddVoterIds(BTreeSet::from([id])), false))
        .await
        .map_err(|_| "a promoção não foi confirmada a tempo".to_string())?
        .map_err(|e| e.to_string())?;
    tracing::info!(node = id, "membership: nó promovido a voter");
    Ok(members(raft))
}

/// Removes `id` from the group (voter or learner).
pub async fn remove(raft: &GuaraRaft, me: NodeId, id: NodeId, liveness: Duration) -> Result<Members, String> {
    if !is_leader(raft, me) {
        return Err("este nó não é o líder do grupo".into());
    }
    let cur = members(raft);
    if cur.learners.contains(&id) {
        raft.change_membership(ChangeMembers::RemoveNodes(BTreeSet::from([id])), false)
            .await
            .map_err(|e| e.to_string())?;
        return Ok(members(raft));
    }
    if !cur.voters.contains(&id) {
        return Err(format!("o nó {id} não faz parte do grupo"));
    }
    let remaining: Vec<NodeId> = cur.voters.iter().copied().filter(|v| *v != id).collect();
    if remaining.is_empty() {
        return Err("não é possível remover o último voter".into());
    }
    let majority = remaining.len() / 2 + 1;
    let live_remaining = confirmed_live(raft, me, &remaining, majority, liveness).await;
    if live_remaining < majority {
        return Err(format!(
            "remover o nó {id} deixaria {live_remaining} de {} voters ativos: sem maioria, o grupo pararia de confirmar escritas",
            remaining.len()
        ));
    }
    tracing::warn!(node = id, "membership: removendo voter");
    tokio::time::timeout(
        CHANGE_TIMEOUT,
        raft.change_membership(ChangeMembers::RemoveVoters(BTreeSet::from([id])), false),
    )
    .await
    .map_err(|_| "a mudança de membership não foi confirmada a tempo (voters indisponíveis?)".to_string())?
    .map_err(|e| e.to_string())?;
    Ok(members(raft))
}

/// Joins in progress on this leader (one per node id).
static JOINING: Mutex<Option<HashSet<(GroupId, NodeId)>>> = Mutex::new(None);

/// Leader side of a `Join` request: known ids only, handled in the
/// background (catching up may take a while). `Ok` means accepted.
pub fn handle_join(
    raft: &GuaraRaft,
    me: NodeId,
    group: GroupId,
    from: NodeId,
    info: PeerInfo,
    book: &PeerBook,
) -> Result<(), String> {
    let m = raft.metrics().borrow_watched().clone();
    if m.membership_config.membership().nodes().next().is_none() {
        return Err("uninitialized".into());
    }
    if !is_leader(raft, me) {
        return Err(format!("not leader (leader: {:?})", m.current_leader));
    }
    if members(raft).voters.contains(&from) {
        return Ok(());
    }
    if !book.read().unwrap().contains_key(&from) {
        return Err(format!(
            "nó {from} desconhecido: adicione-o com POST /admin/cluster/members (ou /admin/groups/{group}/members)"
        ));
    }
    {
        let mut j = JOINING.lock().unwrap();
        if !j.get_or_insert_with(HashSet::new).insert((group, from)) {
            return Ok(()); // already in progress
        }
    }
    let raft = raft.clone();
    tokio::spawn(async move {
        match add(&raft, me, from, info).await {
            Ok(_) => tracing::info!(group, node = from, "membership: nó reintegrado ao grupo"),
            Err(e) => tracing::warn!(group, node = from, error = %e, "membership: join falhou"),
        }
        JOINING.lock().unwrap().get_or_insert_with(HashSet::new).remove(&(group, from));
    });
    Ok(())
}

/// Marker asking the next start to wipe the group data and rejoin.
pub const RESYNC_MARKER: &str = "RESYNC";

/// Group data wiped on resync (the Raft log/vote and every local store).
const GROUP_DATA: [&str; 5] = ["raft", "exchanges", "kv", "queues", "cluster"];

/// On startup: wipes the group data when a resync was requested. Returns
/// whether it happened (the node must then join instead of bootstrapping).
pub fn wipe_if_marked(dir: &Path) -> Result<bool, String> {
    let marker = dir.join(RESYNC_MARKER);
    if !marker.exists() {
        return Ok(false);
    }
    for d in GROUP_DATA {
        let p = dir.join(d);
        if p.exists() {
            let wiped = match d {
                "exchanges" => crate::storage::connectors::fs_log::tier_objects::wipe_store(&p),
                _ => std::fs::remove_dir_all(&p),
            };
            wiped.map_err(|e| format!("{}: {e}", p.display()))?;
        }
    }
    std::fs::remove_file(&marker).map_err(|e| format!("{}: {e}", marker.display()))?;
    tracing::warn!(dir = %dir.display(), "resync: dados locais do grupo apagados; o nó volta como learner e recebe um snapshot");
    Ok(true)
}

pub fn mark_resync(dir: &Path) -> Result<(), String> {
    std::fs::write(dir.join(RESYNC_MARKER), b"").map_err(|e| e.to_string())
}

/// Whether this node's replica of the group has a data hole.
pub async fn replica_damaged(stores: &crate::cluster::raft_storage::LocalStores) -> Option<String> {
    let topo = stores.topology.load().await.ok()?;
    for def in topo.exchanges.iter().filter(|d| crate::core::broker::partition_count(d) == 1) {
        // Even an accepted loss is worth a resync here: the other replicas
        // still hold the data. Not so for an object missing in S3: with the
        // wrong bucket configured, every replica would wipe itself.
        if let Ok(Some(h)) = stores.events.storage_health(&def.name).await
            && h.lost.iter().any(|l| !l.object_missing)
        {
            return Some(format!("{}: {}", def.name, h.state));
        }
    }
    None
}

fn peer_addrs(book: &PeerBook, me: NodeId) -> Vec<(NodeId, String)> {
    book.read()
        .unwrap()
        .iter()
        .filter(|(id, _)| **id != me)
        .map(|(id, p)| (*id, p.raft.clone()))
        .collect()
}

use crate::cluster::raft_node::{RpcRequest, RpcResponse, call};

/// After a resync wipe: asks the peers to add this node back until it is a
/// voter of the group again.
pub fn spawn_join_loop(raft: GuaraRaft, me: NodeId, group: GroupId, book: PeerBook) {
    tokio::spawn(async move {
        let mut attempt = 0u64;
        loop {
            if members(&raft).voters.contains(&me) {
                tracing::info!(group, "membership: nó é voter do grupo novamente");
                return;
            }
            let Some(info) = book.read().unwrap().get(&me).cloned() else {
                tracing::error!(group, "membership: este nó não está em --raft-peers; não é possível pedir o join");
                return;
            };
            let req = RpcRequest::Join { from: me, group, info };
            let mut last = String::new();
            for (id, addr) in peer_addrs(&book, me) {
                match call(&addr, &req, Duration::from_secs(2)).await {
                    Ok(RpcResponse::Ok) => {
                        last = format!("aceito pelo nó {id}");
                        break;
                    }
                    Ok(RpcResponse::Err(e)) => last = format!("nó {id}: {e}"),
                    Ok(_) => {}
                    Err(e) => last = format!("nó {id}: {e}"),
                }
            }
            if attempt.is_multiple_of(10) {
                tracing::info!(group, attempt, status = %last, "membership: aguardando reintegração ao grupo");
            }
            attempt += 1;
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
}

/// Whether a group already runs somewhere (a bootstrap node with fresh
/// state must then join instead of initializing a second cluster).
pub async fn cluster_exists(book: &PeerBook, me: NodeId, group: GroupId) -> bool {
    for (_, addr) in peer_addrs(book, me) {
        if let Ok(RpcResponse::Leader(Some(_))) = call(&addr, &RpcRequest::LeaderOf { group }, Duration::from_millis(800)).await {
            return true;
        }
    }
    false
}

/// Leader of a group this node does not replicate, as reported by peers.
pub async fn remote_leader(book: &PeerBook, me: NodeId, group: GroupId) -> Option<NodeId> {
    for (_, addr) in peer_addrs(book, me) {
        if let Ok(RpcResponse::Leader(Some(l))) = call(&addr, &RpcRequest::LeaderOf { group }, Duration::from_millis(800)).await {
            return Some(l);
        }
    }
    None
}

/// Resync of this node's replica: the leader removes it (live-majority
/// check), then `restart` marks the group directory and stops the node; the
/// next start wipes the group data and rejoins.
pub async fn resync_self(
    raft: &GuaraRaft,
    me: NodeId,
    group: GroupId,
    book: &PeerBook,
    liveness: Duration,
) -> Result<(), String> {
    let cur = members(raft);
    if cur.voters.contains(&me) || cur.learners.contains(&me) {
        let leader = cur.leader.ok_or("sem líder no momento")?;
        if leader == me {
            remove(raft, me, me, liveness).await?;
        } else {
            let addr = book.read().unwrap().get(&leader).map(|p| p.raft.clone()).ok_or("líder desconhecido")?;
            match call(&addr, &RpcRequest::Leave { from: me, group }, Duration::from_secs(30)).await? {
                RpcResponse::Ok => {}
                RpcResponse::Err(e) => return Err(e),
                _ => return Err("resposta inesperada do líder".into()),
            }
        }
    }
    Ok(())
}

/// Integrity monitor of this node's replica: a data hole triggers the
/// resync (`restart` marks the directory and stops the node).
#[allow(clippy::too_many_arguments)]
pub fn spawn_monitor(
    raft: GuaraRaft,
    me: NodeId,
    group: GroupId,
    stores: crate::cluster::raft_storage::LocalStores,
    book: PeerBook,
    liveness: Duration,
    every: Duration,
    restart: Arc<dyn Fn(GroupId) + Send + Sync>,
) {
    if every.is_zero() {
        return;
    }
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(every).await;
            let Some(why) = replica_damaged(&stores).await else { continue };
            tracing::error!(group, problem = %why, "réplica local com buraco de dados: iniciando resync automático");
            match resync_self(&raft, me, group, &book, liveness).await {
                Ok(()) => {
                    restart(group);
                    return;
                }
                Err(e) => tracing::warn!(group, error = %e, "resync adiado (o líder recusou a remoção)"),
            }
        }
    });
}

/// Address of `id`'s Raft port.
fn addr_of(book: &PeerBook, id: NodeId) -> Result<String, String> {
    book.read().unwrap().get(&id).map(|p| p.raft.clone()).ok_or_else(|| format!("nó {id} desconhecido"))
}

/// Leader of the group: from the local replica when this node is a member,
/// otherwise from the peers.
pub async fn leader_of(raft: &GuaraRaft, me: NodeId, group: GroupId, book: &PeerBook) -> Option<NodeId> {
    let m = raft.metrics().borrow_watched().clone();
    if m.membership_config.membership().get_node(&me).is_some() {
        return m.current_leader;
    }
    remote_leader(book, me, group).await
}

async fn expect_ok(r: Result<RpcResponse, String>) -> Result<(), String> {
    match r? {
        RpcResponse::Ok => Ok(()),
        RpcResponse::Err(e) => Err(e),
        _ => Err("resposta inesperada".into()),
    }
}

/// Operator add, executed on the group leader wherever it is.
pub async fn add_via_leader(
    raft: &GuaraRaft,
    me: NodeId,
    group: GroupId,
    book: &PeerBook,
    id: NodeId,
    info: PeerInfo,
) -> Result<(), String> {
    let leader = leader_of(raft, me, group, book).await.ok_or("o grupo está sem líder")?;
    if leader == me {
        return add(raft, me, id, info).await.map(|_| ());
    }
    book.write().unwrap().insert(id, info.clone());
    let req = RpcRequest::AddMember { group, id, info };
    expect_ok(call(&addr_of(book, leader)?, &req, Duration::from_secs(300)).await).await
}

/// Operator removal, executed on the group leader wherever it is.
pub async fn remove_via_leader(
    raft: &GuaraRaft,
    me: NodeId,
    group: GroupId,
    book: &PeerBook,
    id: NodeId,
    liveness: Duration,
) -> Result<(), String> {
    let leader = leader_of(raft, me, group, book).await.ok_or("o grupo está sem líder")?;
    if leader == me {
        return remove(raft, me, id, liveness).await.map(|_| ());
    }
    expect_ok(call(&addr_of(book, leader)?, &RpcRequest::Leave { from: id, group }, Duration::from_secs(60)).await).await
}

/// Operator resync of `id`'s replica (the node itself drives it).
pub async fn order_resync(book: &PeerBook, id: NodeId, group: GroupId) -> Result<(), String> {
    expect_ok(call(&addr_of(book, id)?, &RpcRequest::Resync { group }, Duration::from_secs(5)).await).await
}

/// Membership of a group, from a node that replicates it.
pub async fn remote_members(book: &PeerBook, me: NodeId, group: GroupId) -> Option<Members> {
    let mut first = None;
    if let Some(l) = remote_leader(book, me, group).await {
        first = Some(l);
    }
    let mut order: Vec<(NodeId, String)> = peer_addrs(book, me);
    order.sort_by_key(|(id, _)| Some(*id) != first);
    for (_, addr) in order {
        if let Ok(RpcResponse::Members(m)) = call(&addr, &RpcRequest::Members { group }, Duration::from_millis(800)).await {
            return Some(m);
        }
    }
    None
}
