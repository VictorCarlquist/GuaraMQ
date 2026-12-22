//! Multi-Raft node: starts this node's replica of every group, serves their
//! Raft RPCs and the broker bus on one port, runs one supervisor per group
//! and the leader balancer.
//!
//! Group lifecycle (per group, independently):
//! 1. wait until this node is the group's leader, then commit a blank entry
//!    of the new term (every earlier entry is now committed and applied);
//! 2. start the group's `Broker` over the replicated storage traits with
//!    `x-lock-epoch = term << 32`, and publish it to the router;
//! 3. on any change of role or term, withdraw it from the router and fence
//!    it (consumers are told and resubscribe on the new leader; actors
//!    stop). The process keeps running: losing one group never takes the
//!    others down — unlike the single-group mode, which fail-stops.

use super::bus;
use super::cache::EventCache;
use super::placement::{GroupId, Placement};
use super::router::{GroupSlot, Router};
use crate::cluster::{ClusterMode, LeadershipCoordinator};
use crate::cluster::metadata_group::Replicated;
use crate::cluster::raft_node::{
    self, Blocked, BusAcceptor, Command, Groups, NodeId, PeerInfo, RaftSettings,
};
use crate::cluster::raft_storage::LocalStores;
use crate::core::broker::{Broker, BrokerSettings};
use crate::storage::DiskGuard;
use openraft::ServerState;
use openraft::async_runtime::WatchReceiver;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

pub struct MultiSettings {
    pub raft: RaftSettings,
    pub groups: GroupId,
    pub default_group: GroupId,
    pub data_dir: PathBuf,
    pub raft_addr: String,
    pub event_cache_bytes: usize,
    pub leader_wait: Duration,
    pub balance_interval: Duration,
    pub broker: BrokerSettings,
    pub disk: Arc<DiskGuard>,
    /// `--restore-from`: `<dir>/group-<g>` is restored by group g's first
    /// leader when the group has no topology yet.
    pub restore: Option<(PathBuf, crate::backup::RestoreOptions)>,
    /// Replicas of each group at bootstrap (0 = every node).
    pub replicas: usize,
    /// Period of the replica integrity check (0 = no automatic resync).
    pub resync_check: Duration,
    /// A voter heard from within this window counts as live (removals).
    pub liveness: Duration,
}

pub struct MultiNode {
    pub me: NodeId,
    pub router: Arc<Router>,
    pub slots: Vec<Arc<GroupSlot>>,
    pub peers: BTreeMap<NodeId, PeerInfo>,
    pub book: crate::cluster::membership::PeerBook,
    pub blocked: Blocked,
    pub backup_dir: Option<PathBuf>,
    pub liveness: Duration,
}

/// Bootstrap replica set of group `g`: `replicas` consecutive node ids
/// starting at the group's bootstrap node (`g mod N`).
pub fn replica_set(ids: &[NodeId], g: GroupId, replicas: usize) -> Vec<NodeId> {
    let n = ids.len();
    let r = if replicas == 0 { n } else { replicas.min(n) };
    (0..r).map(|i| ids[(g as usize + i) % n]).collect()
}

/// Marks the group for resync and stops the node: the supervisor restarts
/// it, the group data is wiped and the node rejoins (other groups simply
/// catch up from their logs).
fn restart_for_resync(dir: &Path, group: GroupId) {
    if let Err(e) = crate::cluster::membership::mark_resync(dir) {
        tracing::error!(group, error = %e, "resync: não foi possível gravar o marcador");
        return;
    }
    tracing::warn!(group, "resync: nó removido do grupo; reiniciando para apagar a réplica e voltar como learner");
    std::process::exit(75);
}

struct GroupEpoch(u64);

impl LeadershipCoordinator for GroupEpoch {
    fn cluster_mode(&self) -> ClusterMode {
        ClusterMode::MultiRaft
    }

    fn leader_epoch(&self) -> u64 {
        self.0
    }
}

/// Starts every group of this node. `make_stores(dir, group)` opens the
/// local connectors of one group under `dir`.
pub async fn start(
    s: MultiSettings,
    make_stores: impl Fn(&Path, GroupId) -> Result<LocalStores, String>,
) -> Result<MultiNode, String> {
    let me = s.raft.node_id;
    let peers = s.raft.peers.clone();
    let book = s.raft.book.clone();
    let mut resynced = std::collections::HashSet::new();
    let blocked: Blocked = Default::default();
    let groups_map: Groups = Default::default();
    let stores_map: raft_node::GroupStores = Default::default();
    let mut slots = Vec::new();
    // One Raft log for every group of the node: one flush per round.
    let wal = crate::cluster::raft_wal::RaftWal::open(&s.data_dir.join("raft-wal"))
        .map_err(|e| format!("shared raft log: {e}"))?;
    for g in 0..s.groups {
        let dir = s.data_dir.join("groups").join(g.to_string());
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        if crate::cluster::membership::wipe_if_marked(&dir)? {
            resynced.insert(g);
        }
        let stores = make_stores(&dir, g)?;
        let raft = raft_node::start_group(&s.raft, g, &dir, stores.clone(), blocked.clone(), &wal).await?;
        groups_map.write().unwrap().insert(g, raft.clone());
        stores_map.write().unwrap().insert(g, stores.clone());
        slots.push(Arc::new(GroupSlot {
            id: g,
            me,
            dir: dir.clone(),
            hint: RwLock::new(None),
            raft,
            local: stores,
            broker: RwLock::new(None),
        }));
    }
    let cache = Arc::new(EventCache::new(s.event_cache_bytes));
    let bus_client = Arc::new(bus::BusClient::new(me, book.clone(), blocked.clone(), cache.clone()));
    let router = Router::new(
        me,
        Placement::new(s.groups, s.default_group),
        slots.clone(),
        bus_client,
        cache.clone(),
        s.leader_wait,
    );

    let listener = TcpListener::bind(&s.raft_addr)
        .await
        .map_err(|e| format!("bind {}: {e}", s.raft_addr))?;
    let bus_slots = slots.clone();
    let acceptor: BusAcceptor = Arc::new(move |from, stream| {
        tokio::spawn(bus::serve(from, stream, bus_slots.clone()));
    });
    let resync_slots = slots.clone();
    let (rbook, rliveness) = (book.clone(), s.liveness);
    let ctl = Arc::new(raft_node::NodeCtl {
        me,
        book: book.clone(),
        liveness: s.liveness,
        on_resync: Some(Arc::new(move |g: GroupId| {
            let Some(slot) = resync_slots.iter().find(|x| x.id == g).cloned() else { return };
            let book = rbook.clone();
            tokio::spawn(async move {
                match crate::cluster::membership::resync_self(&slot.raft, me, g, &book, rliveness).await {
                    Ok(()) => restart_for_resync(&slot.dir, g),
                    Err(e) => tracing::warn!(group = g, error = %e, "resync recusado"),
                }
            });
        })),
    });
    tokio::spawn(raft_node::serve_groups(
        listener,
        groups_map,
        stores_map,
        blocked.clone(),
        Some(acceptor),
        ctl,
    ));

    // Group g is bootstrapped by the (g mod N)-th node: its first election
    // starts there, so the initial leaders are spread over the cluster.
    let ids: Vec<NodeId> = peers.keys().copied().collect();
    for slot in &slots {
        let g = slot.id;
        if slot.raft.is_initialized().await.map_err(|e| e.to_string())? {
            continue;
        }
        if resynced.contains(&g) {
            crate::cluster::membership::spawn_join_loop(slot.raft.clone(), me, g, book.clone());
            continue;
        }
        if ids[g as usize % ids.len()] != me {
            continue;
        }
        if crate::cluster::membership::cluster_exists(&book, me, g).await {
            // Fresh state on the bootstrap node of a running group.
            crate::cluster::membership::spawn_join_loop(slot.raft.clone(), me, g, book.clone());
            continue;
        }
        let members: BTreeMap<NodeId, PeerInfo> = replica_set(&ids, g, s.replicas)
            .into_iter()
            .filter_map(|id| peers.get(&id).map(|p| (id, p.clone())))
            .collect();
        if let Err(e) = slot.raft.initialize(members).await {
            tracing::info!(group = g, error = %e, "raft group initialize skipped");
        }
    }
    for slot in &slots {
        let dir = slot.dir.clone();
        crate::cluster::membership::spawn_monitor(
            slot.raft.clone(),
            me,
            slot.id,
            slot.local.clone(),
            book.clone(),
            s.liveness,
            s.resync_check,
            Arc::new(move |g| restart_for_resync(&dir, g)),
        );
    }
    tokio::spawn(refresh_hints(slots.clone(), me, book.clone()));
    for slot in &slots {
        tokio::spawn(supervise(slot.clone(), me, s.broker.clone(), s.disk.clone(), s.restore.clone(), s.groups));
    }
    tokio::spawn(balance(slots.clone(), me, ids, blocked.clone(), s.balance_interval));
    // Taken events stay in the cache order queue until compacted.
    let c = cache.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            c.compact();
        }
    });
    Ok(MultiNode {
        me,
        router,
        slots,
        peers,
        book,
        blocked,
        backup_dir: s.broker.backup_dir.clone(),
        liveness: s.liveness,
    })
}

/// Partial replicas: keeps the leader of every group this node does not
/// replicate known (asked from the peers), so the router can forward to it.
async fn refresh_hints(slots: Vec<Arc<GroupSlot>>, me: NodeId, book: crate::cluster::membership::PeerBook) {
    loop {
        for s in &slots {
            if s.is_member() {
                continue;
            }
            let l = crate::cluster::membership::remote_leader(&book, me, s.id).await;
            *s.hint.write().unwrap() = l;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

impl MultiNode {
    /// Backup of every group from this node's replicas into
    /// `<backup_dir>/<name>/group-<g>` (each one incremental on its own).
    pub async fn backup(&self, name: &str) -> Result<Vec<(GroupId, crate::backup::BackupReport)>, String> {
        let root = self
            .backup_dir
            .as_ref()
            .ok_or("backups desativados: inicie o broker com --backup-dir <diretório>")?;
        if !crate::backup::valid_name(name) {
            return Err(format!("nome de backup inválido: {name:?} (use letras, dígitos, '-', '_' e '.')"));
        }
        let groups = self.slots.len() as GroupId;
        let mut out = Vec::new();
        for slot in &self.slots {
            if !slot.is_member() {
                continue; // not replicated here
            }
            let stores = crate::backup::Stores {
                events: slot.local.events.clone(),
                queues: slot.local.queues.clone(),
                topology: slot.local.topology.clone(),
            };
            // A replica's exchanges are opened by the state machine; make
            // sure they are before reading (idempotent).
            let topo = stores.topology.load().await.map_err(|e| e.to_string())?;
            for def in topo.exchanges.iter().filter(|d| crate::core::broker::partition_count(d) == 1) {
                let _ = stores.events.open_exchange(&def.name, crate::core::broker::exchange_options(def)).await;
            }
            let dir = root.join(name).join(format!("group-{}", slot.id));
            let r = crate::backup::backup(&stores, &dir, &self.me.to_string(), Some((slot.id, groups))).await?;
            out.push((slot.id, r));
        }
        Ok(out)
    }
}

async fn supervise(
    slot: Arc<GroupSlot>,
    me: NodeId,
    settings: BrokerSettings,
    disk: Arc<DiskGuard>,
    restore: Option<(PathBuf, crate::backup::RestoreOptions)>,
    groups: GroupId,
) {
    let g = slot.id;
    loop {
        let mut metrics = slot.raft.metrics();
        let term = loop {
            let m = metrics.borrow_watched().clone();
            if m.state == ServerState::Leader && m.current_leader == Some(me) {
                // Blank entry of our term: everything before it is committed
                // and applied locally before the broker reads its state.
                if slot.raft.client_write(Command::Noop).await.is_ok() {
                    let t = slot.raft.metrics().borrow_watched().current_term;
                    if t == m.current_term {
                        break t;
                    }
                }
            }
            let _ = tokio::time::timeout(Duration::from_millis(500), metrics.changed()).await;
        };
        let replicated = Arc::new(Replicated {
            raft: slot.raft.clone(),
            local: slot.local.clone(),
        });
        if let Some((root, opts)) = &restore {
            let dir = root.join(format!("group-{g}"));
            let stores = crate::backup::Stores {
                events: replicated.clone(),
                queues: replicated.clone(),
                topology: replicated.clone(),
            };
            if !dir.exists() {
                tracing::info!(group = g, dir = %dir.display(), "restore: o backup não tem dados para este grupo");
            } else {
                match crate::backup::restore_if_empty(&stores, &dir, opts, Some((g, groups))).await {
                    Ok(Some(r)) => tracing::info!(group = g, events = r.events_restored, exchanges = r.exchanges, "grupo restaurado do backup"),
                    Ok(None) => {}
                    Err(e) => {
                        tracing::error!(group = g, error = %e, "restore do grupo falhou; nova tentativa");
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                }
            }
        }
        let started = Instant::now();
        let broker = match Broker::start(
            settings.clone(),
            replicated.clone(),
            replicated.clone(),
            replicated,
            &GroupEpoch(term),
            disk.clone(),
        )
        .await
        {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(group = g, term, error = %e, "group broker failed to start; retrying");
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        };
        *slot.broker.write().unwrap() = Some(broker.clone());
        tracing::info!(group = g, term, recovery_ms = started.elapsed().as_millis() as u64, "raft group leadership acquired: serving");
        loop {
            let m = metrics.borrow_watched().clone();
            if m.state != ServerState::Leader || m.current_term != term {
                break;
            }
            if metrics.changed().await.is_err() {
                break;
            }
        }
        *slot.broker.write().unwrap() = None;
        broker.fence();
        tracing::warn!(group = g, term, "raft group leadership lost: broker fenced");
    }
}

/// Moves leaderships towards an even spread: when this node leads more
/// groups than its fair share, it hands one (per interval) to the node
/// leading the fewest — only if that node is fully caught up in the group
/// and reachable, so a balancing move never causes an unavailable window
/// longer than a normal election.
async fn balance(slots: Vec<Arc<GroupSlot>>, me: NodeId, ids: Vec<NodeId>, blocked: Blocked, interval: Duration) {
    if interval.is_zero() {
        return;
    }
    loop {
        tokio::time::sleep(interval).await;
        let mut count: BTreeMap<NodeId, usize> = ids.iter().map(|i| (*i, 0)).collect();
        let mut mine = Vec::new();
        for s in &slots {
            if let Some(l) = s.current_leader() {
                *count.entry(l).or_default() += 1;
                if l == me {
                    mine.push(s.clone());
                }
            }
        }
        let fair = slots.len().div_ceil(ids.len());
        if mine.len() <= fair {
            continue;
        }
        let Some((&target, _)) = count
            .iter()
            .filter(|(n, c)| **n != me && **c + 1 < mine.len() && !blocked.read().unwrap().peers.contains(n))
            .min_by_key(|(_, c)| **c)
        else {
            continue;
        };
        for s in &mine {
            let m = s.raft.metrics().borrow_watched().clone();
            if !m.membership_config.membership().voter_ids().any(|v| v == target) {
                continue; // the target does not replicate this group
            }
            let Some(repl) = &m.replication else { continue };
            let last = m.last_log_index.unwrap_or(0);
            let matched = repl
                .get(&target)
                .and_then(|x| x.as_ref())
                .map(|lid| lid.index)
                .unwrap_or(0);
            if matched + 8 >= last {
                tracing::info!(group = s.id, from = me, to = target, "leader balancing: transferring group leadership");
                let _ = s.raft.trigger().transfer_leader(target).await;
                break;
            }
        }
    }
}
