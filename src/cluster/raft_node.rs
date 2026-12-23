//! Raft groups for the local connectors (Phase 3) on `openraft`: Pre-Vote
//! enabled, quorum commit before any publisher confirm, leader election with
//! randomized timeouts and `x-lock-epoch = raft_term << 32`.
//!
//! Transport: length-prefixed frames over TCP (`--raft-addr`), binary
//! (postcard) or JSON for peers on an older version (see `cluster::wire`), every
//! request tagged with its Raft group so one port serves all the groups of
//! a node (Multi-Raft). AppendEntries are pipelined on a connection of
//! their own (see `cluster::raft_pipeline`). The same port accepts `Chaos`
//! control frames that block traffic to/from given peers — optionally for
//! some groups only — or delay it, and the inter-node broker bus
//! (`BusHello`, see `cluster::multi::bus`).

use super::raft_storage::{EventFetcher, LocalStores, RaftLog, StoreStateMachine};
use super::raft_wal::RaftWal;
use crate::storage::traits::{
    AggregateSnapshot, ExchangeStorageOptions, NewEvent, QueueStateChange, StorageError,
    TopologySnapshot,
};
use super::raft_pipeline::{self, Pipe, Route};
use openraft::alias::{SnapshotOf, VoteOf};
use openraft::base::{BoxFuture, BoxStream};
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, stream_append_sequential, v2::RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult,
    TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::async_runtime::WatchReceiver;
use openraft::{Config, Raft, SnapshotPolicy};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::io::Cursor;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

pub type NodeId = u64;

/// Addresses of a cluster member (stored in the Raft membership).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerInfo {
    pub raft: String,
    pub amqp: String,
    pub admin: String,
    pub grpc: String,
}

/// Replicated mutation of the storage traits. Stored in the Raft log in
/// binary: add variants at the end only, and see [`super::wire`] before
/// changing any type inside it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Command {
    Noop,
    OpenExchange {
        exchange: String,
        options: ExchangeStorageOptions,
    },
    Configure {
        exchange: String,
        options: ExchangeStorageOptions,
    },
    DeleteExchange {
        exchange: String,
    },
    /// `expected_first` makes the application idempotent across replays.
    Append {
        exchange: String,
        expected_first: u64,
        events: Vec<NewEvent>,
    },
    SaveSnapshot {
        exchange: String,
        aggregate_id: String,
        snapshot: AggregateSnapshot,
    },
    QueueApply {
        queue: String,
        changes: Vec<QueueStateChange>,
    },
    QueueDelete {
        queue: String,
    },
    TopologySave {
        snapshot: TopologySnapshot,
    },
    /// Retention decided by the leader, applied by every replica.
    TruncateBefore {
        exchange: String,
        before: u64,
    },
    /// Restarts an (empty) log at `start` — restore of a backup taken
    /// after retention.
    ResetLog {
        exchange: String,
        start: u64,
    },
    /// Version floors of a log restored from `log_start > 1`.
    SeedVersions {
        exchange: String,
        versions: Vec<(String, u64)>,
    },
}

impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Command::Append {
                exchange,
                expected_first,
                events,
            } => {
                write!(f, "Append({exchange}@{expected_first}+{})", events.len())
            }
            other => write!(f, "{:?}", std::mem::discriminant(other)),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum CommandResult {
    Ok,
    Appended(Vec<u64>),
    Offset(u64),
    Err(StorageError),
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = Command,
        R = CommandResult,
        NodeId = NodeId,
        Node = PeerInfo,
);

pub type GuaraRaft = Raft<TypeConfig, StoreStateMachine>;

pub type GroupId = u32;

/// Binary frames encode variant indexes: add variants at the end only.
#[derive(Serialize, Deserialize)]
pub(crate) enum RpcRequest {
    Append {
        from: NodeId,
        #[serde(default)]
        group: GroupId,
        req: AppendEntriesRequest<TypeConfig>,
    },
    Vote {
        from: NodeId,
        #[serde(default)]
        group: GroupId,
        req: VoteRequest<TypeConfig>,
    },
    PreVote {
        from: NodeId,
        #[serde(default)]
        group: GroupId,
        req: VoteRequest<TypeConfig>,
    },
    Snapshot {
        from: NodeId,
        #[serde(default)]
        group: GroupId,
        vote: VoteOf<TypeConfig>,
        meta: openraft::alias::SnapshotMetaOf<TypeConfig>,
        data: Vec<u8>,
    },
    /// Leadership hand-over (Multi-Raft leader balancing).
    TransferLeader {
        from: NodeId,
        #[serde(default)]
        group: GroupId,
        req: TransferLeaderRequest<TypeConfig>,
    },
    /// Chaos control: drop all traffic to/from these peers (empty = heal),
    /// for every group or only for `groups`.
    Chaos {
        block: Vec<NodeId>,
        #[serde(default)]
        groups: Option<Vec<GroupId>>,
    },
    /// Switches the connection to the inter-node broker bus.
    BusHello { from: NodeId },
    /// Committed events of a group's exchange (snapshot catch-up). The
    /// response frame is postcard `Result<Vec<StoredEvent>, String>`.
    Fetch {
        from: NodeId,
        group: GroupId,
        exchange: String,
        offset: u64,
        limit: usize,
    },
    /// Log start and retired version floors of a group's exchange (snapshot
    /// catch-up past events retention deleted). Response: postcard
    /// `Result<(u64, Vec<(String, u64)>), String>`.
    LogFloor {
        from: NodeId,
        group: GroupId,
        exchange: String,
    },
    /// A node with fresh (wiped) state asks the group leader to add it back.
    Join {
        from: NodeId,
        group: GroupId,
        info: PeerInfo,
    },
    /// A replica asks the group leader to remove it (resync).
    Leave { from: NodeId, group: GroupId },
    /// The operator asks this node to resync its replica of the group.
    Resync { group: GroupId },
    /// Leader of a group as known by this node (partial replicas).
    LeaderOf { group: GroupId },
    /// Operator: add `id` to the group (handled by the group leader).
    AddMember { group: GroupId, id: NodeId, info: PeerInfo },
    /// Membership of a group as seen by a node that replicates it.
    Members { group: GroupId },
    /// Sent in the binary format when a connection opens: a peer that
    /// answers reads binary frames; an older one closes the connection.
    Ping,
    /// Switches the connection to pipelined appends of `group` (answered
    /// with `Ok`; a peer on an older version closes the connection). Then
    /// it carries only `Append` requests and their responses, in order.
    AppendStream { from: NodeId, group: GroupId },
    /// Chaos control: hold every Raft frame this node receives for `ms`
    /// (emulated network latency; 0 = off).
    Delay { ms: u64 },
}

/// Binary frames encode variant indexes: add variants at the end only.
#[derive(Serialize, Deserialize)]
pub(crate) enum RpcResponse {
    Append(StreamAppendResult<TypeConfig>),
    Vote(VoteResponse<TypeConfig>),
    Snapshot(SnapshotResponse<TypeConfig>),
    Transfer(TransferLeaderResponse<TypeConfig>),
    Ok,
    Err(String),
    Leader(Option<NodeId>),
    Members(crate::cluster::membership::Members),
}

/// One request/response exchange on a fresh connection (membership RPCs).
pub(crate) async fn call(addr: &str, req: &RpcRequest, ttl: Duration) -> Result<RpcResponse, String> {
    let bytes = serde_json::to_vec(req).map_err(|e| e.to_string())?;
    let fut = async {
        let mut s = TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
        write_frame(&mut s, &bytes).await.map_err(|e| e.to_string())?;
        let b = read_frame(&mut s).await.map_err(|e| e.to_string())?;
        serde_json::from_slice(&b).map_err(|e| e.to_string())
    };
    tokio::time::timeout(ttl, fut).await.map_err(|_| "timeout".to_string())?
}

/// Node-level context of the RPC server.
pub struct NodeCtl {
    pub me: NodeId,
    pub book: crate::cluster::membership::PeerBook,
    /// A voter heard from within this window counts as live (removals).
    pub liveness: Duration,
    /// Starts the resync of this node's replica of a group.
    pub on_resync: Option<Arc<dyn Fn(GroupId) + Send + Sync>>,
}

pub(super) async fn write_frame<W: AsyncWrite + Unpin>(s: &mut W, bytes: &[u8]) -> std::io::Result<()> {
    // One write per frame: with TCP_NODELAY, one segment instead of two.
    let mut frame = Vec::with_capacity(4 + bytes.len());
    frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    frame.extend_from_slice(bytes);
    s.write_all(&frame).await
}

pub(super) async fn read_frame<R: AsyncRead + Unpin>(s: &mut R) -> std::io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    s.read_exact(&mut len).await?;
    let n = u32::from_be_bytes(len) as usize;
    if n > 512 * 1024 * 1024 {
        return Err(std::io::Error::other("raft frame too large"));
    }
    let mut buf = vec![0u8; n];
    s.read_exact(&mut buf).await?;
    Ok(buf)
}

/// Chaos partitions: peers whose traffic is dropped, for every group
/// (`None`) or for some groups only; and a delay on every Raft frame this
/// node receives (emulated latency).
#[derive(Debug, Default)]
pub struct Partition {
    pub peers: HashSet<NodeId>,
    pub groups: Option<HashSet<GroupId>>,
    pub delay: Duration,
}

impl Partition {
    pub fn blocks(&self, peer: NodeId, group: GroupId) -> bool {
        self.peers.contains(&peer) && self.groups.as_ref().is_none_or(|g| g.contains(&group))
    }
}

pub type Blocked = Arc<RwLock<Partition>>;

pub struct Network {
    pub me: NodeId,
    pub group: GroupId,
    pub blocked: Blocked,
    /// AppendEntries batches in flight per peer (0: one per round trip).
    pub window: usize,
}

pub struct NetClient {
    me: NodeId,
    group: GroupId,
    target: NodeId,
    addr: String,
    blocked: Blocked,
    /// Open connection and whether the peer reads binary frames on it.
    conn: Mutex<Option<(TcpStream, bool)>>,
    /// Idle connection in pipelined append mode (`stream_append`).
    pipe: Option<Pipe>,
    window: usize,
}

/// How long a peer that did not read binary frames gets JSON before the
/// next probe (it may have been upgraded meanwhile).
const JSON_PEER_RECHECK: Duration = Duration::from_secs(30);

/// Peers (by Raft address) that closed a binary `Ping`, with the time of
/// the next probe. Process-wide: openraft builds a new client on every
/// retry, and every group of a node talks to the same peer process.
static JSON_PEERS: std::sync::LazyLock<std::sync::Mutex<HashMap<String, Instant>>> =
    std::sync::LazyLock::new(Default::default);

impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = NetClient;

    async fn new_client(&mut self, target: NodeId, node: &PeerInfo) -> NetClient {
        NetClient {
            me: self.me,
            group: self.group,
            target,
            addr: node.raft.clone(),
            blocked: self.blocked.clone(),
            conn: Mutex::new(None),
            pipe: None,
            window: self.window,
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(super) struct NetErr(pub String);

impl NetClient {
    /// Opens a connection and finds out whether the peer reads binary
    /// frames: it answers a binary `Ping`, an older version closes the
    /// connection (then this reconnects and speaks JSON for a while).
    async fn connect(&self) -> Result<(TcpStream, bool), NetErr> {
        let open = || async {
            let s = TcpStream::connect(&self.addr).await.map_err(|e| NetErr(e.to_string()))?;
            let _ = s.set_nodelay(true);
            Ok::<_, NetErr>(s)
        };
        let json_peer = JSON_PEERS.lock().unwrap().get(&self.addr).is_some_and(|t| Instant::now() < *t);
        let mut s = open().await?;
        if json_peer {
            return Ok((s, false));
        }
        let ping = super::wire::encode(&RpcRequest::Ping).map_err(|e| NetErr(e.to_string()))?;
        let answered = async {
            write_frame(&mut s, &ping).await?;
            read_frame(&mut s).await
        }
        .await;
        match answered.map(|b| super::wire::decode::<RpcResponse>(&b)) {
            Ok(Ok(RpcResponse::Ok)) => {
                JSON_PEERS.lock().unwrap().remove(&self.addr);
                Ok((s, true))
            }
            _ => {
                tracing::info!(peer = self.target, "raft peer does not read binary frames: using JSON");
                JSON_PEERS.lock().unwrap().insert(self.addr.clone(), Instant::now() + JSON_PEER_RECHECK);
                Ok((open().await?, false))
            }
        }
    }

    /// A connection in pipelined append mode: the idle one, or a new one.
    /// `None`: the peer does not pipeline (JSON, or an older binary
    /// version), use the sequential exchange.
    async fn open_pipe(&mut self) -> Result<Option<Pipe>, NetErr> {
        if self.blocked.read().unwrap().blocks(self.target, self.group) {
            return Err(NetErr("partitioned (chaos)".into()));
        }
        if self.window == 0 {
            return Ok(None);
        }
        if let Some(p) = self.pipe.take() {
            return Ok(Some(p));
        }
        if raft_pipeline::sequential_peer(&self.addr) {
            return Ok(None);
        }
        let (s, binary) = self.connect().await?;
        if !binary {
            return Ok(None);
        }
        raft_pipeline::hello(s, &self.addr, self.me, self.group).await
    }

    #[cfg(test)]
    pub(super) fn blocked(&self) -> &Blocked {
        &self.blocked
    }

    async fn call(&self, req: &RpcRequest, ttl: Duration) -> Result<RpcResponse, NetErr> {
        if self.blocked.read().unwrap().blocks(self.target, self.group) {
            return Err(NetErr("partitioned (chaos)".into()));
        }
        let fut = async {
            let mut guard = self.conn.lock().await;
            if guard.is_none() {
                *guard = Some(self.connect().await?);
            }
            let (s, binary) = guard.as_mut().unwrap();
            let bytes = if *binary { super::wire::encode(req) } else { super::wire::encode_json(req) }
                .map_err(|e| NetErr(e.to_string()))?;
            let r = async {
                write_frame(s, &bytes).await?;
                read_frame(s).await
            }
            .await;
            match r {
                Ok(b) => super::wire::decode(&b).map_err(|e| NetErr(e.to_string())),
                Err(e) => {
                    *guard = None;
                    Err(NetErr(e.to_string()))
                }
            }
        };
        match tokio::time::timeout(ttl, fut).await {
            Ok(r) => r,
            Err(_) => {
                *self.conn.lock().await = None;
                Err(NetErr("raft rpc timeout".into()))
            }
        }
    }
}

fn unreachable<E: std::error::Error + 'static>(e: &E) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::new(e))
}

impl RaftNetworkV2<TypeConfig> for NetClient {
    type SnapshotData = Cursor<Vec<u8>>;

    /// Pipelined (see `cluster::raft_pipeline`); sequential with peers on
    /// an older version.
    fn stream_append<'s, S>(
        &'s mut self,
        input: S,
        option: RPCOption,
    ) -> BoxFuture<'s, Result<BoxStream<'s, Result<AppendResult<TypeConfig>, RPCError<TypeConfig>>>, RPCError<TypeConfig>>>
    where
        S: futures::Stream<Item = AppendEntriesRequest<TypeConfig>> + Send + Unpin + 'static,
    {
        Box::pin(async move {
            // The ttl is the heartbeat interval: too short for a batch of a
            // follower that is behind (see `raft_pipeline`).
            let ttl = option.hard_ttl();
            let stall = ttl.max(raft_pipeline::STALL);
            match tokio::time::timeout(ttl.max(raft_pipeline::OPEN_TIMEOUT), self.open_pipe()).await {
                Ok(Ok(Some(pipe))) => {
                    let route = Route {
                        me: self.me,
                        target: self.target,
                        group: self.group,
                        blocked: self.blocked.clone(),
                        window: self.window,
                    };
                    Ok(raft_pipeline::stream(&mut self.pipe, pipe, input, route, stall))
                }
                Ok(Ok(None)) => {
                    raft_pipeline::count_sequential();
                    stream_append_sequential(self, input, RPCOption::new(stall)).await
                }
                Ok(Err(e)) => Err(unreachable(&e)),
                Err(_) => Err(unreachable(&NetErr("raft append stream: connect timeout".into()))),
            }
        })
    }

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        match self
            .call(
                &RpcRequest::Append {
                    from: self.me,
                    group: self.group,
                    req: rpc,
                },
                option.hard_ttl(),
            )
            .await
        {
            Ok(RpcResponse::Append(r)) => Ok(r.map_err(Into::into)),
            Ok(_) => Err(unreachable(&NetErr("unexpected response".into()))),
            Err(e) => Err(unreachable(&e)),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        match self
            .call(
                &RpcRequest::Vote {
                    from: self.me,
                    group: self.group,
                    req: rpc,
                },
                option.hard_ttl(),
            )
            .await
        {
            Ok(RpcResponse::Vote(r)) => Ok(r),
            Ok(_) => Err(unreachable(&NetErr("unexpected response".into()))),
            Err(e) => Err(unreachable(&e)),
        }
    }

    /// Real Pre-Vote: an isolated node gets `Unreachable` (not a grant), so it
    /// never inflates its term and cannot disrupt a healthy leader.
    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        match self
            .call(
                &RpcRequest::PreVote {
                    from: self.me,
                    group: self.group,
                    req: rpc,
                },
                option.hard_ttl(),
            )
            .await
        {
            Ok(RpcResponse::Vote(r)) => Ok(r),
            Ok(_) => Err(unreachable(&NetErr("unexpected response".into()))),
            Err(e) => Err(unreachable(&e)),
        }
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        match self
            .call(
                &RpcRequest::TransferLeader {
                    from: self.me,
                    group: self.group,
                    req,
                },
                option.hard_ttl(),
            )
            .await
        {
            Ok(RpcResponse::Transfer(r)) => Ok(r),
            Ok(_) => Err(unreachable(&NetErr("unexpected response".into()))),
            Err(e) => Err(unreachable(&e)),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, Self::SnapshotData>,
        _cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let req = RpcRequest::Snapshot {
            from: self.me,
            group: self.group,
            vote,
            meta: snapshot.meta.clone(),
            data: snapshot.snapshot.into_inner(),
        };
        match self
            .call(&req, option.hard_ttl().max(Duration::from_secs(30)))
            .await
        {
            Ok(RpcResponse::Snapshot(r)) => Ok(r),
            Ok(_) => Err(StreamingError::Unreachable(Unreachable::new(&NetErr(
                "unexpected response".into(),
            )))),
            Err(e) => Err(StreamingError::Unreachable(Unreachable::new(&e))),
        }
    }
}

/// Handler of connections that switch to the inter-node broker bus.
pub type BusAcceptor = Arc<dyn Fn(NodeId, TcpStream) + Send + Sync>;

/// Raft instances served by this node, by group.
pub type Groups = Arc<RwLock<BTreeMap<GroupId, GuaraRaft>>>;
/// Local connectors of each group (served to peers catching up).
pub type GroupStores = Arc<RwLock<BTreeMap<GroupId, LocalStores>>>;

/// Serves Raft RPCs (and the chaos control frame) for this node.
pub async fn serve_rpc(listener: TcpListener, raft: GuaraRaft, stores: LocalStores, blocked: Blocked, ctl: Arc<NodeCtl>) {
    let groups: Groups = Arc::new(RwLock::new(BTreeMap::from([(0, raft)])));
    let stores: GroupStores = Arc::new(RwLock::new(BTreeMap::from([(0, stores)])));
    serve_groups(listener, groups, stores, blocked, None, ctl).await
}

/// Serves the Raft RPCs of every group of this node, the chaos frame and
/// (optionally) hands bus connections to `bus`.
pub async fn serve_groups(
    listener: TcpListener,
    groups: Groups,
    stores: GroupStores,
    blocked: Blocked,
    bus: Option<BusAcceptor>,
    ctl: Arc<NodeCtl>,
) {
    loop {
        let Ok((mut s, _)) = listener.accept().await else {
            continue;
        };
        let _ = s.set_nodelay(true);
        let groups = groups.clone();
        let stores = stores.clone();
        let blocked = blocked.clone();
        let bus = bus.clone();
        let ctl = ctl.clone();
        tokio::spawn(async move {
            loop {
                let Ok(bytes) = read_frame(&mut s).await else {
                    return;
                };
                // Reply in the request's format: peers not upgraded yet send JSON.
                let binary = super::wire::is_binary(&bytes);
                let Ok(req) = super::wire::decode::<RpcRequest>(&bytes) else {
                    return;
                };
                let (from, group) = match &req {
                    RpcRequest::Append { from, group, .. }
                    | RpcRequest::Vote { from, group, .. }
                    | RpcRequest::PreVote { from, group, .. }
                    | RpcRequest::Snapshot { from, group, .. }
                    | RpcRequest::TransferLeader { from, group, .. } => (Some(*from), *group),
                    RpcRequest::Chaos { .. } | RpcRequest::Delay { .. } | RpcRequest::Ping => (None, 0),
                    RpcRequest::Join { from, group, .. } | RpcRequest::Leave { from, group } => (Some(*from), *group),
                    RpcRequest::Resync { group }
                    | RpcRequest::LeaderOf { group }
                    | RpcRequest::AddMember { group, .. }
                    | RpcRequest::Members { group } => {
                        (None, *group)
                    }
                    RpcRequest::BusHello { from } => {
                        if let Some(bus) = &bus {
                            bus(*from, s);
                        }
                        return;
                    }
                    RpcRequest::AppendStream { from, group } => {
                        if !binary || blocked.read().unwrap().blocks(*from, *group) {
                            return;
                        }
                        let raft = groups.read().unwrap().get(group).cloned();
                        let resp = match &raft {
                            Some(_) => RpcResponse::Ok,
                            None => RpcResponse::Err(format!("unknown raft group {group}")),
                        };
                        let Ok(out) = super::wire::encode(&resp) else { return };
                        if write_frame(&mut s, &out).await.is_err() {
                            return;
                        }
                        let Some(raft) = raft else { continue };
                        raft_pipeline::serve(s, raft, *from, *group, blocked).await;
                        return;
                    }
                    RpcRequest::Fetch {
                        from,
                        group,
                        exchange,
                        offset,
                        limit,
                    } => {
                        if blocked.read().unwrap().blocks(*from, *group) {
                            return;
                        }
                        let store = stores.read().unwrap().get(group).map(|s| s.events.clone());
                        let result: Result<Vec<crate::storage::traits::StoredEvent>, String> = match store {
                            Some(st) => st
                                .read_from(exchange, *offset, (*limit).min(4096))
                                .await
                                .map_err(|e| e.to_string()),
                            None => Err(format!("unknown raft group {group}")),
                        };
                        let Ok(out) = postcard::to_stdvec(&result) else { return };
                        if write_frame(&mut s, &out).await.is_err() {
                            return;
                        }
                        continue;
                    }
                    RpcRequest::LogFloor { from, group, exchange } => {
                        if blocked.read().unwrap().blocks(*from, *group) {
                            return;
                        }
                        let store = stores.read().unwrap().get(group).map(|s| s.events.clone());
                        let result: Result<(u64, Vec<(String, u64)>), String> = match store {
                            // Floors first: retention records them before it
                            // moves the start, so a racing read errs on the
                            // low side of the start (see catch_up).
                            Some(st) => match st.retired_versions(exchange).await {
                                Ok(floors) => st.log_start(exchange).await.map(|start| (start, floors)),
                                Err(e) => Err(e),
                            }
                            .map_err(|e| e.to_string()),
                            None => Err(format!("unknown raft group {group}")),
                        };
                        let Ok(out) = postcard::to_stdvec(&result) else { return };
                        if write_frame(&mut s, &out).await.is_err() {
                            return;
                        }
                        continue;
                    }
                };
                if let Some(f) = from
                    && blocked.read().unwrap().blocks(f, group)
                {
                    return; // partitioned: drop the connection silently
                }
                if from.is_some() {
                    let delay = blocked.read().unwrap().delay;
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                }
                let raft = groups.read().unwrap().get(&group).cloned();
                let resp = match (req, raft) {
                    (RpcRequest::Ping, _) => RpcResponse::Ok,
                    (RpcRequest::Chaos { block, groups: only }, _) => {
                        tracing::warn!(?block, ?only, "CHAOS: raft traffic blocked for peers");
                        let mut p = blocked.write().unwrap();
                        p.peers = block.into_iter().collect();
                        p.groups = only.map(|g| g.into_iter().collect());
                        RpcResponse::Ok
                    }
                    (RpcRequest::Delay { ms }, _) => {
                        tracing::warn!(ms, "CHAOS: raft frames received are delayed");
                        blocked.write().unwrap().delay = Duration::from_millis(ms);
                        RpcResponse::Ok
                    }
                    (_, None) => RpcResponse::Err(format!("unknown raft group {group}")),
                    (RpcRequest::Append { req, .. }, Some(raft)) => {
                        match raft.append_entries(req).await {
                            Ok(r) => RpcResponse::Append(r.map_err(Into::into)),
                            Err(e) => RpcResponse::Err(e.to_string()),
                        }
                    }
                    (RpcRequest::Vote { req, .. }, Some(raft)) => match raft.vote(req).await {
                        Ok(r) => RpcResponse::Vote(r),
                        Err(e) => RpcResponse::Err(e.to_string()),
                    },
                    (RpcRequest::PreVote { req, .. }, Some(raft)) => {
                        match raft.pre_vote(req).await {
                            Ok(r) => RpcResponse::Vote(r),
                            Err(e) => RpcResponse::Err(e.to_string()),
                        }
                    }
                    (
                        RpcRequest::Snapshot {
                            vote, meta, data, ..
                        },
                        Some(raft),
                    ) => {
                        let snap = SnapshotOf::<TypeConfig, Cursor<Vec<u8>>> {
                            meta,
                            snapshot: Cursor::new(data),
                        };
                        match raft.install_full_snapshot(vote, snap).await {
                            Ok(r) => RpcResponse::Snapshot(r),
                            Err(e) => RpcResponse::Err(e.to_string()),
                        }
                    }
                    (RpcRequest::TransferLeader { req, .. }, Some(raft)) => {
                        match raft.handle_transfer_leader(req).await {
                            Ok(r) => RpcResponse::Transfer(r),
                            Err(e) => RpcResponse::Err(e.to_string()),
                        }
                    }
                    (RpcRequest::Join { from, group, info }, Some(raft)) => {
                        match crate::cluster::membership::handle_join(&raft, ctl.me, group, from, info, &ctl.book) {
                            Ok(()) => RpcResponse::Ok,
                            Err(e) => RpcResponse::Err(e),
                        }
                    }
                    (RpcRequest::Leave { from, .. }, Some(raft)) => {
                        match crate::cluster::membership::remove(&raft, ctl.me, from, ctl.liveness).await {
                            Ok(_) => RpcResponse::Ok,
                            Err(e) => RpcResponse::Err(e),
                        }
                    }
                    (RpcRequest::Members { .. }, Some(raft)) => {
                        let m = crate::cluster::membership::members(&raft);
                        if m.nodes.contains_key(&ctl.me) {
                            RpcResponse::Members(m)
                        } else {
                            RpcResponse::Err("grupo não replicado neste nó".into())
                        }
                    }
                    (RpcRequest::AddMember { id, info, .. }, Some(raft)) => {
                        match crate::cluster::membership::add(&raft, ctl.me, id, info).await {
                            Ok(_) => RpcResponse::Ok,
                            Err(e) => RpcResponse::Err(e),
                        }
                    }
                    (RpcRequest::Resync { group }, Some(_)) => match &ctl.on_resync {
                        Some(f) => {
                            f(group);
                            RpcResponse::Ok
                        }
                        None => RpcResponse::Err("resync não suportado neste nó".into()),
                    },
                    (RpcRequest::LeaderOf { .. }, Some(raft)) => {
                        let m = raft.metrics().borrow_watched().clone();
                        let member = m.membership_config.membership().get_node(&ctl.me).is_some();
                        RpcResponse::Leader(if member { m.current_leader } else { None })
                    }
                    (
                        RpcRequest::BusHello { .. }
                        | RpcRequest::Fetch { .. }
                        | RpcRequest::LogFloor { .. }
                        | RpcRequest::AppendStream { .. },
                        _,
                    ) => {
                        unreachable!()
                    }
                };
                let out = if binary { super::wire::encode(&resp) } else { super::wire::encode_json(&resp) };
                let Ok(out) = out else {
                    return;
                };
                if write_frame(&mut s, &out).await.is_err() {
                    return;
                }
            }
        });
    }
}

/// Writes one length-prefixed frame (shared with the broker bus).
pub(crate) async fn send_frame(s: &mut TcpStream, bytes: &[u8]) -> std::io::Result<()> {
    write_frame(s, bytes).await
}


/// Serializes the bus handshake frame.
pub(crate) fn bus_hello(from: NodeId) -> Vec<u8> {
    serde_json::to_vec(&RpcRequest::BusHello { from }).expect("hello")
}

#[derive(Clone, Debug)]
pub struct RaftSettings {
    pub node_id: NodeId,
    pub peers: BTreeMap<NodeId, PeerInfo>,
    /// Peers known to this node (follows the memberships of every group).
    pub book: crate::cluster::membership::PeerBook,
    /// `raft_heartbeat_ms`.
    pub heartbeat_ms: u64,
    /// `raft_append_window` (0: no pipelining).
    pub append_window: usize,
    /// `raft_election_timeout_ms` (min, max).
    pub election_timeout_ms: (u64, u64),
    /// `raft_pre_vote` (mandatory: true).
    pub pre_vote: bool,
    pub snapshot_every: u64,
}

/// Starts the Raft instance over this node's local connectors. Its Raft
/// log is in `data_dir/raft/wal` (a shared log with a single group).
pub async fn start(
    settings: &RaftSettings,
    data_dir: &Path,
    stores: LocalStores,
    blocked: Blocked,
) -> Result<GuaraRaft, String> {
    let wal = RaftWal::open(&data_dir.join("raft").join("wal")).map_err(|e| format!("raft log: {e}"))?;
    start_group(settings, 0, data_dir, stores, blocked, &wal).await
}

/// Starts the Raft instance of one group: its state machine lives in
/// `data_dir/raft`, its Raft log in the node's shared `wal`.
pub async fn start_group(
    settings: &RaftSettings,
    group: GroupId,
    data_dir: &Path,
    stores: LocalStores,
    blocked: Blocked,
    wal: &RaftWal,
) -> Result<GuaraRaft, String> {
    let config = Config {
        cluster_name: format!("guaramq-g{group}"),
        heartbeat_interval: settings.heartbeat_ms,
        election_timeout_min: settings.election_timeout_ms.0,
        election_timeout_max: settings.election_timeout_ms.1,
        enable_pre_vote: Some(settings.pre_vote),
        snapshot_policy: SnapshotPolicy::LogsSinceLast(settings.snapshot_every),
        max_in_snapshot_log_to_keep: (settings.snapshot_every / 2).clamp(1, 1000),
        ..Default::default()
    };
    let config = Arc::new(config.validate().map_err(|e| e.to_string())?);
    let log = RaftLog::open(wal, group as u64, &data_dir.join("raft"))
        .await
        .map_err(|e| format!("raft log of group {group}: {e}"))?;
    let fetcher = Arc::new(NetFetcher {
        me: settings.node_id,
        group,
        book: settings.book.clone(),
        blocked: blocked.clone(),
    });
    let sm = StoreStateMachine::open(&data_dir.join("raft"), stores)
        .map_err(|e| e.to_string())?
        .with_fetcher(fetcher);
    let reopened = sm.reopen_exchanges().await.map_err(|e| e.to_string())?;
    if reopened > 0 {
        tracing::info!(group, exchanges = reopened, "raft replica: exchanges reopened from the local topology");
    }
    let network = Network {
        me: settings.node_id,
        group,
        blocked,
        window: settings.append_window,
    };
    let raft = Raft::new(settings.node_id, config, network, log, sm)
        .await
        .map_err(|e| e.to_string())?;
    crate::cluster::membership::track(raft.clone(), settings.book.clone());
    Ok(raft)
}

/// Pulls committed events from peers when a snapshot (manifest) is
/// installed — one short-lived connection per chunk.
struct NetFetcher {
    me: NodeId,
    group: GroupId,
    book: crate::cluster::membership::PeerBook,
    blocked: Blocked,
}

#[async_trait::async_trait]
impl EventFetcher for NetFetcher {
    fn me(&self) -> u64 {
        self.me
    }

    fn peers(&self) -> Vec<u64> {
        self.book.read().unwrap().keys().copied().collect()
    }

    async fn fetch(
        &self,
        peer: u64,
        exchange: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<crate::storage::traits::StoredEvent>, String> {
        self.call(
            peer,
            &RpcRequest::Fetch {
                from: self.me,
                group: self.group,
                exchange: exchange.into(),
                offset: from,
                limit,
            },
        )
        .await
    }

    async fn log_floor(&self, peer: u64, exchange: &str) -> Result<(u64, Vec<(String, u64)>), String> {
        self.call(
            peer,
            &RpcRequest::LogFloor {
                from: self.me,
                group: self.group,
                exchange: exchange.into(),
            },
        )
        .await
    }
}

impl NetFetcher {
    /// One request on its own connection; the response frame is postcard
    /// `Result<T, String>`.
    async fn call<T: serde::de::DeserializeOwned>(&self, peer: u64, req: &RpcRequest) -> Result<T, String> {
        if peer == self.me {
            return Err("cannot fetch from itself".into());
        }
        if self.blocked.read().unwrap().blocks(peer, self.group) {
            return Err(format!("peer {peer} partitioned (chaos)"));
        }
        let addr = self.book.read().unwrap().get(&peer).ok_or("unknown peer")?.raft.clone();
        let req = serde_json::to_vec(req).map_err(|e| e.to_string())?;
        let fut = async {
            let mut s = TcpStream::connect(&addr).await.map_err(|e| e.to_string())?;
            write_frame(&mut s, &req).await.map_err(|e| e.to_string())?;
            let bytes = read_frame(&mut s).await.map_err(|e| e.to_string())?;
            postcard::from_bytes::<Result<T, String>>(&bytes).map_err(|e| e.to_string())?
        };
        tokio::time::timeout(Duration::from_secs(30), fut)
            .await
            .map_err(|_| format!("request to {peer} timed out"))?
    }
}

/// Parses `--raft-peers "1=raft@amqp@admin@grpc,2=..."`.
pub fn parse_peers(s: &str) -> Result<BTreeMap<NodeId, PeerInfo>, String> {
    let mut out = BTreeMap::new();
    for item in s.split(',').filter(|x| !x.trim().is_empty()) {
        let (id, addrs) = item.split_once('=').ok_or_else(|| {
            format!("invalid raft peer '{item}' (expected id=raft@amqp@admin@grpc)")
        })?;
        let parts: Vec<&str> = addrs.split('@').collect();
        if parts.len() != 4 {
            return Err(format!(
                "invalid raft peer '{item}' (expected id=raft@amqp@admin@grpc)"
            ));
        }
        out.insert(
            id.trim()
                .parse::<NodeId>()
                .map_err(|e| format!("invalid node id '{id}': {e}"))?,
            PeerInfo {
                raft: parts[0].into(),
                amqp: parts[1].into(),
                admin: parts[2].into(),
                grpc: parts[3].into(),
            },
        );
    }
    if out.is_empty() {
        return Err("--raft-peers is empty".into());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peers_parse() {
        let p =
            parse_peers("1=127.0.0.1:7001@127.0.0.1:5672@127.0.0.1:8080@127.0.0.1:9090,2=a@b@c@d")
                .unwrap();
        assert_eq!(p.len(), 2);
        assert_eq!(p[&1].amqp, "127.0.0.1:5672");
        assert!(parse_peers("1=x").is_err());
    }
}
