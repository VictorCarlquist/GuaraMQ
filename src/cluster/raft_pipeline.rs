//! Pipelined AppendEntries (`RaftNetworkV2::stream_append`).
//!
//! openraft's default `stream_append` sends one request and waits for its
//! response before the next: one round trip per batch, which caps each
//! group's commit rate at one batch per RTT across machines. Here a
//! dedicated connection per (peer, group) carries the requests as they come
//! from openraft's request stream, up to `--raft-append-window` batches
//! (32 by default, at most [`WINDOW_BYTES`]) in flight, and its responses
//! come back in order:
//!
//! ```text
//! client                                server
//!   AppendStream{from, group}  ──►
//!                              ◄──  Ok            (the connection switches)
//!   Append #1, #2, #3 ...      ──►  Raft::stream_append (in order)
//!                              ◄──  Append(result #1), #2, #3 ...
//! ```
//!
//! On the server, `Raft::stream_append` hands request N+1 to the follower
//! before request N is durable, so the shared Raft log batches their
//! flushes as well. A conflict, a higher vote, a partial acknowledgement,
//! an error or a timeout ends the stream and closes the connection;
//! openraft then restarts replication from the follower's matched index.
//! A connection is reused by the next stream only when the previous one
//! ended cleanly, with no request or response left on it.
//!
//! The timeout is on progress ([`STALL`]), not on a request: a follower
//! that is behind gets batches that may take many heartbeats to cross the
//! network and reach its disk. openraft passes the heartbeat interval as
//! the ttl; giving a batch up after it, only to send the same batch again,
//! would keep the follower behind forever.
//!
//! Rolling upgrades: a peer that only reads JSON, or a binary one that does
//! not know `AppendStream` (it closes the connection on the unknown
//! request), gets the sequential exchange, as before.

use super::raft_node::{
    read_frame, write_frame, Blocked, GroupId, GuaraRaft, NetErr, NodeId, RpcRequest,
    RpcResponse, TypeConfig,
};
use super::wire;
use futures::{Stream, StreamExt};
use openraft::alias::LogIdOf;
use openraft::base::BoxStream;
use openraft::error::{RPCError, Unreachable};
use openraft::raft::{AppendEntriesRequest, AppendResult};
use std::collections::{HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::LazyLock;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;

/// Default of `--raft-append-window`: batches in flight on one connection.
pub(super) const WINDOW: usize = 32;
/// Bytes in flight on one connection (one batch may exceed it alone).
pub(super) const WINDOW_BYTES: usize = 16 << 20;
/// How long a peer that refused `AppendStream` gets the sequential exchange
/// before the next probe (it may have been upgraded meanwhile).
const SEQUENTIAL_PEER_RECHECK: Duration = Duration::from_secs(30);
/// A stream is given up after this long without progress: no byte accepted
/// by the connection and no response from the peer.
pub(super) const STALL: Duration = Duration::from_millis(if cfg!(test) { 500 } else { 5000 });
/// Time to open a connection and switch it to pipelined appends.
pub(super) const OPEN_TIMEOUT: Duration = Duration::from_secs(1);
/// Bytes per write, each with its own [`STALL`].
const WRITE_CHUNK: usize = 256 << 10;
const MAX_FRAME: usize = 512 * 1024 * 1024;

static PIPELINED: AtomicU64 = AtomicU64::new(0);
static SEQUENTIAL: AtomicU64 = AtomicU64::new(0);

/// Peers (by Raft address) that refused `AppendStream`, with the time of
/// the next probe.
static SEQUENTIAL_PEERS: LazyLock<std::sync::Mutex<HashMap<String, Instant>>> =
    LazyLock::new(Default::default);

/// Prometheus counters of append streams by mode.
pub fn write_metrics(out: &mut String) {
    use std::fmt::Write;
    let name = "broker_raft_append_streams_total";
    let _ = writeln!(
        out,
        "# HELP {name} AppendEntries streams to peers: pipelined, or sequential (peers on an older version)\n\
         # TYPE {name} counter\n\
         {name}{{mode=\"pipelined\"}} {}\n\
         {name}{{mode=\"sequential\"}} {}",
        PIPELINED.load(Ordering::Relaxed),
        SEQUENTIAL.load(Ordering::Relaxed),
    );
}

/// Counts a stream that fell back to one request per round trip.
pub(super) fn count_sequential() {
    SEQUENTIAL.fetch_add(1, Ordering::Relaxed);
}

/// Whether `addr` recently refused `AppendStream`.
pub(super) fn sequential_peer(addr: &str) -> bool {
    SEQUENTIAL_PEERS.lock().unwrap().get(addr).is_some_and(|t| Instant::now() < *t)
}

/// Reads length-prefixed frames. Unlike `read_frame`, `next` is cancel-safe
/// (bytes read by a dropped call stay in the buffer), so it can race the
/// request stream in a `select!`.
pub(super) struct FrameReader {
    r: OwnedReadHalf,
    buf: Vec<u8>,
}

impl FrameReader {
    fn new(r: OwnedReadHalf) -> Self {
        Self { r, buf: Vec::new() }
    }

    async fn next(&mut self) -> io::Result<Vec<u8>> {
        loop {
            if self.buf.len() >= 4 {
                let n = u32::from_be_bytes(self.buf[..4].try_into().unwrap()) as usize;
                if n > MAX_FRAME {
                    return Err(io::Error::other("raft frame too large"));
                }
                if self.buf.len() >= 4 + n {
                    let frame = self.buf[4..4 + n].to_vec();
                    self.buf.drain(..4 + n);
                    return Ok(frame);
                }
                self.buf.reserve(4 + n - self.buf.len());
            }
            if self.r.read_buf(&mut self.buf).await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
    }
}

/// Writes one frame, however long it takes, as long as it advances: each
/// write has to be accepted within `stall`.
async fn write_frame_progressing<W: AsyncWrite + Unpin>(w: &mut W, bytes: &[u8], stall: Duration) -> io::Result<()> {
    // Length and payload together, as in `write_frame`.
    let mut frame = Vec::with_capacity(4 + bytes.len());
    frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    frame.extend_from_slice(bytes);
    for chunk in frame.chunks(WRITE_CHUNK) {
        tokio::time::timeout(stall, w.write_all(chunk))
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
    }
    Ok(())
}

/// A connection in pipelined append mode.
pub(super) struct Pipe {
    tx: OwnedWriteHalf,
    rx: FrameReader,
}

/// Asks the peer to switch `s` (a binary connection) to pipelined appends.
/// `Ok(None)`: the peer does not know `AppendStream`, use the sequential
/// exchange.
pub(super) async fn hello(mut s: TcpStream, addr: &str, from: NodeId, group: GroupId) -> Result<Option<Pipe>, NetErr> {
    let req = wire::encode(&RpcRequest::AppendStream { from, group }).map_err(|e| NetErr(e.to_string()))?;
    let answered = async {
        write_frame(&mut s, &req).await?;
        read_frame(&mut s).await
    }
    .await;
    match answered.map(|b| wire::decode::<RpcResponse>(&b)) {
        Ok(Ok(RpcResponse::Ok)) => {
            SEQUENTIAL_PEERS.lock().unwrap().remove(addr);
            let (r, tx) = s.into_split();
            Ok(Some(Pipe {
                tx,
                rx: FrameReader::new(r),
            }))
        }
        Ok(Ok(RpcResponse::Err(e))) => Err(NetErr(e)),
        _ => {
            tracing::info!(peer = addr, "raft peer does not pipeline appends: one round trip per batch");
            SEQUENTIAL_PEERS
                .lock()
                .unwrap()
                .insert(addr.to_string(), Instant::now() + SEQUENTIAL_PEER_RECHECK);
            Ok(None)
        }
    }
}

/// Who the stream is for (partition checks and request framing).
pub(super) struct Route {
    pub me: NodeId,
    pub target: NodeId,
    pub group: GroupId,
    pub blocked: Blocked,
    /// Batches in flight (at least 1).
    pub window: usize,
}

type Item = Result<AppendResult<TypeConfig>, RPCError<TypeConfig>>;

/// Sends `input` on `pipe` without waiting for responses (up to the
/// window) and yields the responses in order. The stream fails after
/// `stall` without progress. `slot` gets the connection back when it ends
/// cleanly.
pub(super) fn stream<'s, S>(
    slot: &'s mut Option<Pipe>,
    pipe: Pipe,
    input: S,
    route: Route,
    stall: Duration,
) -> BoxStream<'s, Item>
where
    S: Stream<Item = AppendEntriesRequest<TypeConfig>> + Send + Unpin + 'static,
{
    PIPELINED.fetch_add(1, Ordering::Relaxed);
    let session = Session {
        slot,
        pipe: Some(pipe),
        input: Some(input),
        inflight: VecDeque::new(),
        bytes: 0,
        deadline: tokio::time::Instant::now(),
        route,
        stall,
    };
    Box::pin(futures::stream::unfold(session, |mut s| async move {
        let item = s.next().await?;
        Some((item, s))
    }))
}

struct Session<'s, S> {
    slot: &'s mut Option<Pipe>,
    /// `None` once the stream is over.
    pipe: Option<Pipe>,
    /// `None` once openraft ended it.
    input: Option<S>,
    /// Last log id and frame size of each request awaiting its response.
    inflight: VecDeque<(Option<LogIdOf<TypeConfig>>, usize)>,
    bytes: usize,
    /// When the pending responses are overdue: `stall` after the first of
    /// them was asked for or the last response was read, not counting the
    /// time spent writing.
    deadline: tokio::time::Instant,
    route: Route,
    stall: Duration,
}

enum Event {
    Request(Option<AppendEntriesRequest<TypeConfig>>),
    Response(io::Result<Vec<u8>>),
    Timeout,
}

impl<S> Session<'_, S>
where
    S: Stream<Item = AppendEntriesRequest<TypeConfig>> + Send + Unpin + 'static,
{
    async fn next(&mut self) -> Option<Item> {
        loop {
            let pipe = self.pipe.as_mut()?;
            if self.input.is_none() && self.inflight.is_empty() {
                // Nothing written or unread is left on it: the next stream
                // may reuse it.
                *self.slot = self.pipe.take();
                return None;
            }
            let waiting = !self.inflight.is_empty();
            let room = !waiting || (self.inflight.len() < self.route.window && self.bytes < WINDOW_BYTES);
            let input = &mut self.input;
            let event = tokio::select! {
                biased;
                f = pipe.rx.next(), if waiting => Event::Response(f),
                r = async { input.as_mut().unwrap().next().await }, if room && input.is_some() => Event::Request(r),
                _ = tokio::time::sleep_until(self.deadline), if waiting => Event::Timeout,
            };
            match event {
                Event::Request(None) => self.input = None,
                Event::Request(Some(req)) => {
                    let Route { me, target, group, .. } = self.route;
                    if self.route.blocked.read().unwrap().blocks(target, group) {
                        return self.fail("partitioned (chaos)");
                    }
                    let last = req.last_log_id();
                    let bytes = match wire::encode(&RpcRequest::Append { from: me, group, req }) {
                        Ok(b) => b,
                        Err(e) => return self.fail(&e.to_string()),
                    };
                    let started = tokio::time::Instant::now();
                    if let Err(e) = write_frame_progressing(&mut pipe.tx, &bytes, self.stall).await {
                        return self.fail(&format!("raft append stream: write failed: {e}"));
                    }
                    let now = tokio::time::Instant::now();
                    // Sending more is not a sign of life from the peer: only
                    // the time this write took is not held against it.
                    self.deadline = if waiting { self.deadline + (now - started) } else { now + self.stall };
                    self.bytes += bytes.len();
                    self.inflight.push_back((last, bytes.len()));
                }
                Event::Response(Ok(frame)) => {
                    let (last, n) = self.inflight.pop_front().expect("a response follows a request");
                    self.bytes -= n;
                    self.deadline = tokio::time::Instant::now() + self.stall;
                    match wire::decode::<RpcResponse>(&frame) {
                        Ok(RpcResponse::Append(r)) => {
                            let r: AppendResult<TypeConfig> = r.map_err(Into::into);
                            // A conflict, a higher vote or a partial
                            // acknowledgement ends the stream: the requests
                            // after it no longer apply.
                            if r.as_ref().ok() != Some(&last) {
                                self.pipe = None;
                            }
                            return Some(Ok(r));
                        }
                        Ok(RpcResponse::Err(e)) => return self.fail(&e),
                        Ok(_) => return self.fail("unexpected response"),
                        Err(e) => return self.fail(&e.to_string()),
                    }
                }
                Event::Response(Err(e)) => return self.fail(&e.to_string()),
                Event::Timeout => return self.fail("raft append timeout"),
            }
        }
    }

    /// Ends the stream with an error and drops the connection (requests or
    /// responses may be left on it).
    fn fail(&mut self, why: &str) -> Option<Item> {
        self.pipe = None;
        Some(Err(RPCError::Unreachable(Unreachable::new(&NetErr(why.to_string())))))
    }
}

/// Serves a connection switched to pipelined appends: requests go to
/// `Raft::stream_append` as they arrive, responses go back in order.
pub(super) async fn serve(s: TcpStream, raft: GuaraRaft, from: NodeId, group: GroupId, blocked: Blocked) {
    let (r, mut w) = s.into_split();
    // A reader task takes frames off the socket as they arrive, so a chaos
    // delay (time from arrival) never adds up across pipelined requests.
    let (tx, rx) = tokio::sync::mpsc::channel::<(Instant, AppendEntriesRequest<TypeConfig>)>(2 * WINDOW);
    let reader = tokio::spawn(async move {
        let mut r = FrameReader::new(r);
        while let Ok(frame) = r.next().await {
            let at = Instant::now();
            let Ok(RpcRequest::Append { req, .. }) = wire::decode::<RpcRequest>(&frame) else {
                break;
            };
            if tx.send((at, req)).await.is_err() {
                break;
            }
        }
    });
    let input = futures::stream::unfold((rx, blocked.clone()), move |(mut rx, gate)| async move {
        let (at, req) = rx.recv().await?;
        let delay = gate.read().unwrap().delay;
        if !delay.is_zero() {
            tokio::time::sleep_until((at + delay).into()).await;
        }
        if gate.read().unwrap().blocks(from, group) {
            return None;
        }
        Some((req, (rx, gate)))
    });
    let out = raft.stream_append(input);
    futures::pin_mut!(out);
    while let Some(r) = out.next().await {
        if blocked.read().unwrap().blocks(from, group) {
            break; // partitioned: drop the connection silently
        }
        let resp = match r {
            Ok(r) => RpcResponse::Append(r.map_err(Into::into)),
            Err(fatal) => RpcResponse::Err(fatal.to_string()),
        };
        let Ok(bytes) = wire::encode(&resp) else { break };
        if write_frame(&mut w, &bytes).await.is_err() {
            break;
        }
    }
    reader.abort();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::raft_node::{Network, Partition, PeerInfo};
    use openraft::alias::{LeaderIdOf, VoteOf};
    use openraft::network::v2::RaftNetworkV2;
    use openraft::network::{RPCOption, RaftNetworkFactory};
    use openraft::raft::StreamAppendResult;
    use openraft::vote::RaftLeaderIdExt;
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Arc, RwLock};
    use tokio::net::TcpListener;

    fn log_id(index: u64) -> LogIdOf<TypeConfig> {
        LogIdOf::<TypeConfig>::new(LeaderIdOf::<TypeConfig>::new_committed(1, 1), index)
    }

    /// Heartbeat-shaped request `index` (no entries: last == prev).
    fn req(index: u64) -> AppendEntriesRequest<TypeConfig> {
        use openraft::vote::RaftVote;
        AppendEntriesRequest {
            vote: VoteOf::<TypeConfig>::from_leader_id(LeaderIdOf::<TypeConfig>::new_committed(1, 1), true),
            prev_log_id: Some(log_id(index)),
            entries: vec![],
            leader_commit: None,
        }
    }

    async fn client(addr: &str) -> crate::cluster::raft_node::NetClient {
        client_with(addr, WINDOW).await
    }

    async fn client_with(addr: &str, window: usize) -> crate::cluster::raft_node::NetClient {
        let mut net = Network {
            me: 1,
            group: 0,
            blocked: Arc::new(RwLock::new(Partition::default())),
            window,
        };
        let info = PeerInfo {
            raft: addr.to_string(),
            amqp: String::new(),
            admin: String::new(),
            grpc: String::new(),
        };
        net.new_client(2, &info).await
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Peer {
        /// Knows `AppendStream`; answers after reading `batch` requests.
        Pipelined { batch: usize },
        /// Binary, but closes the connection on `AppendStream`.
        Sequential,
        /// Answers each request 100 ms after the previous one.
        Slow,
        /// Never answers appends.
        Silent,
    }

    #[derive(Default)]
    struct Seen {
        accepts: AtomicUsize,
        hellos: AtomicUsize,
        appends: AtomicUsize,
    }

    /// A fake peer; `conflict_at`: the index it reports a conflict for.
    async fn peer(kind: Peer, conflict_at: Option<u64>) -> (String, Arc<Seen>) {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let seen = Arc::new(Seen::default());
        let seen2 = seen.clone();
        tokio::spawn(async move {
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                seen2.accepts.fetch_add(1, Ordering::SeqCst);
                let seen = seen2.clone();
                tokio::spawn(async move {
                    let mut pending = vec![];
                    loop {
                        let Ok(f) = read_frame(&mut s).await else { return };
                        let resp = match wire::decode::<RpcRequest>(&f).unwrap() {
                            RpcRequest::Ping => RpcResponse::Ok,
                            RpcRequest::AppendStream { .. } => {
                                seen.hellos.fetch_add(1, Ordering::SeqCst);
                                if kind == Peer::Sequential {
                                    return;
                                }
                                RpcResponse::Ok
                            }
                            RpcRequest::Append { req, .. } => {
                                seen.appends.fetch_add(1, Ordering::SeqCst);
                                if kind == Peer::Silent {
                                    continue;
                                }
                                if kind == Peer::Slow {
                                    tokio::time::sleep(Duration::from_millis(100)).await;
                                }
                                let last = req.last_log_id();
                                let r: StreamAppendResult<TypeConfig> = match conflict_at {
                                    Some(i) if last.as_ref().map(|l| l.index) == Some(i) => {
                                        Err(openraft::raft::StreamAppendError::Conflict(last.unwrap()))
                                    }
                                    _ => Ok(last),
                                };
                                pending.push(RpcResponse::Append(r));
                                let batch = match kind {
                                    Peer::Pipelined { batch } => batch,
                                    _ => 1,
                                };
                                if pending.len() < batch {
                                    continue;
                                }
                                for r in pending.drain(..) {
                                    write_frame(&mut s, &wire::encode(&r).unwrap()).await.unwrap();
                                }
                                continue;
                            }
                            _ => RpcResponse::Err("unexpected".into()),
                        };
                        write_frame(&mut s, &wire::encode(&resp).unwrap()).await.unwrap();
                    }
                });
            }
        });
        (addr, seen)
    }

    async fn run(
        c: &mut crate::cluster::raft_node::NetClient,
        reqs: Vec<AppendEntriesRequest<TypeConfig>>,
        ttl: Duration,
    ) -> Vec<Item> {
        let out = c.stream_append(futures::stream::iter(reqs), RPCOption::new(ttl)).await;
        out.unwrap().collect().await
    }

    fn acked(items: &[Item]) -> Vec<Option<u64>> {
        items
            .iter()
            .map(|i| i.as_ref().ok().and_then(|r| r.as_ref().ok()).map(|l| l.as_ref().unwrap().index))
            .collect()
    }

    /// The peer answers only once it has read 10 requests: a sequential
    /// exchange would wait for the first response forever.
    #[tokio::test]
    async fn requests_leave_before_their_responses_come_back() {
        let (addr, seen) = peer(Peer::Pipelined { batch: 10 }, None).await;
        let mut c = client(&addr).await;
        let items = run(&mut c, (1..=10).map(req).collect(), Duration::from_secs(2)).await;
        assert_eq!(acked(&items), (1..=10).map(Some).collect::<Vec<_>>());
        // A clean end leaves the connection for the next stream.
        let items = run(&mut c, (11..=20).map(req).collect(), Duration::from_secs(2)).await;
        assert_eq!(acked(&items), (11..=20).map(Some).collect::<Vec<_>>());
        assert_eq!(seen.accepts.load(Ordering::SeqCst), 1);
        assert_eq!(seen.hellos.load(Ordering::SeqCst), 1);
    }

    /// No more than `WINDOW` requests wait for their responses.
    #[tokio::test]
    async fn the_window_bounds_the_requests_in_flight() {
        let (addr, seen) = peer(Peer::Silent, None).await;
        let mut c = client(&addr).await;
        let items = run(&mut c, (1..=100).map(req).collect(), Duration::from_millis(300)).await;
        assert_eq!(items.len(), 1);
        assert!(items[0].is_err(), "no response within the ttl is an error");
        assert_eq!(seen.appends.load(Ordering::SeqCst), WINDOW);
    }

    /// openraft's ttl is the heartbeat interval. A follower that takes much
    /// longer than that is not given up while its responses keep coming.
    #[tokio::test]
    async fn a_slow_peer_is_not_given_up() {
        let (addr, seen) = peer(Peer::Slow, None).await;
        let mut c = client(&addr).await;
        let started = Instant::now();
        let items = run(&mut c, (1..=10).map(req).collect(), Duration::from_millis(50)).await;
        assert_eq!(acked(&items), (1..=10).map(Some).collect::<Vec<_>>());
        assert!(started.elapsed() > STALL, "longer than a stall in all");
        assert_eq!(seen.accepts.load(Ordering::SeqCst), 1);
    }

    /// Requests that keep leaving do not hide a peer that stopped answering.
    #[tokio::test]
    async fn a_silent_peer_is_given_up_while_requests_keep_coming() {
        let (addr, _) = peer(Peer::Silent, None).await;
        let mut c = client(&addr).await;
        let reqs = futures::stream::iter(1..=20).then(|i| async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            req(i)
        });
        let started = Instant::now();
        let out = c.stream_append(Box::pin(reqs), RPCOption::new(Duration::from_millis(50))).await;
        let items: Vec<Item> = out.unwrap().collect().await;
        assert!(items.len() == 1 && items[0].is_err());
        assert!(started.elapsed() < 2 * STALL + Duration::from_millis(200), "{:?}", started.elapsed());
    }

    /// A frame may take longer than `stall` to leave, as long as it
    /// advances; a peer that stops reading is an error.
    #[tokio::test(start_paused = true)]
    async fn a_large_frame_may_leave_slowly() {
        let stall = Duration::from_secs(1);
        let frame = vec![7u8; 4 << 20];
        let (mut w, mut r) = tokio::io::duplex(64 << 10);
        let reader = tokio::spawn(async move {
            let mut buf = vec![0u8; 64 << 10];
            let mut n = 0;
            while n < 4 + (4 << 20) {
                tokio::time::sleep(Duration::from_millis(100)).await;
                n += r.read(&mut buf).await.unwrap();
            }
            n
        });
        let started = tokio::time::Instant::now();
        write_frame_progressing(&mut w, &frame, stall).await.unwrap();
        assert!(started.elapsed() > 5 * stall);
        assert_eq!(reader.await.unwrap(), 4 + frame.len());

        let (mut w, _r) = tokio::io::duplex(64 << 10);
        let err = write_frame_progressing(&mut w, &frame, stall).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    /// A conflict ends the stream; its connection (with responses left on
    /// it) is not reused.
    #[tokio::test]
    async fn a_conflict_ends_the_stream_and_its_connection() {
        let (addr, seen) = peer(Peer::Pipelined { batch: 1 }, Some(3)).await;
        let mut c = client(&addr).await;
        let items = run(&mut c, (1..=6).map(req).collect(), Duration::from_secs(2)).await;
        assert_eq!(items.len(), 3);
        assert_eq!(acked(&items[..2]), vec![Some(1), Some(2)]);
        assert!(matches!(items[2], Ok(Err(openraft::raft::AppendError::Conflict { .. }))));
        let items = run(&mut c, vec![req(7)], Duration::from_secs(2)).await;
        assert_eq!(acked(&items), vec![Some(7)]);
        assert_eq!(seen.accepts.load(Ordering::SeqCst), 2);
    }

    /// A peer on an older binary version closes the connection on
    /// `AppendStream`: appends fall back to one round trip each, and the
    /// peer is not asked again for a while.
    #[tokio::test]
    async fn a_peer_without_pipelining_gets_sequential_appends() {
        let (addr, seen) = peer(Peer::Sequential, None).await;
        let mut c = client(&addr).await;
        let items = run(&mut c, (1..=3).map(req).collect(), Duration::from_secs(2)).await;
        assert_eq!(acked(&items), vec![Some(1), Some(2), Some(3)]);
        let items = run(&mut c, vec![req(4)], Duration::from_secs(2)).await;
        assert_eq!(acked(&items), vec![Some(4)]);
        assert_eq!(seen.hellos.load(Ordering::SeqCst), 1);
        assert!(sequential_peer(&addr));
    }

    /// `--raft-append-window 0` keeps one append per round trip.
    #[tokio::test]
    async fn a_zero_window_turns_pipelining_off() {
        let (addr, seen) = peer(Peer::Pipelined { batch: 1 }, None).await;
        let mut c = client_with(&addr, 0).await;
        let items = run(&mut c, (1..=3).map(req).collect(), Duration::from_secs(2)).await;
        assert_eq!(acked(&items), vec![Some(1), Some(2), Some(3)]);
        assert_eq!(seen.hellos.load(Ordering::SeqCst), 0);
    }

    /// A partitioned peer gets nothing.
    #[tokio::test]
    async fn a_partitioned_peer_is_unreachable() {
        let (addr, seen) = peer(Peer::Pipelined { batch: 1 }, None).await;
        let mut c = client(&addr).await;
        c.blocked().write().unwrap().peers.insert(2);
        let out = c.stream_append(futures::stream::iter(vec![req(1)]), RPCOption::new(Duration::from_secs(1))).await;
        assert!(out.is_err());
        assert_eq!(seen.accepts.load(Ordering::SeqCst), 0);
    }
}
