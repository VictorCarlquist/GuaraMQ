//! Transparent node-to-node proxy. Pika/AMQP clients connect through a single
//! address (Load Balancer / Kubernetes Service) and may land on a follower:
//! the follower forwards the byte stream to the current leader. When the
//! leader changes, proxied connections drop and the client reconnects cleanly.
//!
//! The admin/KEDA port is proxied the same way; while no leader exists it
//! answers `503 Service Unavailable` (never `0`), so KEDA keeps the current
//! replica count during elections or lease handover.

use super::lease::{LeaderInfo, LeaseCoordinator};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::Instant;

const CACHE_TTL: Duration = Duration::from_millis(300);

/// Where followers learn the current leader (DB lease or Raft metrics).
#[async_trait::async_trait]
pub trait LeaderSource: Send + Sync {
    async fn current_leader(&self) -> Option<LeaderInfo>;
    fn node_id(&self) -> &str;
}

#[async_trait::async_trait]
impl LeaderSource for LeaseCoordinator {
    async fn current_leader(&self) -> Option<LeaderInfo> {
        LeaseCoordinator::current_leader(self).await.ok().flatten()
    }
    fn node_id(&self) -> &str {
        &self.config().node_id
    }
}

pub struct LeaderDirectory {
    source: Arc<dyn LeaderSource>,
    cache: Mutex<Option<(Option<LeaderInfo>, Instant)>>,
}

impl LeaderDirectory {
    pub fn new(source: Arc<dyn LeaderSource>) -> Arc<Self> {
        Arc::new(Self {
            source,
            cache: Mutex::new(None),
        })
    }

    pub async fn leader(&self) -> Option<LeaderInfo> {
        if let Some((info, at)) = self.cache.lock().unwrap().clone()
            && at.elapsed() < CACHE_TTL
        {
            return info;
        }
        let info = self.source.current_leader().await;
        // Only a known leader is cached: "no leader" is a transient state
        // (an election in progress) and must be re-checked right away.
        if info.is_some() {
            *self.cache.lock().unwrap() = Some((info.clone(), Instant::now()));
        }
        info
    }

    /// The current leader other than this node, waiting up to `timeout` for
    /// an election to finish instead of turning clients away.
    pub async fn remote_leader(&self, timeout: Duration) -> Option<LeaderInfo> {
        let deadline = Instant::now() + timeout;
        loop {
            match self.leader().await {
                Some(l) if l.node_id != self.node_id() => return Some(l),
                Some(_) => self.invalidate(), // stale: this node no longer serves
                None => {}
            }
            if Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub fn invalidate(&self) {
        *self.cache.lock().unwrap() = None;
    }

    pub fn node_id(&self) -> &str {
        self.source.node_id()
    }
}

/// Pipes the client to `upstream` until either side closes.
pub async fn forward(
    mut client: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    upstream: &str,
) -> std::io::Result<()> {
    let mut up = tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(upstream))
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "upstream connect timeout")
        })??;
    let _ = up.set_nodelay(true);
    tokio::io::copy_bidirectional(&mut client, &mut up).await?;
    Ok(())
}

/// HTTP forwarding with a first-response deadline: a frozen leader (e.g. a
/// paused process whose lease has not expired yet) yields `503` instead of a
/// hanging scrape.
async fn forward_http(
    client: TcpStream,
    upstream: &str,
    first_byte: Duration,
) -> std::io::Result<()> {
    let up = tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(upstream))
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "upstream connect timeout")
        })??;
    let (mut cr, mut cw) = client.into_split();
    let (mut ur, mut uw) = up.into_split();
    let c2u = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut cr, &mut uw).await;
        let _ = uw.shutdown().await;
    });
    let mut buf = vec![0u8; 16 * 1024];
    let result = match tokio::time::timeout(first_byte, ur.read(&mut buf)).await {
        Ok(Ok(n)) if n > 0 => {
            cw.write_all(&buf[..n]).await?;
            tokio::io::copy(&mut ur, &mut cw).await.map(|_| ())
        }
        _ => {
            cw.write_all(UNAVAILABLE).await?;
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "leader did not answer",
            ))
        }
    };
    let _ = cw.shutdown().await;
    c2u.abort();
    result
}

const UNAVAILABLE: &[u8] =
    b"HTTP/1.1 503 Service Unavailable\r\ncontent-type: application/json\r\n\
content-length: 41\r\nconnection: close\r\n\r\n{\"error\":\"no leader (election/handover)\"}";

/// Public admin listener in cluster mode: proxies to the local internal admin
/// server when this node leads, to the leader otherwise, or answers 503.
pub async fn run_admin_proxy(
    listener: TcpListener,
    local_admin: watch::Receiver<Option<String>>,
    directory: Arc<LeaderDirectory>,
) {
    loop {
        let Ok((mut stream, _)) = listener.accept().await else {
            continue;
        };
        let local = local_admin.borrow().clone();
        let dir = directory.clone();
        tokio::spawn(async move {
            let target = match local {
                Some(addr) => Some(addr),
                None => match dir.leader().await {
                    Some(l) if l.node_id != dir.node_id() && !l.admin.is_empty() => Some(l.admin),
                    _ => None,
                },
            };
            match target {
                Some(addr) => {
                    if forward_http(stream, &addr, Duration::from_millis(1500))
                        .await
                        .is_err()
                    {
                        dir.invalidate();
                    }
                }
                None => {
                    let _ = stream.write_all(UNAVAILABLE).await;
                    let _ = stream.shutdown().await;
                }
            }
        });
    }
}

/// Public gRPC listener in cluster mode (KEDA External Scaler). Without a
/// leader the connection is closed, which gRPC clients see as `Unavailable`
/// (KEDA then keeps the current replica count).
pub async fn run_grpc_proxy(
    listener: TcpListener,
    local_grpc: watch::Receiver<Option<String>>,
    directory: Arc<LeaderDirectory>,
) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let local = local_grpc.borrow().clone();
        let dir = directory.clone();
        tokio::spawn(async move {
            let target = match local {
                Some(addr) => Some(addr),
                None => match dir.leader().await {
                    Some(l) if l.node_id != dir.node_id() && !l.grpc.is_empty() => Some(l.grpc),
                    _ => None,
                },
            };
            if let Some(addr) = target
                && forward(stream, &addr).await.is_err()
            {
                dir.invalidate();
            }
        });
    }
}
