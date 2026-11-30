//! TCP edge on port 5672: connection limit, protocol sniffer and dispatch
//! to the right adapter.

pub mod connection;
pub mod sniffer;

/// Any client byte stream: plain TCP or TLS.
pub trait Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static> Stream for T {}
pub type Conn = Box<dyn Stream>;
pub type ConnReader = tokio::io::ReadHalf<Conn>;
pub type ConnWriter = tokio::io::WriteHalf<Conn>;

use crate::cluster::proxy::{LeaderDirectory, forward};
use crate::config::Config;
use crate::core::{Broker, BrokerRef};
use crate::protocol::amqp091;
use sniffer::{AMQP_091_HEADER, Protocol, SniffOutcome};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};

/// Single-node entry point: this node always serves locally.
pub async fn run_amqp(listener: TcpListener, broker: Broker, cfg: Arc<Config>) {
    let broker: BrokerRef = Arc::new(broker);
    let (_tx, rx) = watch::channel(Some(broker));
    run_amqp_clustered(listener, rx, None, cfg).await
}

/// Cluster entry point: serves locally while this node leads (`role` holds
/// a broker), otherwise proxies the connection to the current leader.
pub async fn run_amqp_clustered(
    listener: TcpListener,
    role: watch::Receiver<Option<BrokerRef>>,
    directory: Option<Arc<LeaderDirectory>>,
    cfg: Arc<Config>,
) {
    run_listener(listener, role, directory, cfg, None).await
}

/// AMQPS (TLS) entry point: the TLS session is terminated here, then the
/// connection follows exactly the same path as a plain one.
pub async fn run_amqps(
    listener: TcpListener,
    role: watch::Receiver<Option<BrokerRef>>,
    directory: Option<Arc<LeaderDirectory>>,
    cfg: Arc<Config>,
    tls: tokio_rustls::TlsAcceptor,
) {
    run_listener(listener, role, directory, cfg, Some(tls)).await
}

async fn run_listener(
    listener: TcpListener,
    role: watch::Receiver<Option<BrokerRef>>,
    directory: Option<Arc<LeaderDirectory>>,
    cfg: Arc<Config>,
    tls: Option<tokio_rustls::TlsAcceptor>,
) {
    let permits = Arc::new(Semaphore::new(cfg.max_connections));
    let next_id = Arc::new(AtomicU64::new(cfg.connection_id_base));
    loop {
        let (tcp, peer) = match listener.accept().await {
            Ok(x) => x,
            Err(e) => {
                tracing::warn!(error = %e, "accept falhou");
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                continue;
            }
        };
        let Ok(permit) = permits.clone().try_acquire_owned() else {
            tracing::warn!(%peer, "limite de conexões atingido; recusando");
            drop(tcp);
            continue;
        };
        let _ = tcp.set_nodelay(true);
        let cfg = cfg.clone();
        let role = role.clone();
        let directory = directory.clone();
        let tls = tls.clone();
        let conn_id = next_id.fetch_add(1, Ordering::Relaxed) + 1;
        tokio::spawn(async move {
            let _permit = permit;
            let mut stream: Conn = match tls {
                None => Box::new(tcp),
                Some(acceptor) => {
                    match tokio::time::timeout(cfg.sniffer_timeout, acceptor.accept(tcp)).await {
                        Ok(Ok(s)) => Box::new(s),
                        Ok(Err(e)) => {
                            tracing::debug!(%peer, error = %e, "TLS handshake failed");
                            return;
                        }
                        Err(_) => {
                            tracing::debug!(%peer, "TLS handshake timed out");
                            return;
                        }
                    }
                }
            };
            let broker = role.borrow().clone();
            let Some(broker) = broker else {
                // Follower: proxy to the leader (or close if none).
                let Some(dir) = directory else { return };
                match dir.remote_leader(std::time::Duration::from_secs(5)).await {
                    Some(l) if !l.amqp.is_empty() => {
                        tracing::debug!(%peer, leader = %l.node_id, "proxying AMQP connection to the leader");
                        if forward(stream, &l.amqp).await.is_err() {
                            dir.invalidate();
                        }
                    }
                    _ => tracing::debug!(%peer, "no leader available; closing connection"),
                }
                return;
            };
            match sniffer::sniff(&mut stream, cfg.sniffer_timeout).await {
                SniffOutcome::Detected(Protocol::Amqp091) => {
                    tracing::debug!(%peer, conn_id, "conexão AMQP 0-9-1");
                    if let Err(e) = amqp091::serve(stream, Some(peer), broker, cfg, conn_id).await {
                        tracing::debug!(%peer, conn_id, error = %e, "conexão encerrada com erro");
                    }
                }
                SniffOutcome::Detected(p @ (Protocol::Amqp10 | Protocol::Amqp10Sasl)) => {
                    tracing::debug!(%peer, conn_id, "conexão AMQP 1.0");
                    if let Err(e) =
                        crate::protocol::amqp10::serve(stream, Some(peer), p, broker, cfg, conn_id).await
                    {
                        tracing::debug!(%peer, conn_id, error = %e, "conexão AMQP 1.0 encerrada com erro");
                    }
                }
                SniffOutcome::Detected(_) => {
                    // Unknown protocol: send back the supported header and close politely.
                    let _ = stream.write_all(&AMQP_091_HEADER).await;
                    let _ = stream.shutdown().await;
                }
                SniffOutcome::TimedOut => {
                    tracing::debug!(%peer, "timeout do sniffer (slowloris?)");
                    let _ = stream.write_all(&AMQP_091_HEADER).await;
                }
                SniffOutcome::Closed => {}
            }
        });
    }
}
