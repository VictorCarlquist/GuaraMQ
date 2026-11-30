//! Full-duplex lifecycle: the `WriteHalf` is a dedicated task draining a
//! **strictly bounded** `mpsc` channel (backpressure against OOM caused by
//! slow consumers), coalescing frames into a single write.

use bytes::{Bytes, BytesMut};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use super::ConnWriter;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const COALESCE_LIMIT: usize = 256 * 1024;

#[derive(Clone)]
pub struct Outbound {
    tx: mpsc::Sender<Bytes>,
    /// Maximum time waiting for room in the channel before deeming the session
    /// too slow (the caller closes the connection).
    send_timeout: Duration,
}

#[derive(Debug)]
pub struct SlowPeer;

impl Outbound {
    pub async fn send(&self, b: Bytes) -> Result<(), SlowPeer> {
        match self.tx.send_timeout(b, self.send_timeout).await {
            Ok(()) => Ok(()),
            Err(_) => Err(SlowPeer),
        }
    }
}

pub fn spawn_writer(
    mut wr: ConnWriter,
    capacity: usize,
    send_timeout: Duration,
) -> (Outbound, JoinHandle<()>) {
    let (tx, mut rx) = mpsc::channel::<Bytes>(capacity.max(1));
    let handle = tokio::spawn(async move {
        let mut buf = BytesMut::with_capacity(64 * 1024);
        while let Some(first) = rx.recv().await {
            buf.extend_from_slice(&first);
            while buf.len() < COALESCE_LIMIT {
                match rx.try_recv() {
                    Ok(b) => buf.extend_from_slice(&b),
                    Err(_) => break,
                }
            }
            if wr.write_all(&buf).await.is_err() {
                break;
            }
            buf.clear();
        }
        let _ = wr.shutdown().await;
    });
    (Outbound { tx, send_timeout }, handle)
}
