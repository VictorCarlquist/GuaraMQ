//! *Protocol Sniffer*: reads the 8-byte AMQP header under a hard timeout
//! (*Slowloris* protection) and picks the adapter.

use std::time::Duration;
use tokio::io::AsyncReadExt;

pub const AMQP_091_HEADER: [u8; 8] = *b"AMQP\x00\x00\x09\x01";
pub const AMQP_10_HEADER: [u8; 8] = *b"AMQP\x00\x01\x00\x00";
pub const AMQP_10_SASL_HEADER: [u8; 8] = *b"AMQP\x03\x01\x00\x00";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    /// Pika, amqplib, lapin (v0.1).
    Amqp091,
    /// Plain AMQP 1.0 (Phase 2).
    Amqp10,
    /// AMQP 1.0 with SASL (Phase 2).
    Amqp10Sasl,
    Unknown,
}

pub fn classify(header: &[u8; 8]) -> Protocol {
    match *header {
        AMQP_091_HEADER => Protocol::Amqp091,
        AMQP_10_HEADER => Protocol::Amqp10,
        AMQP_10_SASL_HEADER => Protocol::Amqp10Sasl,
        _ => Protocol::Unknown,
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum SniffOutcome {
    Detected(Protocol),
    TimedOut,
    Closed,
}

/// Reads exactly 8 bytes within `timeout`.
pub async fn sniff(stream: &mut super::Conn, timeout: Duration) -> SniffOutcome {
    let mut header = [0u8; 8];
    match tokio::time::timeout(timeout, stream.read_exact(&mut header)).await {
        Err(_) => SniffOutcome::TimedOut,
        Ok(Err(_)) => SniffOutcome::Closed,
        Ok(Ok(_)) => SniffOutcome::Detected(classify(&header)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_headers() {
        assert_eq!(classify(&AMQP_091_HEADER), Protocol::Amqp091);
        assert_eq!(classify(&AMQP_10_HEADER), Protocol::Amqp10);
        assert_eq!(classify(&AMQP_10_SASL_HEADER), Protocol::Amqp10Sasl);
        assert_eq!(classify(b"GET / HT"), Protocol::Unknown);
    }

    #[tokio::test]
    async fn slow_client_times_out() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            use tokio::io::AsyncWriteExt;
            s.write_all(b"AMQ").await.unwrap(); // never completes the 8 bytes
            tokio::time::sleep(Duration::from_millis(500)).await;
        });
        let (s, _) = listener.accept().await.unwrap();
        let mut s: crate::server::Conn = Box::new(s);
        assert_eq!(
            sniff(&mut s, Duration::from_millis(100)).await,
            SniffOutcome::TimedOut
        );
        client.await.unwrap();
    }
}
