//! AMQP 0-9-1 replay consumers for GuaraMQ benchmarks.
//!
//! Each connection declares its own queue, binds it to the exchange with
//! `x-replay-from: 1` (the whole history) and consumes with manual acks,
//! as fast as the broker delivers. Used to load the broker with historical
//! reads while `amqp_load` measures publishing (see `bench/replay_storm.py`).
//!
//! ```text
//! cargo run --release --example amqp_replay -- \
//!     <host:port> <exchange> <connections> <prefetch> <seconds> [queue_prefix] [replay_from]
//! ```
//! `replay_from` defaults to 1; `none` consumes the queues as they are,
//! without binding them (a backlog filled beforehand).
//! Prints one JSON line with the totals.

use amq_protocol::frame::{AMQPFrame, frame_len, gen_frame, parse_frame};
use amq_protocol::protocol::{AMQPClass, basic, channel, connection, queue};
use amq_protocol::types::{AMQPValue, FieldTable, LongString, ShortString};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn encode(frames: &[AMQPFrame]) -> Vec<u8> {
    let mut out = Vec::new();
    for f in frames {
        out = cookie_factory::gen_simple(gen_frame(f), out).expect("encode frame");
    }
    out
}

struct Reader {
    rd: tokio::net::tcp::OwnedReadHalf,
    buf: Vec<u8>,
}

impl Reader {
    async fn frame(&mut self) -> Res<AMQPFrame> {
        loop {
            if !self.buf.is_empty()
                && let Ok(len) = frame_len(&self.buf[..])
                && self.buf.len() as u64 >= len
            {
                let bytes: Vec<u8> = self.buf.drain(..len as usize).collect();
                let (_, f) = parse_frame(&bytes[..]).map_err(|e| format!("parse: {e:?}"))?;
                if matches!(f, AMQPFrame::Heartbeat) {
                    continue;
                }
                return Ok(f);
            }
            let mut tmp = [0u8; 64 * 1024];
            let n = self.rd.read(&mut tmp).await?;
            if n == 0 {
                return Err("connection closed".into());
            }
            self.buf.extend_from_slice(&tmp[..n]);
        }
    }

    /// Next method frame, skipping content frames.
    async fn method(&mut self) -> Res<AMQPClass> {
        loop {
            if let AMQPFrame::Method(_, m) = self.frame().await? {
                return Ok(m);
            }
        }
    }
}

fn method(ch: u16, m: AMQPClass) -> AMQPFrame {
    AMQPFrame::Method(ch, m)
}

async fn run_connection(
    addr: String,
    exchange: String,
    queue_name: String,
    prefetch: u16,
    seconds: u64,
    replay_from: Option<i64>,
) -> Res<u64> {
    let s = TcpStream::connect(&addr).await?;
    s.set_nodelay(true)?;
    let (rd, mut wr) = s.into_split();
    let mut r = Reader { rd, buf: Vec::new() };
    wr.write_all(b"AMQP\x00\x00\x09\x01").await?;
    r.frame().await?; // Start
    wr.write_all(&encode(&[method(
        0,
        AMQPClass::Connection(connection::AMQPMethod::StartOk(connection::StartOk {
            client_properties: FieldTable::default(),
            mechanism: ShortString::from("PLAIN"),
            response: LongString::from("\0guest\0guest"),
            locale: ShortString::from("en_US"),
        })),
    )]))
    .await?;
    match r.frame().await? {
        AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::Tune(t))) => {
            wr.write_all(&encode(&[method(
                0,
                AMQPClass::Connection(connection::AMQPMethod::TuneOk(connection::TuneOk {
                    channel_max: t.channel_max,
                    frame_max: t.frame_max,
                    heartbeat: t.heartbeat.max(60),
                })),
            )]))
            .await?;
        }
        other => return Err(format!("expected Tune, got {other:?}").into()),
    }
    // One step at a time: the broker reads Channel.Open only after OpenOk.
    wr.write_all(&encode(&[method(
        0,
        AMQPClass::Connection(connection::AMQPMethod::Open(connection::Open { virtual_host: ShortString::from("/") })),
    )]))
    .await?;
    r.method().await?; // OpenOk
    wr.write_all(&encode(&[method(1, AMQPClass::Channel(channel::AMQPMethod::Open(channel::Open {})))])).await?;
    r.method().await?; // Channel.OpenOk

    let mut bind_args = FieldTable::default();
    bind_args.insert(ShortString::from("x-replay-from"), AMQPValue::LongLongInt(replay_from.unwrap_or(1)));
    let mut setup = vec![
        method(
            1,
            AMQPClass::Queue(queue::AMQPMethod::Declare(queue::Declare {
                queue: ShortString::from(queue_name.clone()),
                passive: false,
                durable: true,
                exclusive: false,
                auto_delete: false,
                nowait: false,
                arguments: FieldTable::default(),
            })),
        ),
        method(
            1,
            AMQPClass::Queue(queue::AMQPMethod::Bind(queue::Bind {
                queue: ShortString::from(queue_name.clone()),
                exchange: ShortString::from(exchange),
                routing_key: ShortString::from("k"),
                nowait: false,
                arguments: bind_args,
            })),
        ),
        method(
            1,
            AMQPClass::Basic(basic::AMQPMethod::Qos(basic::Qos { prefetch_count: prefetch, global: false })),
        ),
        method(
            1,
            AMQPClass::Basic(basic::AMQPMethod::Consume(basic::Consume {
                queue: ShortString::from(queue_name),
                consumer_tag: ShortString::from(""),
                no_local: false,
                no_ack: false,
                exclusive: false,
                nowait: false,
                arguments: FieldTable::default(),
            })),
        ),
    ];
    if replay_from.is_none() {
        setup.remove(1); // no Queue.Bind
    }
    let replies = setup.len();
    wr.write_all(&encode(&setup)).await?;
    for _ in 0..replies {
        r.method().await?; // DeclareOk, [BindOk,] QosOk, ConsumeOk
    }

    // Ack every delivery: aggregates deliver one event at a time until it is
    // acked, so batching acks would stall them. Acks are buffered and written
    // once the read buffer has no complete frame left.
    let end = Instant::now() + Duration::from_secs(seconds);
    let mut delivered = 0u64;
    let mut acks = Vec::new();
    loop {
        let left = end.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        let f = match tokio::time::timeout(left, r.frame()).await {
            Ok(f) => f?,
            Err(_) => break,
        };
        if let AMQPFrame::Method(_, AMQPClass::Basic(basic::AMQPMethod::Deliver(d))) = f {
            delivered += 1;
            acks.push(method(
                1,
                AMQPClass::Basic(basic::AMQPMethod::Ack(basic::Ack { delivery_tag: d.delivery_tag, multiple: false })),
            ));
        }
        let pending = frame_len(&r.buf[..]).is_ok_and(|len| r.buf.len() as u64 >= len);
        if !pending && !acks.is_empty() {
            wr.write_all(&encode(&acks)).await?;
            acks.clear();
        }
    }
    Ok(delivered)
}

#[tokio::main]
async fn main() -> Res<()> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 6 {
        eprintln!("usage: amqp_replay <host:port> <exchange> <connections> <prefetch> <seconds> [queue_prefix] [replay_from|none]");
        std::process::exit(2);
    }
    let (host, exchange) = (a[1].clone(), a[2].clone());
    let conns: usize = a[3].parse()?;
    let prefetch: u16 = a[4].parse()?;
    let seconds: u64 = a[5].parse()?;
    let prefix = a.get(6).cloned().unwrap_or_else(|| "replay".into());
    let replay_from: Option<i64> = match a.get(7).map(String::as_str) {
        None => Some(1),
        Some("none") => None,
        Some(n) => Some(n.parse()?),
    };
    let started = Instant::now();
    let tasks: Vec<_> = (0..conns)
        .map(|i| tokio::spawn(run_connection(host.clone(), exchange.clone(), format!("{prefix}-{i}"), prefetch, seconds, replay_from)))
        .collect();
    let (mut delivered, mut failed) = (0u64, 0usize);
    for (i, t) in tasks.into_iter().enumerate() {
        match t.await? {
            Ok(n) => delivered += n,
            Err(e) => {
                eprintln!("connection {i}: {e}");
                failed += 1;
            }
        }
    }
    println!(
        "{{\"delivered\":{delivered},\"failed_connections\":{failed},\"seconds\":{:.2},\"msgs_per_s\":{}}}",
        started.elapsed().as_secs_f64(),
        (delivered as f64 / seconds as f64) as u64,
    );
    Ok(())
}
