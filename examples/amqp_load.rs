//! AMQP 0-9-1 load generator for GuaraMQ benchmarks.
//!
//! Python/Pika publishers are synchronous and saturate the client machine
//! long before the broker; this generator keeps a window of unconfirmed
//! publishes per connection (pipelined publisher confirms) and measures the
//! publish → confirm latency of every message.
//!
//! ```text
//! cargo run --release --example amqp_load -- \
//!     <host:port[,host:port...]> <exchange[,exchange...]> <connections> <window> <seconds> [payload_bytes]
//! ```
//! Connection *i* uses node *i mod nodes*, exchange *i mod exchanges* and
//! AggregateId `load-{i}`. Prints one JSON line with the totals.

use amq_protocol::frame::{AMQPContentHeader, AMQPFrame, frame_len, gen_frame, parse_frame};
use amq_protocol::protocol::basic::AMQPProperties;
use amq_protocol::protocol::{AMQPClass, basic, channel, confirm, connection};
use amq_protocol::types::{AMQPValue, FieldTable, LongString, ShortString};
use std::collections::VecDeque;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn encode(frames: &[AMQPFrame], out: &mut Vec<u8>) {
    for f in frames {
        let buf = std::mem::take(out);
        *out = cookie_factory::gen_simple(gen_frame(f), buf).expect("encode frame");
    }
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
}

async fn send(wr: &mut tokio::net::tcp::OwnedWriteHalf, frames: &[AMQPFrame]) -> Res<()> {
    let mut out = Vec::new();
    encode(frames, &mut out);
    wr.write_all(&out).await?;
    Ok(())
}

fn method(ch: u16, m: AMQPClass) -> AMQPFrame {
    AMQPFrame::Method(ch, m)
}

struct Outcome {
    confirmed: u64,
    nacked: u64,
    latencies_us: Vec<u64>,
}

async fn run_connection(
    addr: String,
    exchange: String,
    agg: String,
    window: usize,
    seconds: u64,
    payload: usize,
) -> Res<Outcome> {
    let s = TcpStream::connect(&addr).await?;
    s.set_nodelay(true)?;
    let (rd, mut wr) = s.into_split();
    let mut r = Reader { rd, buf: Vec::new() };
    wr.write_all(b"AMQP\x00\x00\x09\x01").await?;
    // Start -> StartOk
    r.frame().await?;
    send(
        &mut wr,
        &[method(
            0,
            AMQPClass::Connection(connection::AMQPMethod::StartOk(connection::StartOk {
                client_properties: FieldTable::default(),
                mechanism: ShortString::from("PLAIN"),
                response: LongString::from("\0guest\0guest"),
                locale: ShortString::from("en_US"),
            })),
        )],
    )
    .await?;
    let frame_max = match r.frame().await? {
        AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::Tune(t))) => {
            send(
                &mut wr,
                &[method(
                    0,
                    AMQPClass::Connection(connection::AMQPMethod::TuneOk(connection::TuneOk {
                        channel_max: t.channel_max,
                        frame_max: t.frame_max,
                        heartbeat: t.heartbeat.max(60),
                    })),
                )],
            )
            .await?;
            t.frame_max
        }
        other => return Err(format!("expected Tune, got {other:?}").into()),
    };
    send(
        &mut wr,
        &[method(
            0,
            AMQPClass::Connection(connection::AMQPMethod::Open(connection::Open {
                virtual_host: ShortString::from("/"),
            })),
        )],
    )
    .await?;
    r.frame().await?; // OpenOk
    send(&mut wr, &[method(1, AMQPClass::Channel(channel::AMQPMethod::Open(channel::Open {})))]).await?;
    r.frame().await?; // Channel.OpenOk
    send(
        &mut wr,
        &[method(1, AMQPClass::Confirm(confirm::AMQPMethod::Select(confirm::Select { nowait: false })))],
    )
    .await?;
    r.frame().await?; // SelectOk

    // Acks flow back through a channel so the writer never blocks on reads.
    let (ack_tx, mut ack_rx) = mpsc::unbounded_channel::<(u64, bool, bool)>();
    tokio::spawn(async move {
        while let Ok(f) = r.frame().await {
            match f {
                AMQPFrame::Method(_, AMQPClass::Basic(basic::AMQPMethod::Ack(a))) => {
                    let _ = ack_tx.send((a.delivery_tag, a.multiple, true));
                }
                AMQPFrame::Method(_, AMQPClass::Basic(basic::AMQPMethod::Nack(n))) => {
                    let _ = ack_tx.send((n.delivery_tag, n.multiple, false));
                }
                AMQPFrame::Method(_, AMQPClass::Channel(channel::AMQPMethod::Close(c))) => {
                    eprintln!("channel closed: {} {}", c.reply_code, c.reply_text);
                    break;
                }
                _ => {}
            }
        }
    });

    let mut headers = FieldTable::default();
    headers.insert(ShortString::from("x-aggregate-id"), AMQPValue::LongString(LongString::from(agg)));
    // Persistent, so brokers that honor delivery_mode (RabbitMQ classic
    // queues) also write every message to disk before confirming it.
    let props = AMQPProperties::default().with_headers(headers).with_delivery_mode(2);
    let body = vec![b'x'; payload];
    let chunk = (frame_max as usize).saturating_sub(8).max(1);
    let publish = |out: &mut Vec<u8>| {
        let mut frames = vec![
            method(
                1,
                AMQPClass::Basic(basic::AMQPMethod::Publish(basic::Publish {
                    exchange: ShortString::from(exchange.clone()),
                    routing_key: ShortString::from("k"),
                    mandatory: false,
                    immediate: false,
                })),
            ),
            AMQPFrame::Header(
                1,
                AMQPContentHeader {
                    class_id: basic::CLASS_ID,
                    body_size: body.len() as u64,
                    properties: props.clone(),
                },
            ),
        ];
        for c in body.chunks(chunk) {
            frames.push(AMQPFrame::Body(1, c.to_vec()));
        }
        encode(&frames, out);
    };

    let end = Instant::now() + Duration::from_secs(seconds);
    let mut inflight: VecDeque<(u64, Instant)> = VecDeque::new();
    let mut next_tag = 1u64;
    let mut out = Outcome {
        confirmed: 0,
        nacked: 0,
        latencies_us: Vec::new(),
    };
    loop {
        let now = Instant::now();
        if now < end && inflight.len() < window {
            let mut buf = Vec::new();
            while inflight.len() < window {
                publish(&mut buf);
                inflight.push_back((next_tag, Instant::now()));
                next_tag += 1;
            }
            wr.write_all(&buf).await?;
        }
        if inflight.is_empty() {
            break;
        }
        let wait = if now < end {
            Duration::from_secs(10)
        } else {
            Duration::from_secs(15)
        };
        let Ok(Some((tag, multiple, ok))) = tokio::time::timeout(wait, ack_rx.recv()).await else {
            break;
        };
        let now = Instant::now();
        while let Some(&(t, sent)) = inflight.front() {
            if t > tag || (!multiple && t != tag) {
                break;
            }
            inflight.pop_front();
            if ok {
                out.confirmed += 1;
                out.latencies_us.push(now.duration_since(sent).as_micros() as u64);
            } else {
                out.nacked += 1;
            }
        }
    }
    Ok(out)
}

#[tokio::main]
async fn main() -> Res<()> {
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 6 {
        eprintln!("usage: amqp_load <hosts> <exchanges> <connections> <window> <seconds> [payload]");
        std::process::exit(2);
    }
    let hosts: Vec<String> = a[1].split(',').map(String::from).collect();
    let exchanges: Vec<String> = a[2].split(',').map(String::from).collect();
    let conns: usize = a[3].parse()?;
    let window: usize = a[4].parse()?;
    let seconds: u64 = a[5].parse()?;
    let payload: usize = a.get(6).map(|p| p.parse()).transpose()?.unwrap_or(1024);
    let started = Instant::now();
    let mut tasks = Vec::new();
    for i in 0..conns {
        tasks.push(tokio::spawn(run_connection(
            hosts[i % hosts.len()].clone(),
            exchanges[i % exchanges.len()].clone(),
            format!("load-{i}"),
            window,
            seconds,
            payload,
        )));
    }
    let (mut confirmed, mut nacked, mut failed) = (0u64, 0u64, 0usize);
    let mut lat = Vec::new();
    let mut per_exchange = vec![0u64; exchanges.len()];
    for (i, t) in tasks.into_iter().enumerate() {
        match t.await? {
            Ok(o) => {
                confirmed += o.confirmed;
                nacked += o.nacked;
                per_exchange[i % exchanges.len()] += o.confirmed;
                lat.extend(o.latencies_us);
            }
            Err(e) => {
                eprintln!("connection {i}: {e}");
                failed += 1;
            }
        }
    }
    lat.sort_unstable();
    let pct = |p: f64| lat.get(((lat.len() as f64 * p) as usize).min(lat.len().saturating_sub(1))).copied().unwrap_or(0);
    println!(
        "{{\"confirmed\":{confirmed},\"nacked\":{nacked},\"failed_connections\":{failed},\"seconds\":{:.2},\"msgs_per_s\":{},\"p50_ms\":{:.2},\"p99_ms\":{:.2},\"per_exchange\":{:?}}}",
        started.elapsed().as_secs_f64(),
        (confirmed as f64 / seconds as f64) as u64,
        pct(0.50) as f64 / 1000.0,
        pct(0.99) as f64 / 1000.0,
        per_exchange,
    );
    Ok(())
}
