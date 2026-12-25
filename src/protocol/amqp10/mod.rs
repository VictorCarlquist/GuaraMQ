//! AMQP 1.0 adapter (Phase 2) on the same port 5672, selected by the
//! protocol sniffer. It emits exactly the same `CoreCommand`s as the
//! AMQP 0-9-1 adapter, so both protocols share exchanges-as-logs, queues,
//! fencing tokens and the DLQ (cross-protocol interoperability).
//!
//! | Core operation | AMQP 1.0 |
//! |---|---|
//! | publish destination | sender link to `/exchanges/{name}` (or `/exchanges/{name}/{routing-key}`, `/queues/{name}`) |
//! | routing key | `subject` |
//! | AggregateId / expected_version / message id | `group_id` / `group_sequence` / `message_id` |
//! | business headers | `application_properties` (`x-` keys are control metadata) |
//! | consume | receiver link from `/queues/{name}` (auto-created when `dynamic`) |
//! | flow control / pause | `link-credit` (`Flow(link-credit = 0)` stops new deliveries) |
//! | ack / retry / DLQ | `Accepted` / `Released` or `Modified` / `Rejected` |
//! | publish result | `Accepted` / `Rejected` (`guaramq:version-conflict`, ...) |
//! | fencing token | `application_properties["x-lock-epoch"]` |
//! | topology | `$management` node (HTTP-over-AMQP style requests) |
//!
//! Rules: SASL `PLAIN` (or `ANONYMOUS` with the default guest credentials),
//! `idle-time-out > 0` required, pre-settled consumer links refused.

mod convert;

use crate::config::Config;
use crate::core::BrokerRef;
use crate::core::api::{DELIVERY_BATCH, DeliveryReader, ReadDelivery, take_deliveries};
use crate::core::command::{
    ConnectionId, ConsumerId, ConsumerSpec, CoreCommand, CoreReply, Delivery, ExchangeKind,
    ExchangeSpec, LockToken, OutboundEvent, PublishReceipt, PublishRequest, QueueSpec,
};
use crate::core::error::CoreError;
use crate::core::message::control;
use crate::core::value::{FieldValue, HeaderMap};
use crate::storage::traits::StoredEvent;
use crate::server::connection::{Outbound, spawn_writer};
use crate::server::sniffer::{AMQP_10_HEADER, AMQP_10_SASL_HEADER, Protocol};
use bytes::{Bytes, BytesMut};
use convert::*;
use fe2o3_amqp_types::definitions::{AmqpError, ErrorCondition, Handle, Role, SenderSettleMode};
use fe2o3_amqp_types::messaging::message::__private::{Deserializable, Serializable};
use fe2o3_amqp_types::messaging::{
    Accepted, AmqpValue, ApplicationProperties, Body, Data, DeliveryState, Message, MessageId,
    Properties, Rejected, Target, TargetArchetype,
};
use fe2o3_amqp_types::performatives::{
    Attach, Begin, ChannelMax, Close, Detach, Disposition, End, Flow, MaxFrameSize, Open,
    Performative, Transfer,
};
use fe2o3_amqp_types::primitives::{Array, Binary, OrderedMap, Value};
use fe2o3_amqp_types::sasl::{SaslCode, SaslInit, SaslMechanisms, SaslOutcome};
use serde_amqp::extensions::TransparentVec;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use crate::server::{Conn as ClientStream, ConnReader};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

const FRAME_AMQP: u8 = 0x00;
const FRAME_SASL: u8 = 0x01;
const PUBLISH_CREDIT: u32 = 256;
const MIN_FRAME: u32 = 512;

type AmqpErr = fe2o3_amqp_types::definitions::Error;

fn amqp_error(cond: AmqpError, text: &str) -> AmqpErr {
    AmqpErr {
        condition: ErrorCondition::AmqpError(cond),
        description: Some(text.to_string()),
        info: None,
    }
}

fn core_to_amqp_error(e: &CoreError) -> AmqpErr {
    let custom = |sym: &str| AmqpErr {
        condition: ErrorCondition::Custom(convert::sym(sym)),
        description: Some(e.to_string()),
        info: None,
    };
    match e {
        CoreError::NotFound(_) => amqp_error(AmqpError::NotFound, &e.to_string()),
        CoreError::AccessRefused(_) => amqp_error(AmqpError::UnauthorizedAccess, &e.to_string()),
        CoreError::ResourceLocked(_) => amqp_error(AmqpError::ResourceLocked, &e.to_string()),
        CoreError::NotImplemented(_) => amqp_error(AmqpError::NotImplemented, &e.to_string()),
        CoreError::PreconditionFailed(_) | CoreError::NoAckNotAllowed => {
            amqp_error(AmqpError::PreconditionFailed, &e.to_string())
        }
        CoreError::VersionConflict { .. } => custom("guaramq:version-conflict"),
        CoreError::MissingAggregateId(_) => custom("guaramq:missing-aggregate-id"),
        CoreError::DiskFull | CoreError::MemoryHigh => amqp_error(AmqpError::ResourceLimitExceeded, &e.to_string()),
        CoreError::Internal(_) | CoreError::NotLeader(_) => {
            amqp_error(AmqpError::InternalError, &e.to_string())
        }
    }
}

fn frame(ftype: u8, channel: u16, body: &[u8]) -> Vec<u8> {
    let size = (8 + body.len()) as u32;
    let mut f = Vec::with_capacity(size as usize);
    f.extend_from_slice(&size.to_be_bytes());
    f.push(2);
    f.push(ftype);
    f.extend_from_slice(&channel.to_be_bytes());
    f.extend_from_slice(body);
    f
}

fn perf_frame(channel: u16, perf: &Performative, payload: &[u8]) -> Vec<u8> {
    let mut body = serde_amqp::to_vec(perf).unwrap_or_default();
    body.extend_from_slice(payload);
    frame(FRAME_AMQP, channel, &body)
}

/// Length of the described list at the start of `b` (performative), so the
/// remaining bytes are the transfer payload.
fn described_len(b: &[u8]) -> Option<usize> {
    if b.first()? != &0x00 {
        return None;
    }
    let mut p = 1;
    p += match *b.get(p)? {
        0x53 => 2,
        0x80 => 9,
        0x44 => 1,
        0xa3 => 2 + *b.get(p + 1)? as usize,
        0xb3 => 5 + u32::from_be_bytes(b.get(p + 1..p + 5)?.try_into().ok()?) as usize,
        _ => return None,
    };
    p += match *b.get(p)? {
        0x45 => 1,
        0xc0 => 2 + *b.get(p + 1)? as usize,
        0xd0 => 5 + u32::from_be_bytes(b.get(p + 1..p + 5)?.try_into().ok()?) as usize,
        _ => return None,
    };
    (p <= b.len()).then_some(p)
}

struct RawFrame {
    ftype: u8,
    channel: u16,
    body: Bytes,
}

async fn read_frame(
    rd: &mut ConnReader,
    buf: &mut BytesMut,
    max: u32,
) -> io::Result<Option<RawFrame>> {
    loop {
        if buf.len() >= 8 {
            let size = u32::from_be_bytes(buf[..4].try_into().unwrap());
            if size < 8 || size > max.max(MIN_FRAME) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid AMQP 1.0 frame size",
                ));
            }
            if buf.len() >= size as usize {
                let f = buf.split_to(size as usize).freeze();
                let doff = (f[4] as usize * 4).max(8);
                if doff > f.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid data offset",
                    ));
                }
                return Ok(Some(RawFrame {
                    ftype: f[5],
                    channel: u16::from_be_bytes([f[6], f[7]]),
                    body: f.slice(doff..),
                }));
            }
        }
        if rd.read_buf(buf).await? == 0 {
            return Ok(None);
        }
    }
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let Ok(v) =
                u8::from_str_radix(std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("zz"), 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Parsed link address.
#[derive(Clone, Debug, PartialEq)]
enum Address {
    Exchange {
        name: String,
        routing_key: Option<String>,
    },
    Queue(String),
    Management,
}

fn parse_address(a: &str) -> Option<Address> {
    if a == "$management" || a == "/management" {
        return Some(Address::Management);
    }
    let parts: Vec<&str> = a.trim_start_matches('/').split('/').collect();
    match parts.as_slice() {
        ["exchanges", name] | ["exchange", name] => Some(Address::Exchange {
            name: percent_decode(name),
            routing_key: None,
        }),
        ["exchanges", name, rk] | ["exchange", name, rk] => Some(Address::Exchange {
            name: percent_decode(name),
            routing_key: Some(percent_decode(rk)),
        }),
        ["queues", q] | ["queue", q] => Some(Address::Queue(percent_decode(q))),
        _ => None,
    }
}

/// SASL negotiation (if requested) and protocol header exchange.
async fn handshake(
    stream: &mut ClientStream,
    first: Protocol,
    cfg: &Config,
    buf: &mut BytesMut,
) -> io::Result<Option<Arc<crate::auth::Principal>>> {
    let auth = cfg.auth();
    // ANONYMOUS only in development mode with the default credentials.
    let anonymous_ok = !auth.enforced() && cfg.username == "guest" && cfg.password == "guest";
    let anonymous = || auth.authenticate(&cfg.username, &cfg.password);
    if first == Protocol::Amqp10Sasl {
        stream.write_all(&AMQP_10_SASL_HEADER).await?;
        let mechs = SaslMechanisms {
            sasl_server_mechanisms: Array(if anonymous_ok {
                vec![sym("PLAIN"), sym("ANONYMOUS")]
            } else {
                vec![sym("PLAIN")]
            }),
        };
        stream
            .write_all(&frame(
                FRAME_SASL,
                0,
                &serde_amqp::to_vec(&mechs).unwrap_or_default(),
            ))
            .await?;
        let (mut rd, mut wr) = tokio::io::split(&mut *stream);
        let init: SaslInit = loop {
            if buf.len() >= 8 {
                let size = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
                if !(8..=65536).contains(&size) {
                    return Ok(None);
                }
                if buf.len() >= size {
                    let f = buf.split_to(size);
                    let doff = (f[4] as usize * 4).max(8);
                    match serde_amqp::from_slice::<SaslInit>(&f[doff..]) {
                        Ok(i) => break i,
                        Err(_) => return Ok(None),
                    }
                }
            }
            if rd.read_buf(buf).await? == 0 {
                return Ok(None);
            }
        };
        let principal = match init.mechanism.0.as_str() {
            "ANONYMOUS" if anonymous_ok => anonymous(),
            "PLAIN" => init
                .initial_response
                .as_ref()
                .and_then(|r| auth.authenticate_plain(r)),
            _ => None,
        };
        let ok = principal.is_some();
        let outcome = SaslOutcome {
            code: if ok { SaslCode::Ok } else { SaslCode::Auth },
            additional_data: None,
        };
        wr.write_all(&frame(
            FRAME_SASL,
            0,
            &serde_amqp::to_vec(&outcome).unwrap_or_default(),
        ))
        .await?;
        if !ok {
            tracing::warn!(target: "audit", "AMQP 1.0 SASL authentication refused");
            return Ok(None);
        }
        // Next comes the plain AMQP 1.0 protocol header.
        while buf.len() < 8 {
            if rd.read_buf(buf).await? == 0 {
                return Ok(None);
            }
        }
        let h = buf.split_to(8);
        if h[..] != AMQP_10_HEADER {
            return Ok(None);
        }
        drop((rd, wr));
        stream.write_all(&AMQP_10_HEADER).await?;
        return Ok(principal);
    }
    if !anonymous_ok {
        // Plain AMQP 1.0 without SASL is only allowed in development mode
        // with the default credentials.
        stream.write_all(&AMQP_10_SASL_HEADER).await?;
        return Ok(None);
    }
    stream.write_all(&AMQP_10_HEADER).await?;
    Ok(anonymous())
}

/// Entry point after the sniffer has consumed the 8-byte header.
pub async fn serve(
    mut stream: ClientStream,
    peer: Option<std::net::SocketAddr>,
    first: Protocol,
    broker: BrokerRef,
    cfg: Arc<Config>,
    conn_id: ConnectionId,
) -> io::Result<()> {
    let mut buf = BytesMut::with_capacity(64 * 1024);
    let principal = match tokio::time::timeout(
        Duration::from_secs(10),
        handshake(&mut stream, first, &cfg, &mut buf),
    )
    .await
    {
        Ok(Ok(Some(p))) => p,
        _ => return Ok(()),
    };
    let broker = crate::auth::broker::scope(broker, principal);
    let (mut rd, wr) = tokio::io::split(stream);
    let send_timeout = Duration::from_secs((cfg.heartbeat_sec as u64 * 2).max(5));
    let (out, writer) = spawn_writer(wr, cfg.outbound_buffer, send_timeout);

    // Open: idle-time-out is mandatory (detects half-open connections).
    let open = match tokio::time::timeout(
        Duration::from_secs(10),
        read_frame(&mut rd, &mut buf, cfg.frame_max),
    )
    .await
    {
        Ok(Ok(Some(f))) if f.ftype == FRAME_AMQP => match described_len(&f.body)
            .and_then(|n| serde_amqp::from_slice::<Performative>(&f.body[..n]).ok())
        {
            Some(Performative::Open(o)) => o,
            _ => return Ok(()),
        },
        _ => return Ok(()),
    };
    let our_idle_ms = cfg.heartbeat_sec as u32 * 1000;
    let our_open = Performative::Open(Open {
        container_id: format!("guaramq-{}", env!("CARGO_PKG_VERSION")),
        hostname: None,
        max_frame_size: MaxFrameSize(cfg.frame_max),
        channel_max: ChannelMax(cfg.channel_max),
        idle_time_out: Some(our_idle_ms),
        outgoing_locales: None,
        incoming_locales: None,
        offered_capabilities: None,
        desired_capabilities: None,
        properties: None,
    });
    let _ = out.send(Bytes::from(perf_frame(0, &our_open, &[]))).await;
    let peer_idle = open.idle_time_out.unwrap_or(0);
    if peer_idle == 0 {
        let close = Performative::Close(Close {
            error: Some(amqp_error(
                AmqpError::NotAllowed,
                "idle-time-out is mandatory (heartbeat > 0)",
            )),
        });
        let _ = out.send(Bytes::from(perf_frame(0, &close, &[]))).await;
        drop(out);
        let _ = writer.await;
        return Ok(());
    }
    let frame_max = open.max_frame_size.0.min(cfg.frame_max).max(MIN_FRAME);
    tracing::info!(conn_id, ?peer, container = %open.container_id, "AMQP 1.0 connection open");

    let (dl_tx, dl_rx) = mpsc::channel(cfg.delivery_buffer.max(16));
    let (conf_tx, conf_rx) = mpsc::unbounded_channel();
    let confirm_task = tokio::spawn(confirm_loop(conf_rx, out.clone()));
    let mut conn = Conn {
        conn_id,
        broker: broker.clone(),
        out,
        frame_max,
        sessions: HashMap::new(),
        dl_tx,
        conf_tx,
        mgmt_replies: Vec::new(),
    };
    let reason = conn
        .run(
            &mut rd,
            &mut buf,
            dl_rx,
            Duration::from_millis(peer_idle as u64),
            Duration::from_millis(our_idle_ms as u64),
            cfg.frame_max,
        )
        .await;
    tracing::info!(conn_id, ?peer, %reason, "AMQP 1.0 connection closed");
    let consumers: Vec<(String, ConsumerId)> = conn
        .sessions
        .drain()
        .flat_map(|(_, s)| s.links.into_values())
        .filter_map(|l| match l {
            Link::Consumer {
                queue,
                consumer_id: Some(id),
                ..
            } => Some((queue, id)),
            _ => None,
        })
        .collect();
    for (queue, consumer_id) in consumers {
        let _ = broker
            .handle(CoreCommand::ConsumerGone { queue, consumer_id })
            .await;
    }
    let _ = broker
        .handle(CoreCommand::ConnectionClosed {
            connection_id: conn_id,
        })
        .await;
    drop(conn);
    confirm_task.abort();
    let _ = writer.await;
    Ok(())
}

enum Link {
    Publisher {
        exchange: String,
        default_rk: Option<String>,
        credit: u32,
        delivery_count: u32,
    },
    Consumer {
        queue: String,
        tag: String,
        consumer_id: Option<ConsumerId>,
        credit: u32,
        delivery_count: u32,
    },
    MgmtIn {
        credit: u32,
        delivery_count: u32,
    },
    MgmtOut {
        credit: u32,
        delivery_count: u32,
    },
}

#[derive(Default)]
struct Session {
    next_incoming_id: u32,
    next_outgoing_id: u32,
    links: HashMap<u32, Link>,
    /// Our outgoing delivery-id -> (queue, fencing token).
    unsettled: HashMap<u32, (String, LockToken)>,
    /// Multi-frame transfer being received: (handle, delivery_id, settled, bytes).
    partial: Option<(u32, u32, bool, Vec<u8>)>,
}

struct PendingOutcome {
    channel: u16,
    delivery_id: u32,
    rx: oneshot::Receiver<Result<PublishReceipt, CoreError>>,
}

/// Resolves publish outcomes in order and writes the dispositions.
async fn confirm_loop(mut rx: mpsc::UnboundedReceiver<PendingOutcome>, out: Outbound) {
    while let Some(p) = rx.recv().await {
        let res =
            p.rx.await
                .unwrap_or_else(|_| Err(CoreError::Internal("exchange stopped".into())));
        let state = match res {
            Ok(_) => DeliveryState::Accepted(Accepted {}),
            Err(e) => {
                tracing::info!(%e, "AMQP 1.0 publish rejected");
                DeliveryState::Rejected(Rejected {
                    error: Some(core_to_amqp_error(&e)),
                })
            }
        };
        let d = Performative::Disposition(Disposition {
            role: Role::Receiver,
            first: p.delivery_id,
            last: None,
            settled: true,
            state: Some(state),
            batchable: false,
        });
        if out
            .send(Bytes::from(perf_frame(p.channel, &d, &[])))
            .await
            .is_err()
        {
            break;
        }
    }
}

struct Conn {
    conn_id: ConnectionId,
    broker: BrokerRef,
    out: Outbound,
    frame_max: u32,
    sessions: HashMap<u16, Session>,
    dl_tx: mpsc::Sender<OutboundEvent>,
    conf_tx: mpsc::UnboundedSender<PendingOutcome>,
    /// Management responses waiting for credit: (channel, message bytes).
    mgmt_replies: Vec<(u16, Vec<u8>)>,
}

fn route_of(channel: u16, handle: u32) -> u64 {
    ((channel as u64) << 32) | handle as u64
}

impl Conn {
    async fn send(&self, channel: u16, perf: Performative, payload: &[u8]) -> Result<(), String> {
        self.out
            .send(Bytes::from(perf_frame(channel, &perf, payload)))
            .await
            .map_err(|_| "slow peer".to_string())
    }

    async fn run(
        &mut self,
        rd: &mut ConnReader,
        buf: &mut BytesMut,
        mut dl_rx: mpsc::Receiver<OutboundEvent>,
        peer_idle: Duration,
        our_idle: Duration,
        max_in: u32,
    ) -> String {
        let mut hb = tokio::time::interval((peer_idle / 2).max(Duration::from_millis(100)));
        hb.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_recv = Instant::now();
        let mut pending = Vec::new();
        let mut reader = DeliveryReader::default();
        loop {
            let step: Result<bool, String> = tokio::select! {
                f = read_frame(rd, buf, max_in) => match f {
                    Ok(Some(f)) => { last_recv = Instant::now(); self.on_frame(f).await }
                    Ok(None) => Err("peer closed".into()),
                    Err(e) => Err(e.to_string()),
                },
                // One read at a time, next to the socket: deliveries keep
                // their order, and a slow read holds back nothing else.
                (read, rest) = reader.finished(), if reader.is_reading() => {
                    pending.splice(0..0, rest.into_iter().map(OutboundEvent::Deliver));
                    self.on_read(read).await.map(|_| true)
                }
                _ = std::future::ready(()), if !pending.is_empty() && !reader.is_reading() =>
                    self.on_pending(&mut pending, &mut reader).await.map(|_| true),
                1.. = dl_rx.recv_many(&mut pending, DELIVERY_BATCH), if pending.is_empty() && !reader.is_reading() => Ok(true),
                _ = hb.tick() => {
                    if last_recv.elapsed() > our_idle * 2 {
                        Err("idle-time-out exceeded (half-open connection)".into())
                    } else {
                        // Empty frame = heartbeat.
                        self.out.send(Bytes::from(frame(FRAME_AMQP, 0, &[]))).await.map(|_| true).map_err(|_| "slow peer".into())
                    }
                }
            };
            match step {
                Ok(true) => {}
                Ok(false) => return "closed by peer".into(),
                Err(e) => return e,
            }
        }
    }

    /// `Ok(false)` ends the connection cleanly.
    async fn on_frame(&mut self, f: RawFrame) -> Result<bool, String> {
        if f.body.is_empty() {
            return Ok(true); // heartbeat
        }
        let n = described_len(&f.body).ok_or("malformed performative")?;
        let perf: Performative =
            serde_amqp::from_slice(&f.body[..n]).map_err(|e| format!("decode error: {e}"))?;
        let payload = f.body.slice(n..);
        let ch = f.channel;
        match perf {
            Performative::Begin(b) => {
                let s = Session {
                    next_incoming_id: b.next_outgoing_id,
                    next_outgoing_id: 1,
                    ..Default::default()
                };
                self.sessions.insert(ch, s);
                self.send(
                    ch,
                    Performative::Begin(Begin {
                        remote_channel: Some(ch),
                        next_outgoing_id: 1,
                        incoming_window: 65_536,
                        outgoing_window: 65_536,
                        handle_max: Handle(u32::MAX),
                        offered_capabilities: None,
                        desired_capabilities: None,
                        properties: None,
                    }),
                    &[],
                )
                .await?;
            }
            Performative::Attach(a) => self.on_attach(ch, a).await?,
            Performative::Flow(fl) => self.on_flow(ch, fl).await?,
            Performative::Transfer(t) => self.on_transfer(ch, t, &payload).await?,
            Performative::Disposition(d) => self.on_disposition(ch, d).await?,
            Performative::Detach(d) => {
                let handle = d.handle.0;
                if let Some(link) = self
                    .sessions
                    .get_mut(&ch)
                    .and_then(|s| s.links.remove(&handle))
                    && let Link::Consumer {
                        queue,
                        consumer_id: Some(id),
                        ..
                    } = link
                {
                    let _ = self
                        .broker
                        .handle(CoreCommand::ConsumerGone {
                            queue,
                            consumer_id: id,
                        })
                        .await;
                }
                self.send(
                    ch,
                    Performative::Detach(Detach {
                        handle: Handle(handle),
                        closed: true,
                        error: None,
                    }),
                    &[],
                )
                .await?;
            }
            Performative::End(_) => {
                if let Some(s) = self.sessions.remove(&ch) {
                    for link in s.links.into_values() {
                        if let Link::Consumer {
                            queue,
                            consumer_id: Some(id),
                            ..
                        } = link
                        {
                            let _ = self
                                .broker
                                .handle(CoreCommand::ConsumerGone {
                                    queue,
                                    consumer_id: id,
                                })
                                .await;
                        }
                    }
                }
                self.send(ch, Performative::End(End { error: None }), &[])
                    .await?;
            }
            Performative::Close(_) => {
                let _ = self
                    .send(0, Performative::Close(Close { error: None }), &[])
                    .await;
                return Ok(false);
            }
            Performative::Open(_) => return Err("unexpected open".into()),
        }
        Ok(true)
    }

    async fn reject_link(
        &mut self,
        ch: u16,
        a: &Attach,
        our_role: Role,
        err: AmqpErr,
    ) -> Result<(), String> {
        // Spec: reply with an attach (null terminus) and then detach with the error.
        let mut reply = a.clone();
        reply.role = our_role.clone();
        match our_role {
            Role::Sender => reply.source = None,
            Role::Receiver => reply.target = None,
        }
        reply.initial_delivery_count = Some(0);
        self.send(ch, Performative::Attach(reply), &[]).await?;
        self.send(
            ch,
            Performative::Detach(Detach {
                handle: a.handle.clone(),
                closed: true,
                error: Some(err),
            }),
            &[],
        )
        .await
    }

    async fn on_attach(&mut self, ch: u16, a: Attach) -> Result<(), String> {
        let handle = a.handle.0;
        match a.role {
            // Client sends to us: publishing or management requests.
            Role::Sender => {
                let address = match a.target.as_deref() {
                    Some(TargetArchetype::Target(t)) => t.address.clone().unwrap_or_default(),
                    #[allow(unreachable_patterns)]
                    _ => String::new(),
                };
                let link = match parse_address(&address) {
                    Some(Address::Exchange { name, routing_key }) => Link::Publisher {
                        exchange: name,
                        default_rk: routing_key,
                        credit: PUBLISH_CREDIT,
                        delivery_count: a.initial_delivery_count.unwrap_or(0),
                    },
                    Some(Address::Queue(q)) => Link::Publisher {
                        exchange: String::new(),
                        default_rk: Some(q),
                        credit: PUBLISH_CREDIT,
                        delivery_count: a.initial_delivery_count.unwrap_or(0),
                    },
                    Some(Address::Management) => Link::MgmtIn {
                        credit: PUBLISH_CREDIT,
                        delivery_count: a.initial_delivery_count.unwrap_or(0),
                    },
                    None => {
                        let err = amqp_error(
                            AmqpError::NotFound,
                            &format!("invalid target address '{address}'"),
                        );
                        return self.reject_link(ch, &a, Role::Receiver, err).await;
                    }
                };
                let mut reply = a.clone();
                reply.role = Role::Receiver;
                reply.initial_delivery_count = None;
                self.send(ch, Performative::Attach(reply), &[]).await?;
                let delivery_count = match &link {
                    Link::Publisher { delivery_count, .. }
                    | Link::MgmtIn { delivery_count, .. } => *delivery_count,
                    _ => 0,
                };
                self.sessions
                    .entry(ch)
                    .or_default()
                    .links
                    .insert(handle, link);
                self.grant_credit(ch, handle, PUBLISH_CREDIT, delivery_count)
                    .await?;
            }
            // Client receives from us: consuming or management responses.
            Role::Receiver => {
                let source = a.source.as_deref().cloned().unwrap_or_default();
                let address = source.address.clone().unwrap_or_default();
                if a.snd_settle_mode == SenderSettleMode::Settled {
                    let err = amqp_error(
                        AmqpError::PreconditionFailed,
                        "pre-settled deliveries (auto-ack) are not allowed on AggregateId-ordered queues",
                    );
                    return self.reject_link(ch, &a, Role::Sender, err).await;
                }
                let link = match parse_address(&address) {
                    Some(Address::Management) => Link::MgmtOut {
                        credit: 0,
                        delivery_count: 0,
                    },
                    Some(Address::Queue(q)) => {
                        let exists = self
                            .broker
                            .handle(CoreCommand::DeclareQueue {
                                spec: QueueSpec {
                                    name: q.clone(),
                                    durable: true,
                                    exclusive: false,
                                    auto_delete: false,
                                    arguments: HeaderMap::new(),
                                },
                                passive: !source.dynamic,
                                connection_id: self.conn_id,
                            })
                            .await;
                        if let Err(e) = exists {
                            return self
                                .reject_link(ch, &a, Role::Sender, core_to_amqp_error(&e))
                                .await;
                        }
                        Link::Consumer {
                            queue: q,
                            tag: format!("amqp10-{}-{ch}-{handle}", self.conn_id),
                            consumer_id: None,
                            credit: 0,
                            delivery_count: 0,
                        }
                    }
                    _ => {
                        let err = amqp_error(
                            AmqpError::NotFound,
                            &format!("invalid source address '{address}'"),
                        );
                        return self.reject_link(ch, &a, Role::Sender, err).await;
                    }
                };
                let mut reply = a.clone();
                reply.role = Role::Sender;
                reply.initial_delivery_count = Some(0);
                if reply.target.is_none() {
                    reply.target = Some(Box::new(TargetArchetype::Target(Target::default())));
                }
                self.send(ch, Performative::Attach(reply), &[]).await?;
                self.sessions
                    .entry(ch)
                    .or_default()
                    .links
                    .insert(handle, link);
            }
        }
        Ok(())
    }

    async fn session_flow(
        &self,
        ch: u16,
        handle: u32,
        credit: Option<u32>,
        delivery_count: u32,
        echo: bool,
    ) -> Result<(), String> {
        let s = self.sessions.get(&ch);
        let flow = Flow {
            next_incoming_id: s.map(|s| s.next_incoming_id),
            incoming_window: 65_536,
            next_outgoing_id: s.map(|s| s.next_outgoing_id).unwrap_or(1),
            outgoing_window: 65_536,
            handle: Some(Handle(handle)),
            delivery_count: Some(delivery_count),
            link_credit: credit,
            available: None,
            drain: false,
            echo,
            properties: None,
        };
        self.send(ch, Performative::Flow(flow), &[]).await
    }

    async fn grant_credit(
        &mut self,
        ch: u16,
        handle: u32,
        credit: u32,
        delivery_count: u32,
    ) -> Result<(), String> {
        self.session_flow(ch, handle, Some(credit), delivery_count, false)
            .await
    }

    async fn on_flow(&mut self, ch: u16, fl: Flow) -> Result<(), String> {
        let Some(handle) = fl.handle.as_ref().map(|h| h.0) else {
            return Ok(()); // session-level flow
        };
        let conn_id = self.conn_id;
        let dl_tx = self.dl_tx.clone();
        let Some(link) = self
            .sessions
            .get_mut(&ch)
            .and_then(|s| s.links.get_mut(&handle))
        else {
            return Ok(());
        };
        match link {
            Link::Consumer {
                queue,
                tag,
                consumer_id,
                credit,
                delivery_count,
                ..
            } => {
                // credit = peer delivery-count + peer link-credit - our delivery-count
                let peer_count = fl.delivery_count.unwrap_or(0);
                let new_credit = peer_count
                    .wrapping_add(fl.link_credit.unwrap_or(0))
                    .wrapping_sub(*delivery_count);
                *credit = new_credit;
                let (queue, tag) = (queue.clone(), tag.clone());
                if fl.link_credit == Some(0) {
                    // Graceful shutdown: stop new deliveries, keep in-flight locks.
                    if let Some(id) = consumer_id.take() {
                        let _ = self
                            .broker
                            .handle(CoreCommand::Cancel {
                                queue,
                                consumer_id: id,
                            })
                            .await;
                    }
                } else if consumer_id.is_none() && new_credit > 0 {
                    let spec = ConsumerSpec {
                        connection_id: conn_id,
                        route: route_of(ch, handle),
                        consumer_tag: tag,
                        prefetch: new_credit.min(u16::MAX as u32) as u16,
                        exclusive: false,
                        no_ack: false,
                        sink: dl_tx,
                        arguments: Default::default(),
                    };
                    match self
                        .broker
                        .handle(CoreCommand::Consume {
                            queue: queue.clone(),
                            spec,
                        })
                        .await
                    {
                        Ok(CoreReply::ConsumerRegistered {
                            consumer_id: id, ..
                        }) => {
                            if let Some(Link::Consumer { consumer_id, .. }) = self
                                .sessions
                                .get_mut(&ch)
                                .and_then(|s| s.links.get_mut(&handle))
                            {
                                *consumer_id = Some(id);
                            }
                        }
                        Ok(_) => {}
                        Err(e) => {
                            self.sessions.get_mut(&ch).map(|s| s.links.remove(&handle));
                            return self
                                .send(
                                    ch,
                                    Performative::Detach(Detach {
                                        handle: Handle(handle),
                                        closed: true,
                                        error: Some(core_to_amqp_error(&e)),
                                    }),
                                    &[],
                                )
                                .await;
                        }
                    }
                }
                if fl.drain {
                    // Use up the remaining credit (advance delivery-count) and echo.
                    if let Some(Link::Consumer {
                        credit,
                        delivery_count,
                        ..
                    }) = self
                        .sessions
                        .get_mut(&ch)
                        .and_then(|s| s.links.get_mut(&handle))
                    {
                        *delivery_count = delivery_count.wrapping_add(*credit);
                        *credit = 0;
                        let dc = *delivery_count;
                        return self.session_flow(ch, handle, Some(0), dc, false).await;
                    }
                }
            }
            Link::MgmtOut {
                credit,
                delivery_count,
            } => {
                let peer_count = fl.delivery_count.unwrap_or(0);
                *credit = peer_count
                    .wrapping_add(fl.link_credit.unwrap_or(0))
                    .wrapping_sub(*delivery_count);
                self.flush_mgmt(ch).await?;
            }
            Link::Publisher {
                credit,
                delivery_count,
                ..
            }
            | Link::MgmtIn {
                credit,
                delivery_count,
            } => {
                if fl.echo {
                    let (c, d) = (*credit, *delivery_count);
                    return self.session_flow(ch, handle, Some(c), d, false).await;
                }
            }
        }
        Ok(())
    }

    async fn on_transfer(&mut self, ch: u16, t: Transfer, payload: &[u8]) -> Result<(), String> {
        let Some(s) = self.sessions.get_mut(&ch) else {
            return Err("transfer on unknown session".into());
        };
        s.next_incoming_id = s.next_incoming_id.wrapping_add(1);
        let handle = t.handle.0;
        // Reassemble multi-frame transfers (`more = true`).
        let (delivery_id, settled, bytes) = match s.partial.take() {
            Some((h, id, st, mut acc)) if h == handle => {
                acc.extend_from_slice(payload);
                (id, st || t.settled.unwrap_or(false), acc)
            }
            _ => (
                t.delivery_id.unwrap_or(0),
                t.settled.unwrap_or(false),
                payload.to_vec(),
            ),
        };
        if t.aborted {
            return Ok(());
        }
        if t.more {
            s.partial = Some((handle, delivery_id, settled, bytes));
            return Ok(());
        }
        let (refill, kind) = match s.links.get_mut(&handle) {
            Some(Link::Publisher {
                exchange,
                default_rk,
                credit,
                delivery_count,
            }) => {
                *credit = credit.saturating_sub(1);
                *delivery_count = delivery_count.wrapping_add(1);
                let refill = (*credit < PUBLISH_CREDIT / 2).then_some(*delivery_count);
                if refill.is_some() {
                    *credit = PUBLISH_CREDIT;
                }
                (refill, Some((exchange.clone(), default_rk.clone())))
            }
            Some(Link::MgmtIn {
                credit,
                delivery_count,
            }) => {
                *credit = credit.saturating_sub(1);
                *delivery_count = delivery_count.wrapping_add(1);
                let refill = (*credit < PUBLISH_CREDIT / 2).then_some(*delivery_count);
                if refill.is_some() {
                    *credit = PUBLISH_CREDIT;
                }
                (refill, None)
            }
            _ => return Err("transfer on a link that is not a sender".into()),
        };
        let msg =
            serde_amqp::from_slice::<Deserializable<Message<Body<Value>>>>(&bytes).map(|d| d.0);
        match kind {
            Some((exchange, default_rk)) => {
                self.publish(ch, delivery_id, settled, exchange, default_rk, msg)
                    .await?
            }
            None => self.management(ch, delivery_id, settled, msg).await?,
        }
        if let Some(dc) = refill {
            self.grant_credit(ch, handle, PUBLISH_CREDIT, dc).await?;
        }
        Ok(())
    }

    async fn publish(
        &mut self,
        ch: u16,
        delivery_id: u32,
        settled: bool,
        exchange: String,
        default_rk: Option<String>,
        msg: Result<Message<Body<Value>>, serde_amqp::Error>,
    ) -> Result<(), String> {
        let parsed: Result<PublishRequest, CoreError> = (|| {
            let msg = msg.map_err(|e| {
                CoreError::PreconditionFailed(format!("invalid AMQP 1.0 message: {e}"))
            })?;
            let mut props = props_from_amqp10(msg.properties.as_ref());
            if let Some(ap) = &msg.application_properties {
                props.headers = app_props_to_headers(&ap.0);
            }
            let p = msg.properties.as_ref();
            // Same rules as AMQP 0-9-1: a control header that is present but
            // cannot be interpreted is refused, never dropped. Dropping
            // x-expected-version would publish without the version check.
            let header_aggregate = match props.headers.get(control::AGGREGATE_ID) {
                None | Some(FieldValue::Void) => None,
                Some(v) => Some(v.as_string().filter(|s| !s.is_empty()).ok_or_else(|| {
                    CoreError::PreconditionFailed(
                        "x-aggregate-id must be a non-empty string".into(),
                    )
                })?),
            };
            let header_expected = match props.headers.get(control::EXPECTED_VERSION) {
                None | Some(FieldValue::Void) => None,
                Some(v) => Some(v.as_u64().ok_or_else(|| {
                    CoreError::PreconditionFailed(
                        "x-expected-version must be an integer >= 0".into(),
                    )
                })?),
            };
            let group_id = match p.and_then(|p| p.group_id.clone()) {
                Some(g) if g.is_empty() => {
                    return Err(CoreError::PreconditionFailed(
                        "group-id (AggregateId) must not be empty".into(),
                    ));
                }
                g => g,
            };
            let aggregate_id = group_id.or(header_aggregate);
            let expected_version = p
                .and_then(|p| p.group_sequence.map(u64::from))
                .or(header_expected);
            let message_id = props.message_id.clone().or_else(|| {
                props
                    .headers
                    .get(control::MESSAGE_ID)
                    .and_then(|v| v.as_string())
            });
            props.headers.remove(control::AGGREGATE_ID);
            props.headers.remove(control::EXPECTED_VERSION);
            props.headers.remove(control::MESSAGE_ID);
            let routing_key = default_rk
                .clone()
                .filter(|_| exchange.is_empty())
                .or_else(|| p.and_then(|p| p.subject.clone()))
                .or(default_rk)
                .unwrap_or_default();
            let payload: Vec<u8> = match msg.body {
                Body::Data(batch) => batch
                    .into_inner()
                    .into_iter()
                    .flat_map(|d| d.0.into_vec())
                    .collect(),
                Body::Value(AmqpValue(Value::Binary(b))) => b.into_vec(),
                Body::Value(AmqpValue(Value::String(s))) => s.into_bytes(),
                Body::Value(AmqpValue(v)) => serde_amqp::to_vec(&v).unwrap_or_default(),
                Body::Empty => Vec::new(),
                Body::Sequence(s) => serde_amqp::to_vec(&s).unwrap_or_default(),
            };
            Ok(PublishRequest {
                exchange: exchange.clone(),
                routing_key,
                mandatory: false,
                properties: props,
                payload: Bytes::from(payload),
                aggregate_id,
                expected_version,
                message_id,
                dead_letter_copy_version: None,
            })
        })();
        let rx = match parsed {
            Ok(req) => match self.broker.handle(CoreCommand::Publish(req)).await {
                Ok(CoreReply::PublishPending(rx)) => rx,
                Ok(_) => unreachable!(),
                Err(e) => {
                    let (tx, rx) = oneshot::channel();
                    let _ = tx.send(Err(e));
                    rx
                }
            },
            Err(e) => {
                let (tx, rx) = oneshot::channel();
                let _ = tx.send(Err(e));
                rx
            }
        };
        if settled {
            // Pre-settled publish (fire-and-forget): outcome only logged.
            tokio::spawn(async move {
                if let Ok(Err(e)) = rx.await {
                    tracing::info!(%e, "pre-settled AMQP 1.0 publish rejected");
                }
            });
        } else {
            let _ = self.conf_tx.send(PendingOutcome {
                channel: ch,
                delivery_id,
                rx,
            });
        }
        Ok(())
    }

    async fn on_disposition(&mut self, ch: u16, d: Disposition) -> Result<(), String> {
        if d.role != Role::Receiver {
            return Ok(());
        }
        let last = d.last.unwrap_or(d.first);
        let Some(s) = self.sessions.get_mut(&ch) else {
            return Ok(());
        };
        let mut settle_back = false;
        let mut id = d.first;
        loop {
            if let Some((queue, token)) = s.unsettled.remove(&id) {
                match &d.state {
                    Some(DeliveryState::Accepted(_)) => self.broker.ack(&queue, token),
                    Some(DeliveryState::Rejected(_)) => self.broker.nack(&queue, token, false),
                    Some(DeliveryState::Released(_)) | Some(DeliveryState::Modified(_)) => {
                        self.broker.nack(&queue, token, true)
                    }
                    _ => {
                        // Settled without outcome: treat as released.
                        if d.settled {
                            self.broker.nack(&queue, token, true);
                        } else {
                            s.unsettled.insert(id, (queue, token));
                        }
                    }
                }
                settle_back |= !d.settled;
            }
            if id == last {
                break;
            }
            id = id.wrapping_add(1);
        }
        if settle_back {
            // rcv-settle-mode second: we settle after the receiver's outcome.
            let reply = Performative::Disposition(Disposition {
                role: Role::Sender,
                first: d.first,
                last: d.last,
                settled: true,
                state: d.state.clone(),
                batchable: false,
            });
            self.send(ch, reply, &[]).await?;
        }
        Ok(())
    }

    /// Sends a message as one or more transfer frames.
    async fn transfer_message(
        &mut self,
        ch: u16,
        handle: u32,
        delivery_tag: Vec<u8>,
        settled: bool,
        msg_bytes: &[u8],
    ) -> Result<u32, String> {
        let s = self.sessions.get_mut(&ch).ok_or("unknown session")?;
        let delivery_id = s.next_outgoing_id;
        s.next_outgoing_id = s.next_outgoing_id.wrapping_add(1);
        let budget = (self.frame_max as usize).saturating_sub(256).max(64);
        let chunks: Vec<&[u8]> = if msg_bytes.is_empty() {
            vec![&[][..]]
        } else {
            msg_bytes.chunks(budget).collect()
        };
        let n = chunks.len();
        let mut frames = Vec::new();
        for (i, c) in chunks.into_iter().enumerate() {
            let first = i == 0;
            let t = Transfer {
                handle: Handle(handle),
                delivery_id: first.then_some(delivery_id),
                delivery_tag: first.then(|| Binary::from(delivery_tag.clone())),
                message_format: first.then_some(0),
                settled: first.then_some(settled),
                more: i + 1 < n,
                rcv_settle_mode: None,
                state: None,
                resume: false,
                aborted: false,
                batchable: false,
            };
            frames.extend(perf_frame(ch, &Performative::Transfer(t), c));
        }
        self.out
            .send(Bytes::from(frames))
            .await
            .map_err(|_| "slow peer".to_string())?;
        Ok(delivery_id)
    }

    /// Handles the front of `pending`: one control event, or the deliveries
    /// one read brings. What was not read stays there.
    async fn on_pending(&mut self, pending: &mut Vec<OutboundEvent>, reader: &mut DeliveryReader) -> Result<(), String> {
        let batch = take_deliveries(pending);
        if batch.is_empty() {
            return self.on_control(pending.remove(0)).await;
        }
        reader.start(&self.broker, batch);
        Ok(())
    }

    async fn on_read(&mut self, read: Vec<ReadDelivery>) -> Result<(), String> {
        for (d, event) in read {
            self.deliver(d, event.unwrap_or_default()).await?;
        }
        Ok(())
    }

    async fn on_control(&mut self, ev: OutboundEvent) -> Result<(), String> {
        match ev {
            OutboundEvent::Deliver(_) => Ok(()), // taken by `on_pending`
            OutboundEvent::ConsumerCancelled { route, .. }
            | OutboundEvent::ConsumerFenced { route, .. } => {
                let (ch, handle) = ((route >> 32) as u16, route as u32);
                if self
                    .sessions
                    .get_mut(&ch)
                    .and_then(|s| s.links.remove(&handle))
                    .is_some()
                {
                    let err = amqp_error(AmqpError::ResourceDeleted, "queue deleted");
                    self.send(
                        ch,
                        Performative::Detach(Detach {
                            handle: Handle(handle),
                            closed: true,
                            error: Some(err),
                        }),
                        &[],
                    )
                    .await?;
                }
                Ok(())
            }
        }
    }

    async fn deliver(&mut self, d: Delivery, event: Option<StoredEvent>) -> Result<(), String> {
        let (ch, handle) = ((d.route >> 32) as u16, d.route as u32);
        let has_credit = matches!(
            self.sessions.get(&ch).and_then(|s| s.links.get(&handle)),
            Some(Link::Consumer { credit, consumer_id: Some(_), .. }) if *credit > 0
        );
        if !has_credit {
            // No link-credit (or link gone): hand it back without counting an attempt.
            self.broker.release(&d.queue, d.token);
            return Ok(());
        }
        let Some(event) = event else {
            self.broker.nack(&d.queue, d.token, true);
            return Ok(());
        };
        let lane = crate::queue::is_lane_key(&d.aggregate_id);
        let mut headers = event.properties.headers.clone();
        headers.insert(control::LOCK_EPOCH.into(), FieldValue::I64(d.token as i64));
        headers
            .entry(control::GLOBAL_OFFSET.into())
            .or_insert(FieldValue::I64(d.global_offset as i64));
        if !lane {
            headers.insert(
                control::AGGREGATE_ID.into(),
                FieldValue::str(&d.aggregate_id),
            );
            headers.insert(
                control::EVENT_VERSION.into(),
                FieldValue::I64(d.version as i64),
            );
        }
        let p = &event.properties;
        let properties = Properties {
            message_id: p.message_id.clone().map(MessageId::String),
            subject: Some(event.routing_key.clone()),
            content_type: p.content_type.as_deref().map(sym),
            content_encoding: p.content_encoding.as_deref().map(sym),
            correlation_id: p.correlation_id.clone().map(MessageId::String),
            reply_to: p.reply_to.clone(),
            group_id: (!lane).then(|| d.aggregate_id.clone()),
            group_sequence: (!lane).then_some(d.version.min(u32::MAX as u64) as u32),
            ..Default::default()
        };
        let msg = Message {
            header: Some(fe2o3_amqp_types::messaging::Header {
                durable: true,
                delivery_count: d.retry_count,
                ..Default::default()
            }),
            delivery_annotations: None,
            message_annotations: None,
            properties: Some(properties),
            application_properties: Some(ApplicationProperties(headers_to_app_props(&headers))),
            body: Body::<Value>::Data(TransparentVec::new(vec![Data(Binary::from(event.payload))])),
            footer: None,
        };
        let bytes = serde_amqp::to_vec(&Serializable(msg)).map_err(|e| e.to_string())?;
        let delivery_id = self
            .transfer_message(ch, handle, d.token.to_be_bytes().to_vec(), false, &bytes)
            .await?;
        if let Some(s) = self.sessions.get_mut(&ch) {
            s.unsettled.insert(delivery_id, (d.queue.clone(), d.token));
            if let Some(Link::Consumer {
                credit,
                delivery_count,
                ..
            }) = s.links.get_mut(&handle)
            {
                *credit = credit.saturating_sub(1);
                *delivery_count = delivery_count.wrapping_add(1);
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // `$management` node (HTTP-over-AMQP style, as in RabbitMQ 4)
    // ------------------------------------------------------------------

    async fn management(
        &mut self,
        ch: u16,
        delivery_id: u32,
        settled: bool,
        msg: Result<Message<Body<Value>>, serde_amqp::Error>,
    ) -> Result<(), String> {
        if !settled {
            let d = Performative::Disposition(Disposition {
                role: Role::Receiver,
                first: delivery_id,
                last: None,
                settled: true,
                state: Some(DeliveryState::Accepted(Accepted {})),
                batchable: false,
            });
            self.send(ch, d, &[]).await?;
        }
        let Ok(msg) = msg else { return Ok(()) };
        let props = msg.properties.clone().unwrap_or_default();
        let method = props
            .subject
            .clone()
            .unwrap_or_default()
            .to_ascii_uppercase();
        let path = props.to.clone().unwrap_or_default();
        let body = match &msg.body {
            Body::Value(AmqpValue(v)) => value_to_field(v),
            _ => FieldValue::Table(HeaderMap::new()),
        };
        let (status, reply) = self.management_op(&method, &path, &body).await;
        let resp_props = Properties {
            correlation_id: props.message_id.clone(),
            subject: Some(status.to_string()),
            ..Default::default()
        };
        let resp = Message {
            header: None,
            delivery_annotations: None,
            message_annotations: None,
            properties: Some(resp_props),
            application_properties: Some(ApplicationProperties(
                [(
                    "http:response".to_string(),
                    fe2o3_amqp_types::primitives::SimpleValue::String(status.to_string()),
                )]
                .into_iter()
                .collect::<OrderedMap<_, _>>(),
            )),
            body: Body::Value(AmqpValue(field_to_value(&reply))),
            footer: None,
        };
        let bytes = serde_amqp::to_vec(&Serializable(resp)).map_err(|e| e.to_string())?;
        self.mgmt_replies.push((ch, bytes));
        self.flush_mgmt(ch).await
    }

    async fn flush_mgmt(&mut self, ch: u16) -> Result<(), String> {
        loop {
            let Some(pos) = self.mgmt_replies.iter().position(|(c, _)| *c == ch) else {
                return Ok(());
            };
            let handle = self.sessions.get(&ch).and_then(|s| {
                s.links.iter().find_map(|(h, l)| match l {
                    Link::MgmtOut { credit, .. } if *credit > 0 => Some(*h),
                    _ => None,
                })
            });
            let Some(handle) = handle else { return Ok(()) };
            let (_, bytes) = self.mgmt_replies.remove(pos);
            let tag = self
                .sessions
                .get(&ch)
                .map(|s| s.next_outgoing_id)
                .unwrap_or(0)
                .to_be_bytes()
                .to_vec();
            // Sent unsettled (unique tag); the client's disposition is ignored.
            self.transfer_message(ch, handle, tag, false, &bytes)
                .await?;
            if let Some(Link::MgmtOut {
                credit,
                delivery_count,
            }) = self
                .sessions
                .get_mut(&ch)
                .and_then(|s| s.links.get_mut(&handle))
            {
                *credit -= 1;
                *delivery_count = delivery_count.wrapping_add(1);
            }
        }
    }

    async fn management_op(
        &self,
        method: &str,
        path: &str,
        body: &FieldValue,
    ) -> (u16, FieldValue) {
        let empty = HeaderMap::new();
        let map = match body {
            FieldValue::Table(t) => t,
            _ => &empty,
        };
        let s = |k: &str| map.get(k).and_then(|v| v.as_string());
        let b = |k: &str, d: bool| map.get(k).and_then(|v| v.as_bool()).unwrap_or(d);
        let args = match map.get("arguments") {
            Some(FieldValue::Table(t)) => t.clone(),
            _ => HeaderMap::new(),
        };
        let parts: Vec<String> = path
            .trim_start_matches('/')
            .split('/')
            .map(percent_decode)
            .collect();
        let parts: Vec<&str> = parts.iter().map(|s| s.as_str()).collect();
        let conn = self.conn_id;
        let result: Result<(u16, FieldValue), CoreError> = async {
            match (method, parts.as_slice()) {
                ("PUT", ["exchanges", name]) => {
                    let kind = s("type").unwrap_or_else(|| "direct".into());
                    let kind = ExchangeKind::parse(&kind).ok_or_else(|| {
                        CoreError::PreconditionFailed(format!("invalid exchange type '{kind}'"))
                    })?;
                    self.broker
                        .handle(CoreCommand::DeclareExchange {
                            spec: ExchangeSpec {
                                name: name.to_string(),
                                kind,
                                durable: b("durable", true),
                                auto_delete: b("auto_delete", false),
                                internal: b("internal", false),
                                arguments: args,
                            },
                            passive: false,
                        })
                        .await?;
                    Ok((201, FieldValue::Table(HeaderMap::new())))
                }
                ("DELETE", ["exchanges", name]) => {
                    self.broker
                        .handle(CoreCommand::DeleteExchange {
                            name: name.to_string(),
                            if_unused: false,
                        })
                        .await?;
                    Ok((204, FieldValue::Void))
                }
                ("PUT", ["queues", name]) | ("GET", ["queues", name]) => {
                    let r = self
                        .broker
                        .handle(CoreCommand::DeclareQueue {
                            spec: QueueSpec {
                                name: name.to_string(),
                                durable: b("durable", true),
                                exclusive: b("exclusive", false),
                                auto_delete: b("auto_delete", false),
                                arguments: args,
                            },
                            passive: method == "GET",
                            connection_id: conn,
                        })
                        .await?;
                    match r {
                        CoreReply::QueueDeclared {
                            name,
                            message_count,
                            consumer_count,
                        } => {
                            let mut m = HeaderMap::new();
                            m.insert("name".into(), FieldValue::str(&name));
                            m.insert(
                                "message_count".into(),
                                FieldValue::I64(message_count as i64),
                            );
                            m.insert(
                                "consumer_count".into(),
                                FieldValue::I64(consumer_count as i64),
                            );
                            if let Some(q) = self.broker.queue_metrics(&name).await {
                                m.insert(
                                    "active_aggregates".into(),
                                    FieldValue::I64(q.active_aggregates as i64),
                                );
                            }
                            Ok((200, FieldValue::Table(m)))
                        }
                        _ => Err(CoreError::Internal("unexpected reply".into())),
                    }
                }
                ("DELETE", ["queues", name]) => {
                    let n = match self
                        .broker
                        .handle(CoreCommand::DeleteQueue {
                            name: name.to_string(),
                            if_unused: false,
                            if_empty: false,
                            connection_id: conn,
                        })
                        .await?
                    {
                        CoreReply::Count(n) => n,
                        _ => 0,
                    };
                    let mut m = HeaderMap::new();
                    m.insert("message_count".into(), FieldValue::I64(n as i64));
                    Ok((200, FieldValue::Table(m)))
                }
                ("POST", ["bindings"]) | ("DELETE", ["bindings"]) => {
                    let exchange = s("source").ok_or_else(|| {
                        CoreError::PreconditionFailed("source is required".into())
                    })?;
                    let queue = s("destination_queue")
                        .or_else(|| s("destination"))
                        .ok_or_else(|| {
                            CoreError::PreconditionFailed("destination_queue is required".into())
                        })?;
                    let binding_key = s("binding_key").unwrap_or_default();
                    let cmd = if method == "POST" {
                        CoreCommand::Bind {
                            queue,
                            exchange,
                            binding_key,
                            arguments: args,
                            connection_id: conn,
                        }
                    } else {
                        CoreCommand::Unbind {
                            queue,
                            exchange,
                            binding_key,
                            arguments: args,
                            connection_id: conn,
                        }
                    };
                    self.broker.handle(cmd).await?;
                    Ok((204, FieldValue::Void))
                }
                _ => Err(CoreError::NotFound(format!(
                    "unknown management operation {method} {path}"
                ))),
            }
        }
        .await;
        match result {
            Ok(r) => r,
            Err(e) => {
                let code = match e {
                    CoreError::NotFound(_) => 404,
                    CoreError::AccessRefused(_) => 403,
                    CoreError::ResourceLocked(_) => 409,
                    CoreError::NotImplemented(_) => 501,
                    CoreError::Internal(_) => 500,
                    _ => 400,
                };
                (code, FieldValue::str(e.to_string()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses() {
        assert_eq!(
            parse_address("/exchanges/pedidos.log"),
            Some(Address::Exchange {
                name: "pedidos.log".into(),
                routing_key: None
            })
        );
        assert_eq!(
            parse_address("/exchanges/a%2Fb/pedido.pago"),
            Some(Address::Exchange {
                name: "a/b".into(),
                routing_key: Some("pedido.pago".into())
            })
        );
        assert_eq!(
            parse_address("/queues/fila.faturamento"),
            Some(Address::Queue("fila.faturamento".into()))
        );
        assert_eq!(parse_address("$management"), Some(Address::Management));
        assert_eq!(parse_address("/nope/x"), None);
    }

    #[test]
    fn performative_length_detection() {
        let flow = Performative::Flow(Flow {
            next_incoming_id: Some(1),
            incoming_window: 10,
            next_outgoing_id: 1,
            outgoing_window: 10,
            handle: Some(Handle(0)),
            delivery_count: Some(0),
            link_credit: Some(5),
            available: None,
            drain: false,
            echo: false,
            properties: None,
        });
        let mut bytes = serde_amqp::to_vec(&flow).unwrap();
        let n = bytes.len();
        bytes.extend_from_slice(b"payload");
        assert_eq!(described_len(&bytes), Some(n));
        let back: Performative = serde_amqp::from_slice(&bytes[..n]).unwrap();
        assert_eq!(back, flow);
    }
}
