//! AMQP 0-9-1 session: handshake, channels, content reassembly
//! (Method + Header + Body), publisher confirms, deliveries and heartbeat.

use super::convert::{constants, from_table, props_from_amqp, props_to_amqp, reply_code, ss};
use crate::config::Config;
use crate::core::BrokerRef;
use crate::core::api::{DELIVERY_BATCH, DeliveryReader, ReadDelivery, take_deliveries};
use crate::core::command::{
    ConnectionId, ConsumerId, ConsumerSpec, CoreCommand, CoreReply, Delivery, ExchangeKind,
    ExchangeSpec, LockToken, OutboundEvent, PublishReceipt, PublishRequest, QueueSpec,
};
use crate::core::error::CoreError;
use crate::core::message::control;
use crate::core::value::FieldValue;
use crate::storage::traits::{StorageError, StoredEvent};
use crate::server::connection::{Outbound, spawn_writer};
use amq_protocol::frame::{AMQPContentHeader, AMQPFrame, frame_len, gen_frame, parse_frame};
use amq_protocol::protocol::basic::AMQPProperties;
use amq_protocol::protocol::{AMQPClass, basic, channel, confirm, connection, exchange, queue, tx};
use amq_protocol::types::{AMQPValue, FieldTable, LongString};
use bytes::{Bytes, BytesMut};
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use crate::server::{Conn, ConnReader};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

const FRAME_OVERHEAD: usize = 8;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSE_OK_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug)]
#[allow(dead_code)] // fields only used in the shutdown log
enum End {
    Io(io::Error),
    PeerClosed,
    Slow,
    Done,
}

impl From<io::Error> for End {
    fn from(e: io::Error) -> Self {
        End::Io(e)
    }
}

type Res<T> = Result<T, End>;

fn encode(frames: &[AMQPFrame]) -> Bytes {
    let mut out = Vec::new();
    for f in frames {
        match cookie_factory::gen_simple(gen_frame(f), out) {
            Ok(v) => out = v,
            Err(e) => {
                tracing::error!(error = ?e, frame = ?f, "falha ao serializar frame");
                return Bytes::new();
            }
        }
    }
    Bytes::from(out)
}

fn content_frames(
    ch: u16,
    method: AMQPClass,
    properties: AMQPProperties,
    body: &[u8],
    frame_max: u32,
) -> Vec<AMQPFrame> {
    let mut v = vec![
        AMQPFrame::Method(ch, method),
        AMQPFrame::Header(
            ch,
            AMQPContentHeader {
                class_id: basic::CLASS_ID,
                body_size: body.len() as u64,
                properties,
            },
        ),
    ];
    let chunk = (frame_max as usize).saturating_sub(FRAME_OVERHEAD).max(1);
    for c in body.chunks(chunk) {
        v.push(AMQPFrame::Body(ch, c.to_vec()));
    }
    v
}

/// A delivery's method, header and body frames, serialized into one buffer.
/// The body goes in once, straight from the event's payload: no
/// intermediate frame copies of it.
fn content_bytes(ch: u16, method: AMQPClass, properties: AMQPProperties, body: &[u8], frame_max: u32) -> Bytes {
    let chunk = (frame_max as usize).saturating_sub(FRAME_OVERHEAD).max(1);
    let frames = body.len().div_ceil(chunk);
    let mut out = Vec::with_capacity(256 + body.len() + frames * FRAME_OVERHEAD);
    let head = [
        AMQPFrame::Method(ch, method),
        AMQPFrame::Header(
            ch,
            AMQPContentHeader {
                class_id: basic::CLASS_ID,
                body_size: body.len() as u64,
                properties,
            },
        ),
    ];
    for f in &head {
        match cookie_factory::gen_simple(gen_frame(f), out) {
            Ok(v) => out = v,
            Err(e) => {
                tracing::error!(error = ?e, frame = ?f, "falha ao serializar frame");
                return Bytes::new();
            }
        }
    }
    for c in body.chunks(chunk) {
        out.push(FRAME_BODY);
        out.extend_from_slice(&ch.to_be_bytes());
        out.extend_from_slice(&(c.len() as u32).to_be_bytes());
        out.extend_from_slice(c);
        out.push(FRAME_END);
    }
    Bytes::from(out)
}

#[allow(clippy::large_enum_variant)]
enum Parsed {
    Frame(AMQPFrame),
    /// A content body frame: the body is a slice of the read buffer.
    Body(u16, Bytes),
    NeedMore,
    TooLarge(u64),
    Malformed,
}

fn try_parse(buf: &mut BytesMut, frame_max: u32) -> Parsed {
    if buf.is_empty() {
        return Parsed::NeedMore;
    }
    let len = match frame_len(&buf[..]) {
        Ok(l) => l,
        Err(_) => return Parsed::NeedMore,
    };
    if frame_max > 0 && len > frame_max as u64 {
        return Parsed::TooLarge(len);
    }
    if (buf.len() as u64) < len {
        return Parsed::NeedMore;
    }
    let bytes = buf.split_to(len as usize);
    // Body frames (type 3) are sliced, not parsed: the parser would copy
    // the body into a new Vec. Layout: type, channel u16, size u32, body, 0xCE.
    if bytes[0] == FRAME_BODY && len >= 8 {
        let size = u32::from_be_bytes(bytes[3..7].try_into().unwrap()) as u64;
        if size + 8 != len || bytes[len as usize - 1] != FRAME_END {
            return Parsed::Malformed;
        }
        let ch = u16::from_be_bytes(bytes[1..3].try_into().unwrap());
        return Parsed::Body(ch, bytes.freeze().slice(7..len as usize - 1));
    }
    match parse_frame(&bytes[..]) {
        Ok((_, f)) => Parsed::Frame(f),
        Err(_) => Parsed::Malformed,
    }
}

const FRAME_BODY: u8 = 3;
const FRAME_END: u8 = 0xCE;

async fn read_frame(rd: &mut ConnReader, buf: &mut BytesMut, frame_max: u32) -> Res<AMQPFrame> {
    loop {
        match try_parse(buf, frame_max) {
            Parsed::Frame(AMQPFrame::Heartbeat) => continue,
            Parsed::Frame(f) => return Ok(f),
            Parsed::Body(ch, b) => return Ok(AMQPFrame::Body(ch, b.to_vec())),
            Parsed::NeedMore => {}
            Parsed::TooLarge(_) | Parsed::Malformed => {
                return Err(End::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "frame inválido",
                )));
            }
        }
        if rd.read_buf(buf).await? == 0 {
            return Err(End::PeerClosed);
        }
    }
}

fn server_properties() -> FieldTable {
    let mut caps = FieldTable::default();
    for (k, v) in [
        ("publisher_confirms", true),
        ("exchange_exchange_bindings", false),
        ("basic.nack", true),
        ("consumer_cancel_notify", true),
        ("connection.blocked", false),
        ("authentication_failure_close", true),
        ("per_consumer_qos", true),
        ("direct_reply_to", false),
    ] {
        caps.insert(ss(k), AMQPValue::Boolean(v));
    }
    let mut t = FieldTable::default();
    t.insert(
        ss("product"),
        AMQPValue::LongString(LongString::from("GuaraMQ")),
    );
    t.insert(
        ss("version"),
        AMQPValue::LongString(LongString::from(env!("CARGO_PKG_VERSION"))),
    );
    t.insert(
        ss("platform"),
        AMQPValue::LongString(LongString::from("Rust/Tokio")),
    );
    t.insert(
        ss("information"),
        AMQPValue::LongString(LongString::from(
            "Exchange-as-a-Log broker para Event Sourcing",
        )),
    );
    t.insert(ss("capabilities"), AMQPValue::FieldTable(caps));
    t
}

fn connection_close(code: u16, text: &str, class_id: u16, method_id: u16) -> AMQPFrame {
    AMQPFrame::Method(
        0,
        AMQPClass::Connection(connection::AMQPMethod::Close(connection::Close {
            reply_code: code,
            reply_text: ss(text),
            class_id,
            method_id,
        })),
    )
}

struct Negotiated {
    principal: Arc<crate::auth::Principal>,
    frame_max: u32,
    channel_max: u16,
    heartbeat: u16,
    name: String,
}

/// Handshake: Start -> StartOk -> Tune -> TuneOk -> Open -> OpenOk.
async fn handshake(
    rd: &mut ConnReader,
    buf: &mut BytesMut,
    out: &Outbound,
    cfg: &Config,
) -> Res<Option<Negotiated>> {
    let send = |f: AMQPFrame| out.send(encode(&[f]));
    send(AMQPFrame::Method(
        0,
        AMQPClass::Connection(connection::AMQPMethod::Start(connection::Start {
            version_major: 0,
            version_minor: 9,
            server_properties: server_properties(),
            mechanisms: LongString::from("PLAIN"),
            locales: LongString::from("en_US"),
        })),
    ))
    .await
    .map_err(|_| End::Slow)?;

    let start_ok = match read_frame(rd, buf, cfg.frame_max).await? {
        AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::StartOk(s))) => s,
        other => {
            tracing::debug!(frame = ?other, "esperava connection.start-ok");
            return Ok(None);
        }
    };
    let name = start_ok
        .client_properties
        .inner()
        .get("connection_name")
        .map(|v| {
            super::convert::from_value(v)
                .as_string()
                .unwrap_or_default()
        })
        .unwrap_or_default();
    let principal = if start_ok.mechanism.as_str() == "PLAIN" {
        cfg.auth().authenticate_plain(start_ok.response.as_bytes())
    } else {
        None
    };
    let Some(principal) = principal else {
        tracing::warn!(target: "audit", "AMQP 0-9-1 login refused");
        let _ = send(connection_close(
            constants::ACCESS_REFUSED,
            "ACCESS_REFUSED - Login was refused using authentication mechanism PLAIN",
            0,
            0,
        ))
        .await;
        return Ok(None);
    };

    send(AMQPFrame::Method(
        0,
        AMQPClass::Connection(connection::AMQPMethod::Tune(connection::Tune {
            channel_max: cfg.channel_max,
            frame_max: cfg.frame_max,
            heartbeat: cfg.heartbeat_sec,
        })),
    ))
    .await
    .map_err(|_| End::Slow)?;

    let tune_ok = match read_frame(rd, buf, cfg.frame_max).await? {
        AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::TuneOk(t))) => t,
        _ => return Ok(None),
    };
    if tune_ok.heartbeat == 0 || tune_ok.heartbeat > cfg.max_heartbeat_sec {
        let msg = format!(
            "NOT_ALLOWED - heartbeat obrigatório: negociado {}s, permitido 1..={}s",
            tune_ok.heartbeat, cfg.max_heartbeat_sec
        );
        tracing::warn!("{msg}");
        let _ = send(connection_close(
            constants::NOT_ALLOWED,
            &msg,
            connection::CLASS_ID,
            connection::TuneOk::METHOD_ID,
        ))
        .await;
        // Briefly wait for close-ok so the client receives the reason.
        let _ =
            tokio::time::timeout(Duration::from_secs(2), read_frame(rd, buf, cfg.frame_max)).await;
        return Ok(None);
    }
    let frame_max = match tune_ok.frame_max {
        0 => cfg.frame_max,
        f => f.min(cfg.frame_max).max(8192),
    };
    let channel_max = match tune_ok.channel_max {
        0 => cfg.channel_max,
        c => c.min(cfg.channel_max),
    };

    match read_frame(rd, buf, frame_max).await? {
        AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::Open(_))) => {}
        _ => return Ok(None),
    }
    send(AMQPFrame::Method(
        0,
        AMQPClass::Connection(connection::AMQPMethod::OpenOk(connection::OpenOk {})),
    ))
    .await
    .map_err(|_| End::Slow)?;
    Ok(Some(Negotiated {
        principal,
        frame_max,
        channel_max,
        heartbeat: tune_ok.heartbeat,
        name,
    }))
}

/// Entry point after the sniffer has consumed the 8-byte header.
pub async fn serve(
    stream: Conn,
    peer: Option<std::net::SocketAddr>,
    broker: BrokerRef,
    cfg: Arc<Config>,
    conn_id: ConnectionId,
) -> io::Result<()> {
    let (mut rd, wr) = tokio::io::split(stream);
    let send_timeout = Duration::from_secs((cfg.heartbeat_sec as u64 * 2).max(5));
    let (out, writer) = spawn_writer(wr, cfg.outbound_buffer, send_timeout);
    let mut buf = BytesMut::with_capacity(64 * 1024);

    let negotiated =
        match tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake(&mut rd, &mut buf, &out, &cfg))
            .await
        {
            Ok(Ok(Some(n))) => n,
            Ok(Ok(None)) | Ok(Err(_)) | Err(_) => {
                drop(out);
                let _ = writer.await;
                return Ok(());
            }
        };
    tracing::info!(conn_id, ?peer, user = %negotiated.principal.name, name = %negotiated.name, heartbeat = negotiated.heartbeat, "conexão AMQP aberta");

    let (dl_tx, dl_rx) = mpsc::channel(cfg.delivery_buffer.max(16));
    let (ctl_tx, ctl_rx) = mpsc::unbounded_channel();
    let (conf_tx, conf_rx) = mpsc::unbounded_channel();
    let confirm_task = tokio::spawn(confirm_loop(
        conf_rx,
        out.clone(),
        ctl_tx,
        negotiated.frame_max,
    ));
    let mut session = Session {
        conn_id,
        broker: crate::auth::broker::scope(broker.clone(), negotiated.principal.clone()),
        out,
        frame_max: negotiated.frame_max,
        channel_max: negotiated.channel_max,
        heartbeat: negotiated.heartbeat,
        channels: HashMap::new(),
        dl_tx,
        conf_tx,
        closing_since: None,
    };
    let end = session.run(&mut rd, &mut buf, dl_rx, ctl_rx).await;
    tracing::info!(conn_id, ?peer, reason = ?end, "conexão AMQP encerrada");

    // Revoke locks of every consumer and remove exclusive queues.
    let consumers: Vec<(String, ConsumerId)> = session
        .channels
        .drain()
        .flat_map(|(_, ch)| ch.consumers.into_values())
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
    drop(session);
    confirm_task.abort();
    let _ = writer.await;
    Ok(())
}

struct PendingContent {
    publish: basic::Publish,
    properties: Option<AMQPProperties>,
    body_size: u64,
    body: Body,
}

/// A message body as it arrives in body frames.
#[derive(Default)]
enum Body {
    #[default]
    Empty,
    /// One frame so far: a slice of the read buffer, no copy.
    One(Bytes),
    /// Several frames, assembled.
    Many(BytesMut),
}

impl Body {
    fn received(&self) -> u64 {
        match self {
            Body::Empty => 0,
            Body::One(b) => b.len() as u64,
            Body::Many(b) => b.len() as u64,
        }
    }

    fn push(&mut self, data: Bytes, total: u64) {
        *self = match std::mem::take(self) {
            Body::Empty => Body::One(data),
            Body::One(first) => {
                let mut buf = BytesMut::with_capacity(total as usize);
                buf.extend_from_slice(&first);
                buf.extend_from_slice(&data);
                Body::Many(buf)
            }
            Body::Many(mut buf) => {
                buf.extend_from_slice(&data);
                Body::Many(buf)
            }
        };
    }

    fn into_bytes(self) -> Bytes {
        match self {
            Body::Empty => Bytes::new(),
            Body::One(b) => b,
            Body::Many(b) => b.freeze(),
        }
    }
}

#[derive(Default)]
struct ChannelState {
    confirm: bool,
    publish_seq: u64,
    delivery_tag: u64,
    prefetch: u16,
    pending: Option<PendingContent>,
    unacked: BTreeMap<u64, (String, LockToken)>,
    /// consumer_tag -> (queue, consumer_id)
    consumers: HashMap<String, (String, ConsumerId)>,
    last_queue: String,
    closing: bool,
    /// `tx.select` was issued: publishes and settlements are buffered
    /// until `tx.commit`.
    tx: Option<TxBuffer>,
}

/// What a transactional channel did since its last commit/rollback.
#[derive(Default)]
struct TxBuffer {
    publishes: Vec<(PublishRequest, Option<ReturnInfo>)>,
    /// `tag -> (queue, token)` acked inside the transaction.
    acks: BTreeMap<u64, (String, LockToken)>,
    /// Nacks/rejects: `tag -> (queue, token, requeue)`, applied after commit.
    nacks: BTreeMap<u64, (String, LockToken, bool)>,
}

struct ReturnInfo {
    exchange: String,
    routing_key: String,
    properties: AMQPProperties,
    body: Bytes,
}

struct PendingConfirm {
    channel: u16,
    seq: Option<u64>,
    rx: oneshot::Receiver<Result<PublishReceipt, CoreError>>,
    ret: Option<ReturnInfo>,
}

enum Ctl {
    /// Publish rejected without confirm mode: closes the channel with the reason.
    PublishRejected { channel: u16, error: CoreError },
}

/// Resolves confirmations in order and writes `Basic.Ack` / `Basic.Nack`
/// (and `Basic.Return` for unroutable `mandatory` publishes).
async fn confirm_loop(
    mut rx: mpsc::UnboundedReceiver<PendingConfirm>,
    out: Outbound,
    ctl: mpsc::UnboundedSender<Ctl>,
    frame_max: u32,
) {
    while let Some(p) = rx.recv().await {
        let res =
            p.rx.await
                .unwrap_or_else(|_| Err(CoreError::Internal("exchange encerrada".into())));
        let mut frames = Vec::new();
        match res {
            Ok(r) => {
                if !r.routed
                    && let Some(ret) = p.ret
                {
                    frames.extend(content_frames(
                        p.channel,
                        AMQPClass::Basic(basic::AMQPMethod::Return(basic::Return {
                            reply_code: constants::NO_ROUTE,
                            reply_text: ss("NO_ROUTE"),
                            exchange: ss(&ret.exchange),
                            routing_key: ss(&ret.routing_key),
                        })),
                        ret.properties,
                        &ret.body,
                        frame_max,
                    ));
                }
                if let Some(seq) = p.seq {
                    frames.push(AMQPFrame::Method(
                        p.channel,
                        AMQPClass::Basic(basic::AMQPMethod::Ack(basic::Ack {
                            delivery_tag: seq,
                            multiple: false,
                        })),
                    ));
                }
            }
            Err(error) => {
                tracing::info!(channel = p.channel, %error, "publicação rejeitada");
                match p.seq {
                    Some(seq) => frames.push(AMQPFrame::Method(
                        p.channel,
                        AMQPClass::Basic(basic::AMQPMethod::Nack(basic::Nack {
                            delivery_tag: seq,
                            multiple: false,
                            requeue: false,
                        })),
                    )),
                    None => {
                        let _ = ctl.send(Ctl::PublishRejected {
                            channel: p.channel,
                            error,
                        });
                    }
                }
            }
        }
        if !frames.is_empty() && out.send(encode(&frames)).await.is_err() {
            break;
        }
    }
}

struct Session {
    conn_id: ConnectionId,
    broker: BrokerRef,
    out: Outbound,
    frame_max: u32,
    channel_max: u16,
    heartbeat: u16,
    channels: HashMap<u16, ChannelState>,
    dl_tx: mpsc::Sender<OutboundEvent>,
    conf_tx: mpsc::UnboundedSender<PendingConfirm>,
    /// Server-initiated connection close (waiting for close-ok).
    closing_since: Option<Instant>,
}

impl Session {
    async fn send(&self, frames: &[AMQPFrame]) -> Res<()> {
        self.out.send(encode(frames)).await.map_err(|_| End::Slow)
    }

    async fn run(
        &mut self,
        rd: &mut ConnReader,
        buf: &mut BytesMut,
        mut dl_rx: mpsc::Receiver<OutboundEvent>,
        mut ctl_rx: mpsc::UnboundedReceiver<Ctl>,
    ) -> End {
        let hb = Duration::from_secs(self.heartbeat as u64);
        let mut hb_tick = tokio::time::interval((hb / 2).max(Duration::from_secs(1)));
        hb_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_recv = Instant::now();
        let mut pending = Vec::new();
        let mut reader = DeliveryReader::default();
        loop {
            let step: Res<()> = tokio::select! {
                r = rd.read_buf(buf) => match r {
                    Ok(0) => Err(End::PeerClosed),
                    Ok(_) => {
                        last_recv = Instant::now();
                        self.drain_frames(buf).await
                    }
                    Err(e) => Err(End::Io(e)),
                },
                // One read at a time, next to the socket: deliveries keep
                // their order, and a slow read holds back nothing else.
                (read, rest) = reader.finished(), if reader.is_reading() => {
                    pending.splice(0..0, rest.into_iter().map(OutboundEvent::Deliver));
                    self.on_read(read).await
                }
                _ = std::future::ready(()), if !pending.is_empty() && !reader.is_reading() =>
                    self.on_pending(&mut pending, &mut reader).await,
                1.. = dl_rx.recv_many(&mut pending, DELIVERY_BATCH), if pending.is_empty() && !reader.is_reading() => Ok(()),
                Some(c) = ctl_rx.recv() => self.on_ctl(c).await,
                _ = hb_tick.tick() => {
                    if last_recv.elapsed() > hb * 2 {
                        tracing::warn!(conn_id = self.conn_id, "heartbeat ausente por 2x o intervalo; encerrando conexão half-open");
                        Err(End::Done)
                    } else if self.closing_since.is_some_and(|t| t.elapsed() > CLOSE_OK_TIMEOUT) {
                        Err(End::Done)
                    } else {
                        self.send(&[AMQPFrame::Heartbeat]).await
                    }
                }
            };
            if let Err(e) = step {
                return e;
            }
        }
    }

    async fn drain_frames(&mut self, buf: &mut BytesMut) -> Res<()> {
        loop {
            match try_parse(buf, self.frame_max) {
                Parsed::Frame(f) => self.on_frame(f).await?,
                Parsed::Body(ch, b) => self.on_body(ch, b).await?,
                Parsed::NeedMore => return Ok(()),
                Parsed::TooLarge(n) => {
                    self.connection_error(
                        constants::FRAME_ERROR,
                        &format!(
                            "FRAME_ERROR - frame de {n} bytes excede frame_max {}",
                            self.frame_max
                        ),
                        0,
                        0,
                    )
                    .await?;
                    buf.clear();
                    return Ok(());
                }
                Parsed::Malformed => {
                    self.connection_error(
                        constants::FRAME_ERROR,
                        "FRAME_ERROR - frame malformado",
                        0,
                        0,
                    )
                    .await?;
                    buf.clear();
                    return Ok(());
                }
            }
        }
    }

    async fn connection_error(
        &mut self,
        code: u16,
        text: &str,
        class_id: u16,
        method_id: u16,
    ) -> Res<()> {
        if self.closing_since.is_some() {
            return Ok(());
        }
        tracing::warn!(
            conn_id = self.conn_id,
            code,
            text,
            "fechando conexão por erro"
        );
        self.closing_since = Some(Instant::now());
        self.send(&[connection_close(code, text, class_id, method_id)])
            .await
    }

    /// Closes a channel with an error (AMQP 0-9-1 channel exception).
    async fn channel_error(
        &mut self,
        ch: u16,
        error: &CoreError,
        class_id: u16,
        method_id: u16,
    ) -> Res<()> {
        let text = error.to_string();
        tracing::info!(conn_id = self.conn_id, channel = ch, %text, "fechando canal");
        let consumers = match self.channels.get_mut(&ch) {
            Some(state) if !state.closing => {
                state.closing = true;
                state.pending = None;
                let unacked = std::mem::take(&mut state.unacked);
                let tx = state.tx.take();
                let consumers = std::mem::take(&mut state.consumers);
                self.release_unacked(unacked, tx);
                consumers
            }
            _ => return Ok(()),
        };
        self.release_consumers(consumers).await;
        self.send(&[AMQPFrame::Method(
            ch,
            AMQPClass::Channel(channel::AMQPMethod::Close(channel::Close {
                reply_code: reply_code(error),
                reply_text: ss(&text),
                class_id,
                method_id,
            })),
        )])
        .await
    }

    /// Unacked deliveries of a closing channel go back to their queues
    /// (or streams) right away instead of waiting for the ack timeout.
    fn release_unacked(&self, unacked: BTreeMap<u64, (String, LockToken)>, tx: Option<TxBuffer>) {
        let tx = tx.unwrap_or_default();
        let held = unacked
            .into_values()
            .chain(tx.acks.into_values())
            .chain(tx.nacks.into_values().map(|(q, t, _)| (q, t)));
        for (queue, token) in held {
            self.broker.release(&queue, token);
        }
    }

    async fn release_consumers(&self, consumers: HashMap<String, (String, ConsumerId)>) {
        for (_, (queue, consumer_id)) in consumers {
            let _ = self
                .broker
                .handle(CoreCommand::ConsumerGone { queue, consumer_id })
                .await;
        }
    }

    async fn on_ctl(&mut self, c: Ctl) -> Res<()> {
        match c {
            Ctl::PublishRejected { channel, error } => {
                self.channel_error(channel, &error, basic::CLASS_ID, basic::Publish::METHOD_ID)
                    .await
            }
        }
    }

    async fn on_frame(&mut self, frame: AMQPFrame) -> Res<()> {
        if self.closing_since.is_some() {
            return match frame {
                AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::CloseOk(_))) => {
                    Err(End::Done)
                }
                AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::Close(_))) => {
                    let _ = self
                        .send(&[AMQPFrame::Method(
                            0,
                            AMQPClass::Connection(connection::AMQPMethod::CloseOk(
                                connection::CloseOk {},
                            )),
                        )])
                        .await;
                    Err(End::Done)
                }
                _ => Ok(()),
            };
        }
        match frame {
            AMQPFrame::Heartbeat => Ok(()),
            AMQPFrame::ProtocolHeader(_) | AMQPFrame::InvalidHeartbeat(_) => {
                self.connection_error(
                    constants::FRAME_ERROR,
                    "FRAME_ERROR - frame inesperado",
                    0,
                    0,
                )
                .await
            }
            AMQPFrame::Method(0, AMQPClass::Connection(m)) => match m {
                connection::AMQPMethod::Close(c) => {
                    tracing::debug!(conn_id = self.conn_id, code = c.reply_code, text = %c.reply_text, "cliente fechou a conexão");
                    let _ = self
                        .send(&[AMQPFrame::Method(
                            0,
                            AMQPClass::Connection(connection::AMQPMethod::CloseOk(
                                connection::CloseOk {},
                            )),
                        )])
                        .await;
                    Err(End::Done)
                }
                connection::AMQPMethod::CloseOk(_) => Err(End::Done),
                connection::AMQPMethod::Blocked(_) | connection::AMQPMethod::Unblocked(_) => Ok(()),
                other => {
                    let (c, m) = (
                        connection::CLASS_ID,
                        AMQPClass::Connection(other).get_amqp_method_id(),
                    );
                    self.connection_error(
                        constants::COMMAND_INVALID,
                        "COMMAND_INVALID - método de conexão inesperado",
                        c,
                        m,
                    )
                    .await
                }
            },
            AMQPFrame::Method(0, other) => {
                let (c, m) = (other.get_amqp_class_id(), other.get_amqp_method_id());
                self.connection_error(
                    constants::COMMAND_INVALID,
                    "COMMAND_INVALID - método no canal 0",
                    c,
                    m,
                )
                .await
            }
            AMQPFrame::Method(ch, AMQPClass::Channel(m)) => self.on_channel_method(ch, m).await,
            AMQPFrame::Method(ch, method) => {
                if !self.channel_usable(ch).await? {
                    return Ok(());
                }
                if self.channels[&ch].pending.is_some() {
                    return self
                        .connection_error(
                            constants::UNEXPECTED_FRAME,
                            "UNEXPECTED_FRAME - esperava conteúdo",
                            0,
                            0,
                        )
                        .await;
                }
                match method {
                    AMQPClass::Basic(basic::AMQPMethod::Publish(p)) => {
                        self.channels.get_mut(&ch).unwrap().pending = Some(PendingContent {
                            publish: p,
                            properties: None,
                            body_size: 0,
                            body: Body::Empty,
                        });
                        Ok(())
                    }
                    other => self.on_method(ch, other).await,
                }
            }
            AMQPFrame::Header(ch, header) => {
                if !self.channel_usable(ch).await? {
                    return Ok(());
                }
                let state = self.channels.get_mut(&ch).unwrap();
                match &mut state.pending {
                    Some(p) if p.properties.is_none() => {
                        p.body_size = header.body_size;
                        p.properties = Some(header.properties);
                        if header.body_size == 0 {
                            self.complete_publish(ch).await
                        } else {
                            Ok(())
                        }
                    }
                    _ => {
                        self.connection_error(
                            constants::UNEXPECTED_FRAME,
                            "UNEXPECTED_FRAME - content header inesperado",
                            0,
                            0,
                        )
                        .await
                    }
                }
            }
            AMQPFrame::Body(ch, data) => self.on_body(ch, Bytes::from(data)).await,
        }
    }

    /// A content body frame. A body that fits in one frame (the common case)
    /// is kept as the slice of the read buffer it arrived in; only bodies
    /// split across frames are assembled into a new buffer.
    async fn on_body(&mut self, ch: u16, data: Bytes) -> Res<()> {
        if self.closing_since.is_some() || !self.channel_usable(ch).await? {
            return Ok(());
        }
        let state = self.channels.get_mut(&ch).unwrap();
        match &mut state.pending {
            Some(p) if p.properties.is_some() => {
                let received = p.body.received() + data.len() as u64;
                if received > p.body_size {
                    return self
                        .connection_error(
                            constants::FRAME_ERROR,
                            "FRAME_ERROR - corpo maior que body_size",
                            0,
                            0,
                        )
                        .await;
                }
                p.body.push(data, p.body_size);
                if received == p.body_size {
                    self.complete_publish(ch).await
                } else {
                    Ok(())
                }
            }
            _ => {
                self.connection_error(
                    constants::UNEXPECTED_FRAME,
                    "UNEXPECTED_FRAME - content body inesperado",
                    0,
                    0,
                )
                .await
            }
        }
    }

    /// `Ok(false)` = channel is closing (frames ignored).
    async fn channel_usable(&mut self, ch: u16) -> Res<bool> {
        match self.channels.get(&ch) {
            Some(s) => Ok(!s.closing),
            None => {
                self.connection_error(
                    constants::CHANNEL_ERROR,
                    &format!("CHANNEL_ERROR - canal {ch} não está aberto"),
                    0,
                    0,
                )
                .await?;
                Ok(false)
            }
        }
    }

    async fn on_channel_method(&mut self, ch: u16, m: channel::AMQPMethod) -> Res<()> {
        let reply = |m: channel::AMQPMethod| AMQPFrame::Method(ch, AMQPClass::Channel(m));
        match m {
            channel::AMQPMethod::Open(_) => {
                if self.channels.contains_key(&ch) || ch > self.channel_max {
                    return self
                        .connection_error(
                            constants::CHANNEL_ERROR,
                            &format!("CHANNEL_ERROR - canal {ch} inválido ou já aberto"),
                            channel::CLASS_ID,
                            channel::Open::METHOD_ID,
                        )
                        .await;
                }
                self.channels.insert(ch, ChannelState::default());
                self.send(&[reply(channel::AMQPMethod::OpenOk(channel::OpenOk {}))])
                    .await
            }
            channel::AMQPMethod::Close(_) => {
                if let Some(state) = self.channels.remove(&ch) {
                    self.release_unacked(state.unacked, state.tx);
                    self.release_consumers(state.consumers).await;
                }
                self.send(&[reply(channel::AMQPMethod::CloseOk(channel::CloseOk {}))])
                    .await
            }
            channel::AMQPMethod::CloseOk(_) => {
                self.channels.remove(&ch);
                Ok(())
            }
            channel::AMQPMethod::Flow(f) => {
                if !self.channel_usable(ch).await? {
                    return Ok(());
                }
                self.send(&[reply(channel::AMQPMethod::FlowOk(channel::FlowOk {
                    active: f.active,
                }))])
                .await
            }
            channel::AMQPMethod::FlowOk(_) => Ok(()),
            other => {
                let id = AMQPClass::Channel(other).get_amqp_method_id();
                self.channel_error(
                    ch,
                    &CoreError::NotImplemented("método de canal não suportado".into()),
                    channel::CLASS_ID,
                    id,
                )
                .await
            }
        }
    }

    async fn reply_ok(&self, ch: u16, method: AMQPClass) -> Res<()> {
        self.send(&[AMQPFrame::Method(ch, method)]).await
    }

    async fn on_method(&mut self, ch: u16, method: AMQPClass) -> Res<()> {
        let (class_id, method_id) = (method.get_amqp_class_id(), method.get_amqp_method_id());
        let conn = self.conn_id;
        let result: Result<Option<AMQPClass>, CoreError> = match method {
            AMQPClass::Exchange(exchange::AMQPMethod::Declare(d)) => {
                // A passive declare only checks that the exchange exists and
                // its type is ignored (clients such as the Java one's
                // `exchangeDeclarePassive` send an empty type).
                let kind = ExchangeKind::parse(d.kind.as_str()).or(d.passive.then_some(ExchangeKind::Direct));
                match kind {
                    None => Err(CoreError::PreconditionFailed(format!(
                        "tipo de exchange inválido: '{}'",
                        d.kind
                    ))),
                    Some(kind) => self
                        .broker
                        .handle(CoreCommand::DeclareExchange {
                            spec: ExchangeSpec {
                                name: d.exchange.to_string(),
                                kind,
                                durable: d.durable,
                                auto_delete: d.auto_delete,
                                internal: d.internal,
                                arguments: from_table(&d.arguments),
                            },
                            passive: d.passive,
                        })
                        .await
                        .map(|_| {
                            (!d.nowait).then_some({
                                AMQPClass::Exchange(exchange::AMQPMethod::DeclareOk(
                                    exchange::DeclareOk {},
                                ))
                            })
                        }),
                }
            }
            AMQPClass::Exchange(exchange::AMQPMethod::Delete(d)) => self
                .broker
                .handle(CoreCommand::DeleteExchange {
                    name: d.exchange.to_string(),
                    if_unused: d.if_unused,
                })
                .await
                .map(|_| {
                    (!d.nowait).then_some(AMQPClass::Exchange(exchange::AMQPMethod::DeleteOk(
                        exchange::DeleteOk {},
                    )))
                }),
            AMQPClass::Queue(queue::AMQPMethod::Declare(d)) => {
                match self
                    .broker
                    .handle(CoreCommand::DeclareQueue {
                        spec: QueueSpec {
                            name: d.queue.to_string(),
                            durable: d.durable,
                            exclusive: d.exclusive,
                            auto_delete: d.auto_delete,
                            arguments: from_table(&d.arguments),
                        },
                        passive: d.passive,
                        connection_id: conn,
                    })
                    .await
                {
                    Ok(CoreReply::QueueDeclared {
                        name,
                        message_count,
                        consumer_count,
                    }) => {
                        if let Some(s) = self.channels.get_mut(&ch) {
                            s.last_queue = name.clone();
                        }
                        Ok((!d.nowait).then(|| {
                            AMQPClass::Queue(queue::AMQPMethod::DeclareOk(queue::DeclareOk {
                                queue: ss(&name),
                                message_count,
                                consumer_count,
                            }))
                        }))
                    }
                    Ok(_) => Err(CoreError::Internal("resposta inesperada".into())),
                    Err(e) => Err(e),
                }
            }
            AMQPClass::Queue(queue::AMQPMethod::Bind(b)) => {
                let q = self.queue_name(ch, b.queue.as_str());
                self.broker
                    .handle(CoreCommand::Bind {
                        queue: q,
                        exchange: b.exchange.to_string(),
                        binding_key: b.routing_key.to_string(),
                        arguments: from_table(&b.arguments),
                        connection_id: conn,
                    })
                    .await
                    .map(|_| {
                        (!b.nowait).then_some(AMQPClass::Queue(queue::AMQPMethod::BindOk(
                            queue::BindOk {},
                        )))
                    })
            }
            AMQPClass::Queue(queue::AMQPMethod::Unbind(b)) => {
                let q = self.queue_name(ch, b.queue.as_str());
                self.broker
                    .handle(CoreCommand::Unbind {
                        queue: q,
                        exchange: b.exchange.to_string(),
                        binding_key: b.routing_key.to_string(),
                        arguments: from_table(&b.arguments),
                        connection_id: conn,
                    })
                    .await
                    .map(|_| {
                        Some(AMQPClass::Queue(queue::AMQPMethod::UnbindOk(
                            queue::UnbindOk {},
                        )))
                    })
            }
            AMQPClass::Queue(queue::AMQPMethod::Purge(p)) => {
                let q = self.queue_name(ch, p.queue.as_str());
                match self
                    .broker
                    .handle(CoreCommand::PurgeQueue {
                        name: q,
                        connection_id: conn,
                    })
                    .await
                {
                    Ok(CoreReply::Count(n)) => Ok((!p.nowait).then_some({
                        AMQPClass::Queue(queue::AMQPMethod::PurgeOk(queue::PurgeOk {
                            message_count: n,
                        }))
                    })),
                    Ok(_) => Err(CoreError::Internal("resposta inesperada".into())),
                    Err(e) => Err(e),
                }
            }
            AMQPClass::Queue(queue::AMQPMethod::Delete(d)) => {
                let q = self.queue_name(ch, d.queue.as_str());
                match self
                    .broker
                    .handle(CoreCommand::DeleteQueue {
                        name: q,
                        if_unused: d.if_unused,
                        if_empty: d.if_empty,
                        connection_id: conn,
                    })
                    .await
                {
                    Ok(CoreReply::Count(n)) => Ok((!d.nowait).then_some({
                        AMQPClass::Queue(queue::AMQPMethod::DeleteOk(queue::DeleteOk {
                            message_count: n,
                        }))
                    })),
                    Ok(_) => Err(CoreError::Internal("resposta inesperada".into())),
                    Err(e) => Err(e),
                }
            }
            AMQPClass::Basic(basic::AMQPMethod::Qos(q)) => {
                if let Some(s) = self.channels.get_mut(&ch) {
                    s.prefetch = q.prefetch_count;
                }
                Ok(Some(AMQPClass::Basic(basic::AMQPMethod::QosOk(
                    basic::QosOk {},
                ))))
            }
            AMQPClass::Basic(basic::AMQPMethod::Consume(c)) => self.consume(ch, c).await,
            AMQPClass::Basic(basic::AMQPMethod::Cancel(c)) => {
                let tag = c.consumer_tag.to_string();
                if let Some((queue, consumer_id)) = self
                    .channels
                    .get_mut(&ch)
                    .and_then(|s| s.consumers.remove(&tag))
                {
                    let _ = self
                        .broker
                        .handle(CoreCommand::Cancel { queue, consumer_id })
                        .await;
                }
                Ok((!c.nowait).then(|| {
                    AMQPClass::Basic(basic::AMQPMethod::CancelOk(basic::CancelOk {
                        consumer_tag: c.consumer_tag.clone(),
                    }))
                }))
            }
            AMQPClass::Basic(basic::AMQPMethod::Ack(a)) => self
                .settle(ch, a.delivery_tag, a.multiple, None)
                .map(|_| None),
            AMQPClass::Basic(basic::AMQPMethod::Nack(n)) => self
                .settle(ch, n.delivery_tag, n.multiple, Some(n.requeue))
                .map(|_| None),
            AMQPClass::Basic(basic::AMQPMethod::Reject(r)) => self
                .settle(ch, r.delivery_tag, false, Some(r.requeue))
                .map(|_| None),
            AMQPClass::Basic(basic::AMQPMethod::Recover(r)) => {
                let _ = self.settle(ch, 0, true, Some(true));
                let _ = r;
                Ok(Some(AMQPClass::Basic(basic::AMQPMethod::RecoverOk(
                    basic::RecoverOk {},
                ))))
            }
            AMQPClass::Basic(basic::AMQPMethod::RecoverAsync(_)) => {
                let _ = self.settle(ch, 0, true, Some(true));
                Ok(None)
            }
            AMQPClass::Basic(basic::AMQPMethod::Get(_)) => Err(CoreError::NotImplemented(
                "basic.get não é suportado na v0.1; use basic_consume".into(),
            )),
            AMQPClass::Confirm(confirm::AMQPMethod::Select(_))
                if self.channels.get(&ch).is_some_and(|s| s.tx.is_some()) =>
            {
                Err(CoreError::PreconditionFailed(
                    "o canal está em modo transacional (tx.select): confirm.select não é permitido".into(),
                ))
            }
            AMQPClass::Confirm(confirm::AMQPMethod::Select(s)) => {
                if let Some(state) = self.channels.get_mut(&ch) {
                    state.confirm = true;
                }
                Ok(
                    (!s.nowait).then_some(AMQPClass::Confirm(confirm::AMQPMethod::SelectOk(
                        confirm::SelectOk {},
                    ))),
                )
            }
            AMQPClass::Tx(tx::AMQPMethod::Select(_)) => {
                let state = self.channels.get_mut(&ch).unwrap();
                if state.confirm {
                    Err(CoreError::PreconditionFailed(
                        "o canal está em modo confirm (confirm.select): tx.select não é permitido".into(),
                    ))
                } else {
                    state.tx.get_or_insert_with(TxBuffer::default);
                    Ok(Some(AMQPClass::Tx(tx::AMQPMethod::SelectOk(tx::SelectOk {}))))
                }
            }
            AMQPClass::Tx(tx::AMQPMethod::Commit(_)) => self.tx_commit(ch).await,
            AMQPClass::Tx(tx::AMQPMethod::Rollback(_)) => {
                let state = self.channels.get_mut(&ch).unwrap();
                match state.tx.as_mut() {
                    None => Err(CoreError::PreconditionFailed("canal não transacional: use tx.select".into())),
                    Some(buf) => {
                        // Settlements are undone: the deliveries are unacked again.
                        let buf = std::mem::take(buf);
                        state.unacked.extend(buf.acks);
                        state.unacked.extend(buf.nacks.into_iter().map(|(t, (q, k, _))| (t, (q, k))));
                        Ok(Some(AMQPClass::Tx(tx::AMQPMethod::RollbackOk(tx::RollbackOk {}))))
                    }
                }
            }
            AMQPClass::Tx(_) => Ok(None),
            AMQPClass::Exchange(exchange::AMQPMethod::Bind(_))
            | AMQPClass::Exchange(exchange::AMQPMethod::Unbind(_)) => {
                Err(CoreError::NotImplemented(
                    "bindings exchange-to-exchange não são suportados na v0.1".into(),
                ))
            }
            _ => Err(CoreError::NotImplemented(format!(
                "método {class_id}.{method_id} não suportado"
            ))),
        };
        match result {
            Ok(Some(reply)) => self.reply_ok(ch, reply).await,
            Ok(None) => Ok(()),
            Err(e) => self.channel_error(ch, &e, class_id, method_id).await,
        }
    }

    fn queue_name(&self, ch: u16, name: &str) -> String {
        if name.is_empty() {
            self.channels
                .get(&ch)
                .map(|s| s.last_queue.clone())
                .unwrap_or_default()
        } else {
            name.to_string()
        }
    }

    async fn consume(
        &mut self,
        ch: u16,
        c: basic::Consume,
    ) -> Result<Option<AMQPClass>, CoreError> {
        let queue = self.queue_name(ch, c.queue.as_str());
        let tag = c.consumer_tag.to_string();
        let state = self.channels.get(&ch).unwrap();
        if !tag.is_empty() && state.consumers.contains_key(&tag) {
            return Err(CoreError::PreconditionFailed(format!(
                "consumer_tag duplicado no canal: '{tag}'"
            )));
        }
        let spec = ConsumerSpec {
            connection_id: self.conn_id,
            route: ch as u64,
            consumer_tag: tag,
            prefetch: state.prefetch,
            exclusive: c.exclusive,
            no_ack: c.no_ack,
            sink: self.dl_tx.clone(),
            arguments: from_table(&c.arguments),
        };
        match self
            .broker
            .handle(CoreCommand::Consume {
                queue: queue.clone(),
                spec,
            })
            .await?
        {
            CoreReply::ConsumerRegistered {
                consumer_id,
                consumer_tag,
            } => {
                self.channels
                    .get_mut(&ch)
                    .unwrap()
                    .consumers
                    .insert(consumer_tag.clone(), (queue, consumer_id));
                Ok((!c.nowait).then(|| {
                    AMQPClass::Basic(basic::AMQPMethod::ConsumeOk(basic::ConsumeOk {
                        consumer_tag: ss(&consumer_tag),
                    }))
                }))
            }
            _ => Err(CoreError::Internal("resposta inesperada".into())),
        }
    }

    /// `tx.commit`: publishes and acks of the transaction applied
    /// atomically by the broker; nacks/rejects follow.
    async fn tx_commit(&mut self, ch: u16) -> Result<Option<AMQPClass>, CoreError> {
        let state = self.channels.get_mut(&ch).unwrap();
        let Some(buf) = state.tx.as_mut() else {
            return Err(CoreError::PreconditionFailed("canal não transacional: use tx.select".into()));
        };
        let buf = std::mem::take(buf);
        let (publishes, returns): (Vec<PublishRequest>, Vec<Option<ReturnInfo>>) = buf.publishes.into_iter().unzip();
        let batch = crate::core::broker::TxBatch {
            publishes,
            acks: buf.acks.values().cloned().collect(),
        };
        let receipts = match self.broker.handle(CoreCommand::CommitTx(batch)).await? {
            CoreReply::TxCommitted(r) => r,
            _ => return Err(CoreError::Internal("resposta inesperada".into())),
        };
        let mut frames = Vec::new();
        for (r, ret) in receipts.iter().zip(returns) {
            if !r.routed
                && let Some(ret) = ret
            {
                frames.extend(content_frames(
                    ch,
                    AMQPClass::Basic(basic::AMQPMethod::Return(basic::Return {
                        reply_code: constants::NO_ROUTE,
                        reply_text: ss("NO_ROUTE"),
                        exchange: ss(&ret.exchange),
                        routing_key: ss(&ret.routing_key),
                    })),
                    ret.properties,
                    &ret.body,
                    self.frame_max,
                ));
            }
        }
        if !frames.is_empty() {
            self.send(&frames).await.map_err(|_| CoreError::Internal("conexão encerrada".into()))?;
        }
        for (queue, token, requeue) in buf.nacks.into_values() {
            self.broker.nack(&queue, token, requeue);
        }
        Ok(Some(AMQPClass::Tx(tx::AMQPMethod::CommitOk(tx::CommitOk {}))))
    }

    /// `requeue = None` => ACK; `Some(r)` => NACK/Reject.
    fn settle(
        &mut self,
        ch: u16,
        tag: u64,
        multiple: bool,
        requeue: Option<bool>,
    ) -> Result<(), CoreError> {
        let state = self.channels.get_mut(&ch).unwrap();
        let taken: Vec<(u64, (String, LockToken))> = if multiple {
            let keep = if tag == 0 {
                BTreeMap::new()
            } else {
                state.unacked.split_off(&(tag + 1))
            };
            std::mem::replace(&mut state.unacked, keep).into_iter().collect()
        } else {
            match state.unacked.remove(&tag) {
                Some(x) => vec![(tag, x)],
                None => {
                    return Err(CoreError::PreconditionFailed(format!(
                        "unknown delivery tag {tag}"
                    )));
                }
            }
        };
        if let Some(buf) = state.tx.as_mut() {
            // Transactional channel: applied by `tx.commit`.
            for (t, (queue, token)) in taken {
                match requeue {
                    None => {
                        buf.acks.insert(t, (queue, token));
                    }
                    Some(r) => {
                        buf.nacks.insert(t, (queue, token, r));
                    }
                }
            }
            return Ok(());
        }
        for (_, (queue, token)) in taken {
            match requeue {
                None => self.broker.ack(&queue, token),
                Some(r) => self.broker.nack(&queue, token, r),
            }
        }
        Ok(())
    }

    async fn complete_publish(&mut self, ch: u16) -> Res<()> {
        let state = self.channels.get_mut(&ch).unwrap();
        let p = state.pending.take().unwrap();
        let seq = if state.confirm {
            state.publish_seq += 1;
            Some(state.publish_seq)
        } else {
            None
        };
        let amqp_props = p.properties.unwrap_or_default();
        let mut props = props_from_amqp(&amqp_props);
        let body = p.body.into_bytes();
        let parsed: Result<PublishRequest, CoreError> = (|| {
            let aggregate_id = match props.headers.remove(control::AGGREGATE_ID) {
                None | Some(FieldValue::Void) => None,
                Some(v) => Some(v.as_string().filter(|s| !s.is_empty()).ok_or_else(|| {
                    CoreError::PreconditionFailed(
                        "x-aggregate-id must be a non-empty string".into(),
                    )
                })?),
            };
            let expected_version = match props.headers.remove(control::EXPECTED_VERSION) {
                None | Some(FieldValue::Void) => None,
                Some(v) => Some(v.as_u64().ok_or_else(|| {
                    CoreError::PreconditionFailed(
                        "x-expected-version must be an integer >= 0".into(),
                    )
                })?),
            };
            let message_id = props
                .headers
                .remove(control::MESSAGE_ID)
                .and_then(|v| v.as_string())
                .or_else(|| props.message_id.clone());
            Ok(PublishRequest {
                exchange: p.publish.exchange.to_string(),
                routing_key: p.publish.routing_key.to_string(),
                mandatory: p.publish.mandatory,
                properties: props,
                payload: body.clone(),
                aggregate_id,
                expected_version,
                message_id,
                dead_letter_copy_version: None,
            })
        })();
        let ret = p.publish.mandatory.then(|| ReturnInfo {
            exchange: p.publish.exchange.to_string(),
            routing_key: p.publish.routing_key.to_string(),
            properties: amqp_props.clone(),
            body: body.clone(),
        });
        if self.channels.get(&ch).is_some_and(|s| s.tx.is_some()) {
            return match parsed {
                Ok(req) => {
                    let state = self.channels.get_mut(&ch).unwrap();
                    state.tx.as_mut().unwrap().publishes.push((req, ret));
                    Ok(())
                }
                Err(e) => {
                    self.channel_error(ch, &e, basic::CLASS_ID, basic::Publish::METHOD_ID)
                        .await
                }
            };
        }
        let rx = match parsed {
            Err(e) => {
                let (tx, rx) = oneshot::channel();
                let _ = tx.send(Err(e));
                rx
            }
            Ok(req) => match self.broker.handle(CoreCommand::Publish(req)).await {
                Ok(CoreReply::PublishPending(rx)) => rx,
                Ok(_) => unreachable!(),
                Err(e @ (CoreError::NotFound(_) | CoreError::AccessRefused(_))) => {
                    // Missing/internal exchange: channel exception (as in RabbitMQ).
                    return self
                        .channel_error(ch, &e, basic::CLASS_ID, basic::Publish::METHOD_ID)
                        .await;
                }
                Err(e) => {
                    let (tx, rx) = oneshot::channel();
                    let _ = tx.send(Err(e));
                    rx
                }
            },
        };
        let _ = self.conf_tx.send(PendingConfirm {
            channel: ch,
            seq,
            rx,
            ret,
        });
        Ok(())
    }

    /// Handles the front of `pending`: one control event, or the deliveries
    /// one read brings. What was not read stays there.
    async fn on_pending(&mut self, pending: &mut Vec<OutboundEvent>, reader: &mut DeliveryReader) -> Res<()> {
        let mut batch = take_deliveries(pending);
        if batch.is_empty() {
            return self.on_control(pending.remove(0)).await;
        }
        batch.retain(|d| self.keep_or_release(d));
        if !batch.is_empty() {
            reader.start(&self.broker, batch);
        }
        Ok(())
    }

    async fn on_read(&mut self, read: Vec<ReadDelivery>) -> Res<()> {
        for (d, event) in read {
            // Checked again: a cancel may have come during the read.
            if self.keep_or_release(&d) {
                self.deliver(d, event).await?;
            }
        }
        Ok(())
    }

    /// Whether the consumer of `d` is still there. If it was cancelled or its
    /// channel closed, hands `d` back without counting an attempt.
    fn keep_or_release(&self, d: &Delivery) -> bool {
        let live = self
            .channels
            .get(&(d.route as u16))
            .is_some_and(|s| !s.closing && s.consumers.contains_key(&d.consumer_tag));
        if !live {
            self.broker.release(&d.queue, d.token);
        }
        live
    }

    async fn on_control(&mut self, ev: OutboundEvent) -> Res<()> {
        match ev {
            OutboundEvent::Deliver(_) => Ok(()), // taken by `on_pending`
            OutboundEvent::ConsumerCancelled {
                route,
                consumer_tag,
            }
            | OutboundEvent::ConsumerFenced {
                route,
                consumer_tag,
            } => {
                let ch = route as u16;
                let Some(state) = self.channels.get_mut(&ch) else {
                    return Ok(());
                };
                if state.closing || state.consumers.remove(&consumer_tag).is_none() {
                    return Ok(());
                }
                self.send(&[AMQPFrame::Method(
                    ch,
                    AMQPClass::Basic(basic::AMQPMethod::Cancel(basic::Cancel {
                        consumer_tag: ss(&consumer_tag),
                        nowait: true,
                    })),
                )])
                .await
            }
        }
    }

    /// Sends a delivery of a live consumer.
    async fn deliver(&mut self, d: Delivery, event: Result<Option<StoredEvent>, StorageError>) -> Res<()> {
        let ch = d.route as u16;
        let event = match event {
            Ok(v) => v,
            Err(e) => {
                tracing::error!(exchange = %d.exchange, offset = d.global_offset, error = %e, "falha ao ler evento para entrega");
                None
            }
        };
        let Some(event) = event else {
            self.broker.nack(&d.queue, d.token, true);
            return Ok(());
        };
        let mut props = event.properties;
        let h = &mut props.headers;
        // Lock-free lane events carry no AggregateId/version.
        if !crate::queue::is_lane_key(&d.aggregate_id) {
            h.insert(
                control::AGGREGATE_ID.into(),
                FieldValue::str(&d.aggregate_id),
            );
            h.insert(
                control::EVENT_VERSION.into(),
                FieldValue::I64(d.version as i64),
            );
        }
        h.insert(control::LOCK_EPOCH.into(), FieldValue::I64(d.token as i64));
        h.entry(control::GLOBAL_OFFSET.into())
            .or_insert(FieldValue::I64(d.global_offset as i64));
        let state = self.channels.get_mut(&ch).unwrap();
        state.delivery_tag += 1;
        let tag = state.delivery_tag;
        state.unacked.insert(tag, (d.queue.clone(), d.token));
        let bytes = content_bytes(
            ch,
            AMQPClass::Basic(basic::AMQPMethod::Deliver(basic::Deliver {
                consumer_tag: ss(&d.consumer_tag),
                delivery_tag: tag,
                redelivered: d.redelivered,
                exchange: ss(crate::core::broker::logical_name(&d.exchange)),
                routing_key: ss(&event.routing_key),
            })),
            props_to_amqp(&props),
            &event.payload,
            self.frame_max,
        );
        self.out.send(bytes).await.map_err(|_| End::Slow)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(frames: &[AMQPFrame]) -> BytesMut {
        BytesMut::from(&encode(frames)[..])
    }

    #[test]
    fn body_frames_are_sliced_from_the_read_buffer() {
        let mut buf = wire(&[AMQPFrame::Body(5, b"hello".to_vec()), AMQPFrame::Body(5, Vec::new())]);
        let base = buf.as_ptr() as usize;
        match try_parse(&mut buf, 131072) {
            Parsed::Body(5, b) => {
                assert_eq!(&b[..], b"hello");
                assert_eq!(b.as_ptr() as usize, base + 7, "a slice, not a copy");
            }
            _ => panic!("expected a body frame"),
        }
        assert!(matches!(try_parse(&mut buf, 131072), Parsed::Body(5, b) if b.is_empty()));
        assert!(matches!(try_parse(&mut buf, 131072), Parsed::NeedMore));
    }

    #[test]
    fn malformed_body_frames_are_rejected() {
        let mut bad_end = wire(&[AMQPFrame::Body(1, b"abc".to_vec())]);
        let last = bad_end.len() - 1;
        bad_end[last] = 0;
        assert!(matches!(try_parse(&mut bad_end, 0), Parsed::Malformed));
        // A partial body frame waits for more bytes.
        let full = wire(&[AMQPFrame::Body(1, b"abcdef".to_vec())]);
        let mut part = BytesMut::from(&full[..full.len() - 2]);
        assert!(matches!(try_parse(&mut part, 0), Parsed::NeedMore));
    }

    #[test]
    fn bodies_assembled_from_several_frames_keep_their_bytes() {
        let mut b = Body::Empty;
        b.push(Bytes::from_static(b"ab"), 6);
        assert!(matches!(b, Body::One(_)));
        b.push(Bytes::from_static(b"cd"), 6);
        b.push(Bytes::from_static(b"ef"), 6);
        assert_eq!(b.received(), 6);
        assert_eq!(&b.into_bytes()[..], b"abcdef");
    }

    #[test]
    fn delivery_bytes_match_the_frame_encoder() {
        let method = AMQPClass::Basic(basic::AMQPMethod::Deliver(basic::Deliver {
            consumer_tag: ss("c"),
            delivery_tag: 9,
            redelivered: false,
            exchange: ss("x"),
            routing_key: ss("k"),
        }));
        let body: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
        for frame_max in [4096u32, 300, 9] {
            let fast = content_bytes(3, method.clone(), AMQPProperties::default(), &body, frame_max);
            let reference = encode(&content_frames(3, method.clone(), AMQPProperties::default(), &body, frame_max));
            assert_eq!(fast, reference, "frame_max {frame_max}");
        }
    }
}
