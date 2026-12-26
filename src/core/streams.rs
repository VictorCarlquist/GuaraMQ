//! Stream consumers and consumer groups: reading an exchange log directly,
//! Kafka-style, with offsets kept by the server.
//!
//! `basic.consume(queue = <exchange>, arguments = {...})` with
//! `x-stream-offset` and/or `x-consumer-group` subscribes to the exchange
//! log itself instead of a queue:
//!
//! - **Start**: `x-stream-offset` = `"first"`, `"last"`, `"next"`
//!   (default), an offset, or an AMQP timestamp (first event at or after
//!   it). A group resumes from its committed position instead.
//! - **Delivery**: every event in offset order (per partition), carrying
//!   `x-global-offset`; `basic.qos` bounds the unacked window.
//! - **Groups** (`x-consumer-group`): the partitions of the exchange
//!   (`x-partitions`, 1 for a plain exchange) are split among the members
//!   (round robin by join order); a join or leave rebalances. A partition
//!   moved to another member restarts from the committed position, so
//!   unacked events are redelivered (at-least-once).
//! - **Commits**: the position of a partition is the first offset not yet
//!   acked (everything below it was acked). Positions are flushed every
//!   100 ms and on rebalance/leave, into the queue-state store (so they are
//!   replicated in Raft modes); a crash redelivers at most the last 100 ms.
//! - `basic.nack(requeue=true)` redelivers the event; `requeue=false`
//!   skips it (counted as processed). `no_ack` consumers commit on send.
//!
//! Admin: `GET /admin/consumer-groups`, `PUT
//! /admin/consumer-groups/{g}/offsets` (reset / seek),
//! `DELETE /admin/consumer-groups/{g}`.

use super::*;
use crate::core::command::{ConsumerSpec, Delivery, OutboundEvent};
use crate::core::value::{FieldValue, HeaderMap};
use crate::storage::traits::QueueStateChange;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Mutex as StdMutex, Weak};
use tokio::sync::{Notify, watch};

/// Prefix of `Delivery.queue` for stream deliveries:
/// `<prefix><exchange>#<consumer id>` (the exchange name keeps the
/// Multi-Raft placement of acks right).
pub const STREAM_PREFIX: &str = "\u{1}stream:";
const GROUP_PREFIX: &str = "\u{1}cg:";
const GROUP_INDEX: &str = "\u{1}cg-index";
const POSITION_KEY: &str = "\u{1}position";
const DEFAULT_PREFETCH: usize = 100;
const READ_BATCH: usize = 128;

pub fn is_stream_consume(args: &HeaderMap) -> bool {
    args.contains_key("x-stream-offset") || args.contains_key("x-consumer-group")
}

pub fn is_stream_queue(q: &str) -> bool {
    q.starts_with(STREAM_PREFIX)
}

fn sub_of_queue(q: &str) -> Option<ConsumerId> {
    q.rsplit_once('#')?.1.parse().ok()
}

/// Queue-state entry holding the positions of a group on one exchange.
fn group_queue(group: &str, logical: &str) -> String {
    format!("{GROUP_PREFIX}{group}\u{1}{logical}")
}

/// Where to start reading.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StartAt {
    First,
    Last,
    Next,
    Offset(u64),
    Timestamp(u64),
}

impl StartAt {
    pub fn parse(v: Option<&FieldValue>) -> Result<Self, CoreError> {
        let bad = || CoreError::PreconditionFailed("x-stream-offset: use first, last, next, um offset ou um timestamp".into());
        match v {
            None | Some(FieldValue::Void) => Ok(Self::Next),
            Some(FieldValue::Timestamp(t)) => Ok(Self::Timestamp(t * 1000)),
            Some(v) => {
                if let Some(s) = v.as_string() {
                    return match s.as_str() {
                        "first" => Ok(Self::First),
                        "last" => Ok(Self::Last),
                        "next" => Ok(Self::Next),
                        other => other.parse::<u64>().map(Self::Offset).map_err(|_| bad()),
                    };
                }
                v.as_u64().map(Self::Offset).ok_or_else(bad)
            }
        }
    }
}

/// One `basic.consume` on an exchange log.
struct Sub {
    id: ConsumerId,
    spec: ConsumerSpec,
    logical: String,
    group: Option<String>,
    queue: String,
    prefetch: usize,
    start: StartAt,
    state: StdMutex<SubState>,
    window: Notify,
    /// `basic.cancel`: no more deliveries, acks of in-flight ones still count.
    cancelled: std::sync::atomic::AtomicBool,
}

#[derive(Default)]
struct SubState {
    /// token -> (partition, offset)
    in_flight: HashMap<LockToken, (usize, u64)>,
    /// Nacked with requeue: delivered again before new events.
    retry: VecDeque<(usize, u64)>,
    next_token: u64,
}

/// A consumer group on one logical exchange.
struct Group {
    name: String,
    logical: String,
    partitions: Vec<String>,
    st: StdMutex<GroupState>,
}

struct GroupState {
    members: BTreeMap<ConsumerId, Arc<Sub>>,
    /// Committed position of each partition (next offset to consume).
    position: Vec<u64>,
    /// Delivered and not yet acked, per partition.
    pending: Vec<BTreeSet<u64>>,
    /// Highest offset handed out, per partition (+1 = next to read).
    read_upto: Vec<u64>,
    /// partition -> (owner, stop signal of its reader)
    readers: HashMap<usize, (ConsumerId, watch::Sender<bool>)>,
    dirty: bool,
}

#[derive(Default)]
pub(super) struct StreamHub {
    subs: StdMutex<HashMap<ConsumerId, Arc<Sub>>>,
    /// Readers of subscriptions without a group.
    solo: StdMutex<HashMap<ConsumerId, Vec<watch::Sender<bool>>>>,
    groups: StdMutex<HashMap<(String, String), Arc<Group>>>,
}

impl Group {
    /// First offset not yet acked (0 = partition never read).
    fn commit_point(st: &GroupState, p: usize) -> u64 {
        if st.position[p] == 0 && st.read_upto[p] == 0 && st.pending[p].is_empty() {
            return 0;
        }
        st.pending[p].iter().next().copied().unwrap_or(st.read_upto[p] + 1).max(st.position[p])
    }
}

impl Broker {
    fn hub(&self) -> &StreamHub {
        &self.inner.streams
    }

    async fn resolve_start(&self, physical: &str, start: &StartAt) -> Result<u64, CoreError> {
        let ev = &self.inner.events;
        let first = ev.log_start(physical).await?;
        let head = ev.latest_global_offset(physical).await?;
        Ok(match start {
            StartAt::First => first,
            StartAt::Last => head.max(first),
            StartAt::Next => head + 1,
            StartAt::Offset(o) => (*o).max(first),
            StartAt::Timestamp(t) => offset_at_time(&**ev, physical, *t, first, head).await?,
        })
    }

    /// `basic.consume` on an exchange log (see the module documentation).
    pub(super) async fn consume_stream(&self, exchange: &str, spec: ConsumerSpec) -> Result<CoreReply, CoreError> {
        if !self.exchange_exists(exchange) {
            return Err(CoreError::NotFound(format!("no exchange '{exchange}'")));
        }
        let start = StartAt::parse(spec.arguments.get("x-stream-offset"))?;
        let group = match spec.arguments.get("x-consumer-group") {
            None | Some(FieldValue::Void) => None,
            Some(v) => Some(v.as_string().filter(|s| !s.is_empty()).ok_or_else(|| {
                CoreError::PreconditionFailed("x-consumer-group deve ser uma string não vazia".into())
            })?),
        };
        let id = self.inner.consumer_ids.next();
        let tag = if spec.consumer_tag.is_empty() {
            format!("amq.ctag-stream-{id}")
        } else {
            spec.consumer_tag.clone()
        };
        let mut spec = spec;
        spec.consumer_tag = tag.clone();
        let sub = Arc::new(Sub {
            id,
            prefetch: if spec.prefetch == 0 { DEFAULT_PREFETCH } else { spec.prefetch as usize },
            queue: format!("{STREAM_PREFIX}{exchange}#{id}"),
            logical: exchange.to_string(),
            group: group.clone(),
            start,
            spec,
            state: StdMutex::new(SubState::default()),
            window: Notify::new(),
            cancelled: Default::default(),
        });
        self.hub().subs.lock().unwrap().insert(id, sub.clone());
        let partitions = self.physical_names(exchange);
        match group {
            None => {
                let mut stops = Vec::new();
                for (p, physical) in partitions.iter().enumerate() {
                    let from = self.resolve_start(physical, &sub.start).await?;
                    let (tx, rx) = watch::channel(false);
                    stops.push(tx);
                    self.spawn_reader(sub.clone(), None, p, physical.clone(), from, rx);
                }
                self.hub().solo.lock().unwrap().insert(id, stops);
            }
            Some(name) => {
                let g = self.group(&name, exchange, partitions).await?;
                g.st.lock().unwrap().members.insert(id, sub.clone());
                self.rebalance(&g, &sub.start).await?;
            }
        }
        tracing::info!(exchange, consumer = %tag, group = ?sub.group, "consumidor de stream registrado");
        Ok(CoreReply::ConsumerRegistered {
            consumer_id: id,
            consumer_tag: tag,
        })
    }

    /// The group (loaded with its committed positions on first use).
    async fn group(&self, name: &str, logical: &str, partitions: Vec<String>) -> Result<Arc<Group>, CoreError> {
        let key = (name.to_string(), logical.to_string());
        if let Some(g) = self.hub().groups.lock().unwrap().get(&key) {
            return Ok(g.clone());
        }
        let saved = self.inner.queue_state.load_recovered_state(&group_queue(name, logical)).await?;
        let mut position = Vec::new();
        for p in &partitions {
            position.push(saved.ack_cursors.get(&(p.clone(), POSITION_KEY.to_string())).copied().unwrap_or(0));
        }
        self.inner
            .queue_state
            .apply(
                GROUP_INDEX,
                vec![QueueStateChange::Ack {
                    exchange: name.to_string(),
                    aggregate_id: logical.to_string(),
                    offset: 1,
                }],
            )
            .await?;
        let n = partitions.len();
        let g = Arc::new(Group {
            name: name.to_string(),
            logical: logical.to_string(),
            partitions,
            st: StdMutex::new(GroupState {
                members: BTreeMap::new(),
                read_upto: position.iter().map(|p| p.saturating_sub(1)).collect(),
                position,
                pending: vec![BTreeSet::new(); n],
                readers: HashMap::new(),
                dirty: false,
            }),
        });
        let mut groups = self.hub().groups.lock().unwrap();
        let g = groups.entry(key).or_insert(g).clone();
        drop(groups);
        // Periodic commit of the positions.
        let weak = Arc::downgrade(&self.inner);
        let wg = Arc::downgrade(&g);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let (Some(inner), Some(g)) = (weak.upgrade(), wg.upgrade()) else { return };
                let b = Broker { inner };
                if b.is_fenced() {
                    return;
                }
                b.flush_group(&g).await;
            }
        });
        Ok(g)
    }

    /// Persists the positions that moved.
    async fn flush_group(&self, g: &Group) {
        let changes: Vec<QueueStateChange> = {
            let mut st = g.st.lock().unwrap();
            if !st.dirty {
                return;
            }
            st.dirty = false;
            (0..g.partitions.len())
                .map(|p| {
                    let pos = Group::commit_point(&st, p);
                    st.position[p] = pos;
                    QueueStateChange::Ack {
                        exchange: g.partitions[p].clone(),
                        aggregate_id: POSITION_KEY.into(),
                        offset: pos,
                    }
                })
                .filter(|c| matches!(c, QueueStateChange::Ack { offset, .. } if *offset > 0))
                .collect()
        };
        if let Err(e) = self.inner.queue_state.apply(&group_queue(&g.name, &g.logical), changes).await {
            tracing::warn!(group = %g.name, error = %e, "consumer group: falha ao gravar as posições (nova tentativa)");
            g.st.lock().unwrap().dirty = true;
        }
    }

    /// Splits the partitions among the members (round robin, join order)
    /// and restarts the readers of every partition that changed owner.
    async fn rebalance(&self, g: &Arc<Group>, start: &StartAt) -> Result<(), CoreError> {
        self.flush_group(g).await;
        let mut starts = Vec::new();
        for (p, physical) in g.partitions.iter().enumerate() {
            let pos = g.st.lock().unwrap().position[p];
            starts.push(if pos > 0 { pos } else { self.resolve_start(physical, start).await? });
        }
        let mut spawn = Vec::new();
        {
            let mut st = g.st.lock().unwrap();
            let members: Vec<Arc<Sub>> = st.members.values().cloned().collect();
            for p in 0..g.partitions.len() {
                let owner = (!members.is_empty()).then(|| members[p % members.len()].clone());
                let current = st.readers.get(&p).map(|(id, _)| *id);
                if current.is_some() && current == owner.as_ref().map(|o| o.id) {
                    continue;
                }
                if let Some((old, stop)) = st.readers.remove(&p) {
                    let _ = stop.send(true);
                    // A live member losing the partition: its unacked
                    // deliveries go back to it (acks of a cancelled
                    // consumer still count).
                    if st.members.contains_key(&old)
                        && let Some(sub) = self.hub().subs.lock().unwrap().get(&old)
                    {
                        let mut s = sub.state.lock().unwrap();
                        s.in_flight.retain(|_, (pp, _)| *pp != p);
                        s.retry.retain(|(pp, _)| *pp != p);
                    }
                }
                let from = if st.position[p] > 0 {
                    Group::commit_point(&st, p)
                } else {
                    starts[p]
                };
                st.position[p] = from;
                st.pending[p].clear();
                st.read_upto[p] = from.saturating_sub(1);
                st.dirty = true;
                if let Some(owner) = owner {
                    let (tx, rx) = watch::channel(false);
                    st.readers.insert(p, (owner.id, tx));
                    spawn.push((owner, p, from, rx));
                }
            }
        }
        for (owner, p, from, rx) in spawn {
            tracing::info!(group = %g.name, exchange = %g.logical, partition = p, consumer = %owner.spec.consumer_tag, from, "consumer group: partição atribuída");
            self.spawn_reader(owner, Some(g.clone()), p, g.partitions[p].clone(), from, rx);
        }
        Ok(())
    }

    fn spawn_reader(&self, sub: Arc<Sub>, group: Option<Arc<Group>>, part: usize, physical: String, from: u64, mut stop: watch::Receiver<bool>) {
        let weak: Weak<Inner> = Arc::downgrade(&self.inner);
        // Woken by the exchange actor on every durable append.
        let mut head = self.exchange(&physical).map(|h| h.head.clone());
        tokio::spawn(async move {
            let mut next = from;
            loop {
                if *stop.borrow() {
                    return;
                }
                // Unacked window.
                let free = {
                    let s = sub.state.lock().unwrap();
                    sub.prefetch.saturating_sub(s.in_flight.len())
                };
                if free == 0 {
                    tokio::select! {
                        _ = sub.window.notified() => {}
                        _ = stop.changed() => {}
                        _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                    }
                    continue;
                }
                let Some(inner) = weak.upgrade() else { return };
                let b = Broker { inner };
                if b.is_fenced() {
                    return;
                }
                // Redeliveries (nack with requeue) first.
                let retry = {
                    let mut s = sub.state.lock().unwrap();
                    let i = s.retry.iter().position(|(p, _)| *p == part);
                    i.and_then(|i| s.retry.remove(i))
                };
                let redelivered = retry.is_some();
                let read = match retry {
                    Some((_, off)) => b.inner.events.read_from(&physical, off, 1).await,
                    None => b.inner.events.read_from(&physical, next, free.min(READ_BATCH)).await,
                };
                drop(b);
                let events = match read {
                    Ok(events) => events,
                    Err(StorageError::DataLoss { from, to }) => {
                        tracing::error!(exchange = %physical, from, to, "lost log range skipped by a stream consumer");
                        if !redelivered {
                            next = to + 1;
                        }
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(exchange = %physical, offset = next, error = %e, "stream read failed; retrying");
                        // Not lost: the redelivery is still due.
                        if let Some(r) = retry {
                            sub.state.lock().unwrap().retry.push_front(r);
                        }
                        tokio::select! {
                            _ = stop.changed() => {}
                            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        }
                        continue;
                    }
                };
                if events.is_empty() {
                    match head.as_mut() {
                        Some(h) => {
                            // Re-check after marking seen: an append between the
                            // read and now is not missed.
                            h.borrow_and_update();
                            if *h.borrow() < next {
                                tokio::select! {
                                    _ = stop.changed() => {}
                                    // A nack with requeue adds a redelivery.
                                    _ = sub.window.notified() => {}
                                    r = h.changed() => if r.is_err() { head = None },
                                    // Safety net (appends bypassing the actor).
                                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                                }
                            } else {
                                // Head beyond us but nothing readable (read
                                // error, hole): back off instead of spinning.
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                        }
                        None => {
                            tokio::select! {
                                _ = stop.changed() => {}
                                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                            }
                        }
                    }
                    continue;
                }
                for e in events {
                    if *stop.borrow() {
                        return;
                    }
                    let off = e.global_offset;
                    let token = {
                        let mut s = sub.state.lock().unwrap();
                        s.next_token += 1;
                        let t = (sub.id << 24) ^ s.next_token;
                        if !sub.spec.no_ack {
                            s.in_flight.insert(t, (part, off));
                        }
                        t
                    };
                    if let Some(g) = &group {
                        let mut st = g.st.lock().unwrap();
                        if !sub.spec.no_ack {
                            st.pending[part].insert(off);
                        }
                        st.read_upto[part] = st.read_upto[part].max(off);
                        st.dirty = true;
                    }
                    let d = Delivery {
                        queue: sub.queue.clone(),
                        route: sub.spec.route,
                        consumer_tag: sub.spec.consumer_tag.clone(),
                        token,
                        exchange: physical.clone(),
                        global_offset: off,
                        aggregate_id: e.aggregate_id.clone().unwrap_or_else(|| crate::queue::lane_key(&physical, off)),
                        version: e.version.unwrap_or(0),
                        redelivered,
                        retry_count: 0,
                    };
                    if sub.spec.sink.send(OutboundEvent::Deliver(d)).await.is_err() {
                        return; // session gone; the cancel cleans up
                    }
                    if !redelivered {
                        next = off + 1;
                    }
                }
            }
        });
    }

    /// Ack / nack of a stream delivery.
    pub(super) fn settle_stream(&self, queue: &str, token: LockToken, requeue: Option<bool>) {
        let Some(id) = sub_of_queue(queue) else { return };
        let Some(sub) = self.hub().subs.lock().unwrap().get(&id).cloned() else { return };
        let (taken, left) = {
            let mut s = sub.state.lock().unwrap();
            let t = s.in_flight.remove(&token);
            (t, s.in_flight.len())
        };
        let Some((part, off)) = taken else { return }; // revoked by a rebalance
        if sub.cancelled.load(Ordering::Relaxed) {
            // Cancelled consumer: an ack still counts; a release leaves the
            // event pending, so the next owner of the partition gets it.
            if requeue != Some(true)
                && let Some(g) = self.group_of_sub(&sub)
            {
                let mut st = g.st.lock().unwrap();
                st.pending[part].remove(&off);
                st.dirty = true;
            }
            if left == 0 {
                self.hub().subs.lock().unwrap().remove(&id);
            }
            return;
        }
        if requeue == Some(true) {
            // Still pending in the group: the position stays below it.
            sub.state.lock().unwrap().retry.push_back((part, off));
        } else if let Some(g) = self.group_of_sub(&sub) {
            let mut st = g.st.lock().unwrap();
            st.pending[part].remove(&off);
            st.dirty = true;
        }
        sub.window.notify_one();
    }

    fn group_of_sub(&self, sub: &Sub) -> Option<Arc<Group>> {
        let name = sub.group.as_ref()?;
        self.hub().groups.lock().unwrap().get(&(name.clone(), sub.logical.clone())).cloned()
    }

    /// Cancel of a stream consumer. `gone` (channel/connection closed)
    /// drops its unacked deliveries; a plain `basic.cancel` only stops the
    /// deliveries — acks of the in-flight ones still count.
    /// Returns false when `consumer_id` is not a stream consumer.
    pub(super) async fn cancel_stream(&self, consumer_id: ConsumerId, gone: bool) -> bool {
        let sub = {
            let mut subs = self.hub().subs.lock().unwrap();
            let Some(sub) = subs.get(&consumer_id).cloned() else {
                return false;
            };
            if sub.cancelled.swap(true, Ordering::Relaxed) && !gone {
                return true; // already cancelled
            }
            if gone || sub.state.lock().unwrap().in_flight.is_empty() {
                subs.remove(&consumer_id);
            }
            sub
        };
        if let Some(stops) = self.hub().solo.lock().unwrap().remove(&consumer_id) {
            for s in stops {
                let _ = s.send(true);
            }
        }
        if let Some(g) = self.group_of_sub(&sub) {
            {
                let mut st = g.st.lock().unwrap();
                st.members.remove(&consumer_id);
                if gone {
                    // Its unacked deliveries return to the partitions.
                    let flight: Vec<(usize, u64)> = sub.state.lock().unwrap().in_flight.values().copied().collect();
                    for (p, off) in flight {
                        st.pending[p].remove(&off);
                        st.read_upto[p] = st.read_upto[p].min(off.saturating_sub(1));
                    }
                }
                let owned: Vec<usize> = st.readers.iter().filter(|(_, (o, _))| *o == consumer_id).map(|(p, _)| *p).collect();
                for p in owned {
                    if let Some((_, stop)) = st.readers.remove(&p) {
                        let _ = stop.send(true);
                    }
                }
                st.dirty = true;
            }
            let _ = self.rebalance(&g, &sub.start).await;
        }
        tracing::info!(consumer = %sub.spec.consumer_tag, "consumidor de stream encerrado");
        true
    }

    /// Stream consumers of a closed connection.
    pub(super) async fn stream_connection_closed(&self, conn: ConnectionId) {
        let ids: Vec<ConsumerId> = self
            .hub()
            .subs
            .lock()
            .unwrap()
            .values()
            .filter(|s| s.spec.connection_id == conn)
            .map(|s| s.id)
            .collect();
        for id in ids {
            self.cancel_stream(id, true).await;
        }
    }

    /// Stops every reader (fencing).
    pub(super) fn stop_streams(&self) {
        for (_, stops) in self.hub().solo.lock().unwrap().drain() {
            for s in stops {
                let _ = s.send(true);
            }
        }
        for g in self.hub().groups.lock().unwrap().values() {
            for (_, (_, stop)) in g.st.lock().unwrap().readers.drain() {
                let _ = stop.send(true);
            }
        }
    }

    /// Every known group with its members, positions and lag.
    pub async fn consumer_groups(&self) -> Result<Vec<serde_json::Value>, CoreError> {
        let index = self.inner.queue_state.load_recovered_state(GROUP_INDEX).await?;
        let mut keys: BTreeSet<(String, String)> = index.ack_cursors.keys().cloned().collect();
        keys.extend(self.hub().groups.lock().unwrap().keys().cloned());
        let mut out = Vec::new();
        for (name, logical) in keys {
            if !self.exchange_exists(&logical) {
                continue;
            }
            let saved = self.inner.queue_state.load_recovered_state(&group_queue(&name, &logical)).await?;
            let live = self.hub().groups.lock().unwrap().get(&(name.clone(), logical.clone())).cloned();
            let mut parts = Vec::new();
            for (p, physical) in self.physical_names(&logical).iter().enumerate() {
                let head = self.inner.events.latest_global_offset(physical).await.unwrap_or(0);
                let (position, owner) = match &live {
                    Some(g) => {
                        let st = g.st.lock().unwrap();
                        let owner = st.readers.get(&p).and_then(|(id, _)| st.members.get(id)).map(|s| s.spec.consumer_tag.clone());
                        (Group::commit_point(&st, p), owner)
                    }
                    None => (saved.ack_cursors.get(&(physical.clone(), POSITION_KEY.to_string())).copied().unwrap_or(0), None),
                };
                let lag = if position == 0 { head } else { head.saturating_sub(position.saturating_sub(1)) };
                parts.push(serde_json::json!({
                    "partition": p, "exchange": physical, "position": position, "head": head, "lag": lag, "owner": owner,
                }));
            }
            let members: Vec<String> = live
                .as_ref()
                .map(|g| g.st.lock().unwrap().members.values().map(|s| s.spec.consumer_tag.clone()).collect())
                .unwrap_or_default();
            out.push(serde_json::json!({"group": name, "exchange": logical, "members": members, "partitions": parts}));
        }
        Ok(out)
    }

    /// Moves a group's positions (`partition = None`: every partition).
    /// Active members restart from the new positions.
    pub async fn reset_group(&self, name: &str, logical: &str, partition: Option<usize>, start: StartAt) -> Result<(), CoreError> {
        self.ensure_leader()?;
        if !self.exchange_exists(logical) {
            return Err(CoreError::NotFound(format!("no exchange '{logical}'")));
        }
        let partitions = self.physical_names(logical);
        let mut targets = Vec::new();
        for (p, physical) in partitions.iter().enumerate() {
            if partition.is_none_or(|x| x == p) {
                targets.push((p, self.resolve_start(physical, &start).await?));
            }
        }
        if targets.is_empty() {
            return Err(CoreError::PreconditionFailed(format!("partição inexistente: {partition:?}")));
        }
        // Positions only move forward in the store: rewrite the group.
        let q = group_queue(name, logical);
        let mut saved = self.inner.queue_state.load_recovered_state(&q).await?;
        for (p, pos) in &targets {
            saved.ack_cursors.insert((partitions[*p].clone(), POSITION_KEY.into()), *pos);
        }
        self.inner.queue_state.delete_queue(&q).await?;
        self.inner.queue_state.apply(&q, saved.into_changes()).await?;
        let g = self.group(name, logical, partitions).await?;
        {
            let mut st = g.st.lock().unwrap();
            for (p, pos) in &targets {
                if let Some((owner, stop)) = st.readers.remove(p) {
                    let _ = stop.send(true);
                    if let Some(sub) = self.hub().subs.lock().unwrap().get(&owner) {
                        let mut s = sub.state.lock().unwrap();
                        s.in_flight.retain(|_, (pp, _)| pp != p);
                        s.retry.retain(|(pp, _)| pp != p);
                    }
                }
                st.position[*p] = *pos;
                st.pending[*p].clear();
                st.read_upto[*p] = pos.saturating_sub(1);
            }
        }
        tracing::warn!(target: "audit", group = name, exchange = logical, ?partition, "consumer group: posições redefinidas");
        self.rebalance(&g, &StartAt::Next).await
    }

    /// Forgets a group without members.
    pub async fn delete_group(&self, name: &str, logical: &str) -> Result<(), CoreError> {
        self.ensure_leader()?;
        let key = (name.to_string(), logical.to_string());
        if let Some(g) = self.hub().groups.lock().unwrap().get(&key)
            && !g.st.lock().unwrap().members.is_empty()
        {
            return Err(CoreError::PreconditionFailed(format!("o grupo '{name}' tem consumidores ativos")));
        }
        self.hub().groups.lock().unwrap().remove(&key);
        self.inner.queue_state.delete_queue(&group_queue(name, logical)).await?;
        let mut index = self.inner.queue_state.load_recovered_state(GROUP_INDEX).await?;
        index.ack_cursors.remove(&key);
        self.inner.queue_state.delete_queue(GROUP_INDEX).await?;
        self.inner.queue_state.apply(GROUP_INDEX, index.into_changes()).await?;
        Ok(())
    }
}
