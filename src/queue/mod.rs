//! `QueueActor`: sub-queues isolated per `AggregateId`, `dynamic` dispatch,
//! in-flight locks with fencing token, `ack_timeout` sweeper and DLQ.
//!
//! Uses only `Arc<dyn QueueStateStore>` / `Arc<dyn EventLogStore>`. Every
//! durable transition is written (group commit + fsync) before any
//! external effect (delivery or DLQ copy).

pub mod dlq;
pub mod engine;
pub mod in_flight;
pub mod inspect;
pub mod metrics;
pub mod replay;
pub mod sweeper;

use crate::core::command::{ConsumerId, ConsumerSpec, LockToken, OutboundEvent};
use crate::core::error::CoreError;
use crate::core::value::{arg_string, arg_u64};
use crate::exchange::router::BindingFilter;
use crate::storage::traits::{
    EventLogStore, QueueDef, QueueRecoveredState, QueueStateChange, QueueStateStore, StorageError,
};
use dlq::{DeadLetterJob, DlqPolicy, ExchangeResolver};
use engine::{DispatchMode, Effect, PageRequest, QueueConfig, QueueEngine, QueueStats, ReplayId};
use std::collections::HashMap;
use in_flight::FencingTokens;
use metrics::QueueMetrics;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

const MAX_MSGS_PER_TURN: usize = 512;
const REPLAY_PAGE: usize = 512;
/// First and longest wait before a replay repeats a read that failed.
const REPLAY_RETRY_MIN: Duration = Duration::from_secs(1);
const REPLAY_RETRY_MAX: Duration = Duration::from_secs(30);
/// How long a queue that lost its group's leadership waits for the broker's
/// fence before falling back to fail-stop.
const FENCE_GRACE: Duration = Duration::from_secs(10);

/// Event pointer in a queue (zero payload duplication).
/// Durable identity of a delivery (what an ack persists), recorded in
/// transaction intents so a recovered commit can ack without lock tokens.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AckDesc {
    pub aggregate_id: String,
    pub exchange: String,
    pub offset: u64,
    pub from_dlq: bool,
}

/// Event pointer in a queue. Every pending event of every queue is one of
/// these in RAM, so the names are shared (`Arc<str>`): an exchange creates
/// one per event and every target queue, sub-queue key and index points to
/// the same strings instead of copying them.
#[derive(Clone, Debug, PartialEq)]
pub struct QueueEntry {
    pub exchange: Arc<str>,
    pub offset: u64,
    pub aggregate_id: Arc<str>,
    pub version: u64,
    pub retry_count: u32,
    pub redelivered: bool,
    /// Re-injected from the DLQ by a redrive.
    pub from_dlq: bool,
    /// Whose progress its acknowledgement counts for: 0 = the queue's in the
    /// exchange, n = that of the queue's n-th replay (see [`replay`]).
    pub replay: u16,
}

/// Prefix of the synthetic aggregate key used by the lock-free lane
/// (`x-require-aggregate-id: false`): every event without an `AggregateId`
/// becomes its own "aggregate", so it never blocks other events while still
/// reusing locks, retries and the DLQ.
pub const LANE_PREFIX: &str = "\u{1}lane:";

pub fn lane_key(exchange: &str, offset: u64) -> String {
    format!("{LANE_PREFIX}{exchange}:{offset}")
}

pub fn is_lane_key(aggregate_id: &str) -> bool {
    aggregate_id.starts_with(LANE_PREFIX)
}

impl QueueEntry {
    /// Pointer for a stored event; events without `AggregateId` go to the
    /// lock-free lane.
    pub fn for_event(
        exchange: &Arc<str>,
        offset: u64,
        aggregate_id: Option<&str>,
        version: Option<u64>,
    ) -> Self {
        match aggregate_id {
            Some(a) => Self::new(exchange.clone(), offset, a, version.unwrap_or(0)),
            None => Self::new(exchange.clone(), offset, lane_key(exchange, offset), 0),
        }
    }

    pub fn new(
        exchange: impl Into<Arc<str>>,
        offset: u64,
        aggregate_id: impl Into<Arc<str>>,
        version: u64,
    ) -> Self {
        Self {
            exchange: exchange.into(),
            offset,
            aggregate_id: aggregate_id.into(),
            version,
            retry_count: 0,
            redelivered: false,
            from_dlq: false,
            replay: 0,
        }
    }
}

pub enum QueueMsg {
    Enqueue(QueueEntry),
    /// A binding to this queue was created; sent by the exchange before the
    /// first event it routes, so paging always knows every filter.
    Bound {
        exchange: String,
        filter: BindingFilter,
    },
    /// A binding was removed; it routed events up to `last_offset`.
    Unbound {
        exchange: String,
        binding_key: String,
        arguments: crate::core::value::HeaderMap,
        last_offset: u64,
    },
    /// Result of reading part of the backlog back from the log: the
    /// matching pointers in `[from, next)`, or an error (`gone` = the
    /// exchange no longer exists).
    Paged {
        exchange: String,
        replay: u16,
        from: u64,
        result: Result<(Vec<QueueEntry>, u64), bool>,
    },
    Replay {
        exchange: String,
        from: u64,
        to: u64,
        filter: BindingFilter,
    },
    /// Pointers a replay read, up to `next` (exclusive); `None` = it ended.
    ReplayBatch {
        exchange: String,
        id: ReplayId,
        entries: Vec<QueueEntry>,
        next: Option<u64>,
    },
    Consume {
        consumer_id: ConsumerId,
        spec: ConsumerSpec,
        reply: oneshot::Sender<Result<(), CoreError>>,
    },
    Cancel {
        consumer_id: ConsumerId,
        reply: oneshot::Sender<usize>,
    },
    ConsumerGone {
        consumer_id: ConsumerId,
        reply: Option<oneshot::Sender<usize>>,
    },
    Ack {
        token: LockToken,
    },
    Nack {
        token: LockToken,
        requeue: bool,
    },
    /// Hands back an undelivered delivery (without counting an attempt).
    Release {
        token: LockToken,
    },
    DeadLetterDone {
        exchange: String,
        offset: u64,
        ok: bool,
    },
    Redrive {
        aggregate_id: Option<String>,
        reply: oneshot::Sender<usize>,
    },
    Purge {
        reply: oneshot::Sender<u32>,
    },
    Stats {
        reply: oneshot::Sender<QueueStats>,
    },
    /// Deletes the queue: cancels consumers and stops the actor.
    Shutdown {
        reply: oneshot::Sender<u32>,
    },
    /// Read-only snapshot for the admin dashboard.
    Inspect {
        limit: usize,
        reply: oneshot::Sender<inspect::QueueInspection>,
    },
    /// Forced retention deleted events below `before` (drop their pointers).
    DropBelow {
        exchange: String,
        before: u64,
    },
    /// The exchange was deleted; answered once the queue recorded it.
    ExchangeDeleted {
        exchange: String,
        reply: oneshot::Sender<()>,
    },
    /// Oldest offset of an exchange still referenced (retention).
    OldestReferenced {
        exchange: String,
        reply: oneshot::Sender<Option<u64>>,
    },
    /// Pending pointers, paged (admin dashboard).
    Pending {
        aggregate: Option<String>,
        skip: usize,
        limit: usize,
        reply: oneshot::Sender<inspect::PendingPage>,
    },
    /// The broker lost the leadership of its Raft group: consumers are told
    /// (`ConsumerFenced`) and the actor stops; persisted state is untouched.
    Fence,
    /// Transactions: durable identity of in-flight deliveries (`None` =
    /// unknown or revoked token).
    Describe {
        tokens: Vec<LockToken>,
        reply: oneshot::Sender<Vec<Option<AckDesc>>>,
    },
    /// Transactions: acks by durable identity, answered once persisted.
    AckDescs {
        descs: Vec<AckDesc>,
        reply: oneshot::Sender<()>,
    },
}

pub type QueueSender = mpsc::UnboundedSender<QueueMsg>;

/// Global defaults applied when the queue does not declare the argument.
#[derive(Clone, Debug)]
pub struct QueueDefaults {
    pub max_retries: u32,
    pub ack_timeout_ms: u64,
    pub default_prefetch: u16,
    /// Pending pointers a queue keeps in RAM; the rest of the backlog is
    /// read back from the log as consumers drain it (0 = no limit).
    pub resident_limit: usize,
}

/// Default of `--queue-resident-limit`.
pub const DEFAULT_RESIDENT_LIMIT: usize = 100_000;

impl Default for QueueDefaults {
    fn default() -> Self {
        Self {
            max_retries: 5,
            ack_timeout_ms: 30_000,
            default_prefetch: 1000,
            resident_limit: DEFAULT_RESIDENT_LIMIT,
        }
    }
}

/// Validates and converts the queue's `x-*` arguments.
pub fn queue_config(def: &QueueDef, d: &QueueDefaults) -> Result<QueueConfig, CoreError> {
    let pf = |e: String| CoreError::PreconditionFailed(e);
    let a = &def.arguments;
    let dispatch_mode = match arg_string(a, "x-dispatch-mode").map_err(pf)?.as_deref() {
        None | Some("dynamic") => DispatchMode::Dynamic,
        Some("sticky") => DispatchMode::Sticky,
        Some(o) => return Err(pf(format!("x-dispatch-mode inválido: '{o}'"))),
    };
    let dlq_policy = match arg_string(a, "x-dlq-policy").map_err(pf)?.as_deref() {
        None => DlqPolicy::CascadeAggregate,
        Some(s) => DlqPolicy::parse(s).ok_or_else(|| {
            pf(format!(
                "x-dlq-policy inválido: '{s}' (use 'cascade-aggregate' ou 'message-only')"
            ))
        })?,
    };
    let max_retries = arg_u64(a, "x-max-retries")
        .map_err(pf)?
        .map(|v| v.clamp(1, u32::MAX as u64) as u32)
        .unwrap_or(d.max_retries);
    let ack_timeout_ms = arg_u64(a, "x-ack-timeout-ms")
        .map_err(pf)?
        .unwrap_or(d.ack_timeout_ms)
        .max(100);
    Ok(QueueConfig {
        name: def.name.clone(),
        dead_letter_exchange: arg_string(a, "x-dead-letter-exchange").map_err(pf)?,
        dead_letter_routing_key: arg_string(a, "x-dead-letter-routing-key").map_err(pf)?,
        max_retries,
        ack_timeout: Duration::from_millis(ack_timeout_ms),
        dlq_policy,
        default_prefetch: d.default_prefetch,
        dispatch_mode,
        resident_limit: d.resident_limit,
    })
}

/// Dependencies shared by every `QueueActor`.
#[derive(Clone)]
pub struct QueueRuntime {
    pub events: Arc<dyn EventLogStore>,
    pub state: Arc<dyn QueueStateStore>,
    pub tokens: FencingTokens,
    pub resolver: ExchangeResolver,
    pub sweeper_interval: Duration,
    pub replay_throttle: Arc<crate::storage::IoThrottle>,
}

pub struct SpawnedQueue {
    pub tx: QueueSender,
    pub metrics: Arc<QueueMetrics>,
}

pub type QueueReceiver = mpsc::UnboundedReceiver<QueueMsg>;

/// Creates the queue channel before the actor (lets exchanges and queues be
/// wired at boot without races).
pub fn channel() -> (QueueSender, QueueReceiver) {
    mpsc::unbounded_channel()
}

/// What the boot scan of the log found for a queue.
#[derive(Default)]
pub struct InitialBacklog {
    /// Pending pointers loaded into RAM (at most the resident limit).
    pub entries: Vec<QueueEntry>,
    /// Exchanges whose backlog continues in the log past what was loaded.
    pub paged_out: Vec<PagedOut>,
    /// Replays with their own progress, oldest first.
    pub replays: Vec<replay::ReplaySource>,
    /// Exchanges the queue has state of and that no longer exist.
    pub deleted: Vec<String>,
    /// Binding filters per exchange (paging reads the log through them).
    pub filters: HashMap<String, Vec<BindingFilter>>,
}

/// Part of an exchange's backlog left in the log: pending events in
/// `[from, until]`, `count` of them not yet acknowledged.
#[derive(Clone, Debug, PartialEq)]
pub struct PagedOut {
    pub exchange: String,
    /// Whose backlog it is (`QueueEntry::replay`).
    pub replay: u16,
    pub from: u64,
    pub until: u64,
    pub count: u64,
}

/// Starts the actor with the recovered state and the pending pointers
/// obtained by scanning the log.
pub fn spawn(
    cfg: QueueConfig,
    recovered: QueueRecoveredState,
    initial: InitialBacklog,
    rt: &QueueRuntime,
    (tx, rx): (QueueSender, QueueReceiver),
) -> SpawnedQueue {
    let metrics = Arc::new(QueueMetrics::default());
    let mut engine = QueueEngine::new(cfg.clone(), rt.tokens.clone(), recovered);
    for r in &initial.replays {
        engine.restore_replay(r.key.clone(), &r.exchange, r.to);
    }
    // The broker stopped before the queue heard of the deletion.
    for x in &initial.deleted {
        engine.forget_exchange(x);
    }
    for p in initial.paged_out {
        engine.restore_paged_out(p);
    }
    for e in initial.entries {
        engine.enqueue_internal(e);
    }
    engine.finish_recovery();
    let (dlq_tx, dlq_rx) = mpsc::unbounded_channel();
    tokio::spawn(dlq::run_worker(
        dlq_rx,
        rt.events.clone(),
        rt.resolver.clone(),
        tx.clone(),
    ));
    let actor = QueueActor {
        name: cfg.name.clone(),
        engine,
        state: rt.state.clone(),
        events: rt.events.clone(),
        dlq_tx,
        self_tx: tx.clone(),
        metrics: metrics.clone(),
        sweeper_interval: rt.sweeper_interval,
        replay_throttle: rt.replay_throttle.clone(),
        shutdown: None,
        leadership_lost: None,
        filters: initial.filters,
        replays: Arc::new(std::sync::RwLock::new(initial.replays)),
        purge_replies: Vec::new(),
    };
    tokio::spawn(actor.run(rx));
    SpawnedQueue { tx, metrics }
}

type PostAction = Box<dyn FnOnce() + Send>;

struct QueueActor {
    name: String,
    engine: QueueEngine,
    state: Arc<dyn QueueStateStore>,
    events: Arc<dyn EventLogStore>,
    dlq_tx: mpsc::UnboundedSender<DeadLetterJob>,
    self_tx: QueueSender,
    metrics: Arc<QueueMetrics>,
    sweeper_interval: Duration,
    replay_throttle: Arc<crate::storage::IoThrottle>,
    shutdown: Option<oneshot::Sender<u32>>,
    /// Set when the replicated store refused a write because another node
    /// leads the group now: the queue stops taking effect and waits for
    /// `QueueMsg::Fence` (see `persist`).
    leadership_lost: Option<Instant>,
    /// Binding filters per exchange, kept up to date by `Bound`/`Unbound`.
    filters: HashMap<String, Vec<BindingFilter>>,
    /// Replays with their own progress, in the engine's order.
    replays: replay::SharedReplays,
    /// `queue.purge` replies held until the purged part of the backlog that
    /// is still in the log has been acknowledged too.
    purge_replies: Vec<(oneshot::Sender<u32>, u32)>,
}

impl QueueActor {
    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<QueueMsg>) {
        let mut tick = tokio::time::interval(self.sweeper_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let mut post: Vec<PostAction> = Vec::new();
            let mut ticked = false;
            tokio::select! {
                m = rx.recv() => {
                    let Some(m) = m else { break };
                    self.handle(m, &mut post);
                    for _ in 1..MAX_MSGS_PER_TURN {
                        match rx.try_recv() {
                            Ok(m) => self.handle(m, &mut post),
                            Err(_) => break,
                        }
                    }
                }
                _ = tick.tick() => {
                    self.engine.on_tick(Instant::now());
                    ticked = true;
                    if self.leadership_lost.is_some_and(|since| since.elapsed() >= FENCE_GRACE) {
                        // The node lost the group but nothing fenced this
                        // broker: do not keep a queue that can neither persist
                        // nor step down.
                        tracing::error!(queue = %self.name, "leadership lost and no fence arrived; stopping the broker (fail-stop)");
                        std::process::exit(70);
                    }
                }
            }
            if self.serving() {
                self.engine.dispatch(Instant::now());
            }
            self.engine.maybe_checkpoint(ticked);
            self.flush(post).await;
            if self.serving() {
                self.page_backlog();
            }
            if !self.purge_replies.is_empty() && !self.engine.discarding() {
                // Their acknowledgements were persisted by the flush above.
                for (reply, n) in self.purge_replies.drain(..) {
                    let _ = reply.send(n);
                }
            }
            self.engine.publish_metrics(&self.metrics, ticked);
            if let Some(reply) = self.shutdown.take() {
                let _ = reply.send(self.engine.stats().messages_ready);
                break;
            }
        }
        tracing::debug!(queue = %self.name, "QueueActor encerrado");
    }

    fn handle(&mut self, msg: QueueMsg, post: &mut Vec<PostAction>) {
        let m = &self.metrics;
        match msg {
            QueueMsg::Enqueue(e) => {
                self.metrics.enqueued_total.fetch_add(1, Ordering::Relaxed);
                self.engine.enqueue(e)
            }
            QueueMsg::Bound { exchange, filter } => {
                self.filters.entry(exchange).or_default().push(filter);
            }
            QueueMsg::Unbound {
                exchange,
                binding_key,
                arguments,
                last_offset,
            } => {
                if let Some(list) = self.filters.get_mut(&exchange)
                    && let Some(f) = list.iter_mut().find(|f| {
                        f.end_offset == u64::MAX
                            && f.binding_key == binding_key
                            && f.arguments == arguments
                    })
                {
                    f.end_offset = last_offset;
                    self.engine.unbound(&exchange, f, last_offset);
                }
                self.prune_filters(&exchange);
            }
            QueueMsg::Paged {
                exchange,
                replay,
                from,
                result,
            } => {
                match result {
                    Ok((entries, next)) => self.engine.paged(&exchange, replay, from, entries, next),
                    Err(gone) => self.engine.page_failed(&exchange, replay, gone, Instant::now()),
                }
                self.prune_filters(&exchange);
            }
            QueueMsg::Replay {
                exchange,
                from,
                to,
                filter,
            } => {
                let binding = replay::binding_hash(&exchange, &filter.binding_key, &filter.arguments);
                let separate = self.engine.separate_replay(&exchange, from, to, binding);
                let replay = separate.as_ref().map_or(0, |s| s.0);
                if let Some((_, key)) = separate {
                    self.replays.write().unwrap().push(replay::ReplaySource {
                        key,
                        exchange: Arc::from(exchange.as_str()),
                        to,
                        filter: BindingFilter { end_offset: to, ..filter.clone() },
                    });
                }
                let id = self.engine.begin_replay(&exchange, from);
                tokio::spawn(replay_task(
                    self.replay_throttle.clone(),
                    self.events.clone(),
                    self.self_tx.clone(),
                    id,
                    exchange,
                    (from, to),
                    filter,
                    (self.replays.clone(), replay),
                ));
            }
            QueueMsg::ReplayBatch {
                exchange,
                id,
                entries,
                next,
            } => self.engine.replay_batch(&exchange, id, entries, next),
            QueueMsg::Consume {
                consumer_id,
                spec,
                reply,
            } => {
                let r = self.engine.add_consumer(consumer_id, spec);
                post.push(Box::new(move || {
                    let _ = reply.send(r);
                }));
            }
            QueueMsg::Cancel { consumer_id, reply } => {
                let n = self.engine.cancel(consumer_id);
                post.push(Box::new(move || {
                    let _ = reply.send(n);
                }));
            }
            QueueMsg::ConsumerGone { consumer_id, reply } => {
                let n = self.engine.consumer_gone(consumer_id);
                if let Some(reply) = reply {
                    post.push(Box::new(move || {
                        let _ = reply.send(n);
                    }));
                }
            }
            QueueMsg::Ack { token } => {
                if self.engine.ack(token) {
                    m.acked_total.fetch_add(1, Ordering::Relaxed);
                }
            }
            QueueMsg::Nack { token, requeue } => {
                self.engine.nack(token, requeue);
            }
            QueueMsg::Release { token } => self.engine.release(token),
            QueueMsg::DeadLetterDone {
                exchange,
                offset,
                ok,
            } => {
                if ok {
                    self.engine.dead_letter_copied(&exchange, offset);
                }
            }
            QueueMsg::Redrive {
                aggregate_id,
                reply,
            } => {
                let n = self.engine.redrive(aggregate_id.as_deref());
                post.push(Box::new(move || {
                    let _ = reply.send(n);
                }));
            }
            QueueMsg::Purge { reply } => {
                let n = self.engine.purge();
                if self.engine.discarding() {
                    self.purge_replies.push((reply, n));
                } else {
                    post.push(Box::new(move || {
                        let _ = reply.send(n);
                    }));
                }
            }
            QueueMsg::Stats { reply } => {
                let _ = reply.send(self.engine.stats());
            }
            QueueMsg::Shutdown { reply } => {
                for (sink, route, consumer_tag) in self.engine.consumer_sinks() {
                    let _ = sink.try_send(OutboundEvent::ConsumerCancelled {
                        route,
                        consumer_tag,
                    });
                }
                self.shutdown = Some(reply);
            }
            QueueMsg::DropBelow { exchange, before } => {
                let n = self.engine.drop_below(&exchange, before);
                if n > 0 {
                    tracing::warn!(queue = %self.name, %exchange, before, dropped = n, "forced retention: pointers to deleted events dropped");
                }
            }
            QueueMsg::ExchangeDeleted { exchange, reply } => {
                self.filters.remove(&exchange);
                for r in self.replays.write().unwrap().iter_mut().filter(|r| *r.exchange == *exchange) {
                    r.filter.end_offset = 0; // matches nothing of the next exchange
                }
                if self.engine.forget_exchange(&exchange) {
                    tracing::info!(queue = %self.name, %exchange, "exchange deleted: the queue's progress in it starts over");
                }
                post.push(Box::new(move || {
                    let _ = reply.send(());
                }));
            }
            QueueMsg::OldestReferenced { exchange, reply } => {
                let _ = reply.send(self.engine.oldest_referenced(&exchange));
            }
            QueueMsg::Inspect { limit, reply } => {
                let _ = reply.send(self.engine.inspect(limit));
            }
            QueueMsg::Pending {
                aggregate,
                skip,
                limit,
                reply,
            } => {
                let _ = reply.send(self.engine.pending(aggregate.as_deref(), skip, limit));
            }
            QueueMsg::Describe { tokens, reply } => {
                let _ = reply.send(tokens.iter().map(|t| self.engine.describe(*t)).collect());
            }
            QueueMsg::AckDescs { descs, reply } => {
                for d in &descs {
                    if self.engine.ack_desc(d) {
                        m.acked_total.fetch_add(1, Ordering::Relaxed);
                    }
                }
                // Post actions run after this turn's state is persisted.
                post.push(Box::new(move || {
                    let _ = reply.send(());
                }));
            }
            QueueMsg::Fence => {
                for (sink, route, consumer_tag) in self.engine.consumer_sinks() {
                    let _ = sink.try_send(OutboundEvent::ConsumerFenced {
                        route,
                        consumer_tag,
                    });
                }
                let (tx, _) = oneshot::channel();
                self.shutdown = Some(tx);
            }
        }
    }

    /// Starts a log read for each part of the backlog the engine wants back.
    fn page_backlog(&mut self) {
        for req in self.engine.page_requests(Instant::now()) {
            let filters = self.filters.get(&req.exchange).cloned().unwrap_or_default();
            tokio::spawn(page_task(
                self.events.clone(),
                self.self_tx.clone(),
                req,
                filters,
                self.replays.clone(),
            ));
        }
    }

    /// Filters of removed bindings are only needed while part of the
    /// exchange's backlog is still in the log.
    fn prune_filters(&mut self, exchange: &str) {
        if self.engine.is_paged_out(exchange) {
            return;
        }
        if let Some(list) = self.filters.get_mut(exchange) {
            list.retain(|f| f.end_offset == u64::MAX);
            if list.is_empty() {
                self.filters.remove(exchange);
            }
        }
    }

    /// Neither shutting down nor waiting for the fence after a leadership loss.
    fn serving(&self) -> bool {
        self.shutdown.is_none() && self.leadership_lost.is_none()
    }

    /// Makes `changes` durable before any external effect of the turn.
    /// Returns `false` once the group's leadership is lost: the caller then
    /// drops the turn's effects.
    async fn persist(&mut self, changes: Vec<QueueStateChange>) -> bool {
        if self.leadership_lost.is_some() {
            return false;
        }
        if changes.is_empty() {
            return true;
        }
        let mut attempt = 0;
        loop {
            match self.state.apply(&self.name, changes.clone()).await {
                Ok(()) => return true,
                Err(StorageError::NotLeader) => {
                    // Raft refused the write: another node leads the group
                    // now (a balancing move, an election). Retrying cannot
                    // succeed, and exiting would take down every other group
                    // this node serves. The new leader recovers the committed
                    // state and redelivers what these changes would have
                    // acked (at-least-once); this queue waits for the fence.
                    tracing::warn!(queue = %self.name, "leadership lost while persisting the queue state; waiting for the fence");
                    self.leadership_lost = Some(Instant::now());
                    return false;
                }
                Err(e) if attempt < 3 => {
                    attempt += 1;
                    tracing::error!(queue = %self.name, error = %e, attempt, "falha ao gravar queue_state.wal; repetindo");
                    tokio::time::sleep(Duration::from_millis(50 * attempt)).await;
                }
                Err(e) => {
                    // Fail-stop: diverging from memory without durability is worse
                    // than restarting and recovering from the WAL.
                    tracing::error!(queue = %self.name, error = %e, "queue_state.wal indisponível; encerrando o broker (fail-stop)");
                    std::process::exit(70);
                }
            }
        }
    }

    async fn flush(&mut self, post: Vec<PostAction>) {
        let mut post = Some(post);
        loop {
            let effects = self.engine.take_effects();
            if effects.is_empty() && post.is_none() {
                break;
            }
            let mut persists = Vec::new();
            let mut delivers = Vec::new();
            let mut jobs = Vec::new();
            for e in effects {
                match e {
                    Effect::Persist(c) => persists.push(c),
                    Effect::Deliver {
                        consumer,
                        sink,
                        delivery,
                    } => delivers.push((consumer, sink, delivery)),
                    Effect::DeadLetter(j) => jobs.push(j),
                }
            }
            if !self.persist(persists).await {
                // Nothing of this turn may take effect: no delivery, reply or
                // DLQ copy may rest on state that was not persisted. Dropped
                // replies fail their callers.
                return;
            }
            if let Some(post) = post.take() {
                for p in post {
                    p();
                }
            }
            let mut failed = false;
            for (consumer, sink, delivery) in delivers {
                let token = delivery.token;
                let redelivered = delivery.redelivered;
                match sink.try_send(OutboundEvent::Deliver(delivery)) {
                    Ok(()) => {
                        self.metrics.delivered_total.fetch_add(1, Ordering::Relaxed);
                        if redelivered {
                            self.metrics.redelivered_total.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        self.engine.delivery_failed(consumer, token, false);
                        failed = true;
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        self.engine.delivery_failed(consumer, token, true);
                        failed = true;
                    }
                }
            }
            for j in jobs {
                self.metrics
                    .dead_lettered_total
                    .fetch_add(1, Ordering::Relaxed);
                let _ = self.dlq_tx.send(j);
            }
            if failed && self.shutdown.is_none() {
                self.engine.dispatch(Instant::now());
            }
        }
    }
}

/// Reads the `[from, to]` history from the log and hands back to the queue
/// the pointers matching the binding (replay via `x-replay-from`).
#[allow(clippy::too_many_arguments)]
async fn replay_task(
    throttle: Arc<crate::storage::IoThrottle>,
    events: Arc<dyn EventLogStore>,
    back: QueueSender,
    id: ReplayId,
    exchange: String,
    (from, to): (u64, u64),
    filter: BindingFilter,
    (replays, replay): (replay::SharedReplays, u16),
) {
    let shared: Arc<str> = Arc::from(exchange.as_str());
    let mut cursor = from;
    let mut wait = REPLAY_RETRY_MIN;
    while cursor <= to {
        let page = match events.read_from(&exchange, cursor, REPLAY_PAGE).await {
            Ok(p) => {
                wait = REPLAY_RETRY_MIN;
                p
            }
            Err(crate::storage::traits::StorageError::DataLoss { from, to }) => {
                tracing::error!(%exchange, from, to, "lost log range skipped during replay");
                cursor = to + 1;
                continue;
            }
            Err(crate::storage::traits::StorageError::ExchangeNotFound(_)) => break,
            // Ending here would drop the rest of the history without a word.
            Err(e) => {
                tracing::error!(%exchange, cursor, error = %e, retry_in = ?wait, "replay read failed; retrying");
                tokio::select! {
                    _ = back.closed() => return, // queue deleted
                    _ = tokio::time::sleep(wait) => {}
                }
                wait = (wait * 2).min(REPLAY_RETRY_MAX);
                continue;
            }
        };
        if page.is_empty() {
            break;
        }
        throttle
            .consume(page.iter().map(|e| e.payload.len() as u64 + 64).sum())
            .await;
        let mut entries = Vec::new();
        for e in page {
            if e.global_offset > to {
                cursor = to + 1;
                break;
            }
            cursor = e.global_offset + 1;
            let (o, key, headers) = (e.global_offset, &e.routing_key, &e.properties.headers);
            // A newer replay may have taken over the event.
            if filter.matches(o, key, headers)
                && replay::owned_by(&replays.read().unwrap(), replay, &exchange, o, key, headers)
            {
                let mut entry = QueueEntry::for_event(&shared, o, e.aggregate_id.as_deref(), e.version);
                entry.replay = replay;
                entries.push(entry);
            }
        }
        if back
            .send(QueueMsg::ReplayBatch {
                exchange: exchange.clone(),
                id,
                entries,
                next: Some(cursor),
            })
            .is_err()
        {
            return;
        }
        tokio::task::yield_now().await;
    }
    let _ = back.send(QueueMsg::ReplayBatch {
        exchange,
        id,
        entries: vec![],
        next: None,
    });
}

/// Reads part of a queue's backlog back from the log: up to `want`
/// pointers matching the queue's bindings, from `from` to `until`.
async fn page_task(
    events: Arc<dyn EventLogStore>,
    back: QueueSender,
    req: PageRequest,
    filters: Vec<BindingFilter>,
    replays: replay::SharedReplays,
) {
    use crate::storage::traits::StorageError;
    let shared: Arc<str> = Arc::from(req.exchange.as_str());
    let mut cursor = req.from;
    let mut out = Vec::new();
    let result = 'read: loop {
        if cursor > req.until || out.len() >= req.want {
            break Ok(());
        }
        let page = match events.read_from(&req.exchange, cursor, REPLAY_PAGE).await {
            Ok(p) => p,
            Err(StorageError::DataLoss { from, to }) => {
                tracing::error!(exchange = %req.exchange, from, to, "lost log range skipped while paging a queue backlog");
                cursor = to + 1;
                continue;
            }
            Err(StorageError::ExchangeNotFound(_)) => break Err(true),
            // The next request starts here and reports the error.
            Err(_) if !out.is_empty() => break Ok(()),
            Err(e) => {
                tracing::error!(exchange = %req.exchange, cursor, error = %e, "failed to page a queue backlog from the log; retrying");
                break Err(false);
            }
        };
        if page.is_empty() {
            // Nothing left in the log (retention may have removed it).
            cursor = req.until + 1;
            break Ok(());
        }
        for e in page {
            if e.global_offset > req.until {
                cursor = req.until + 1;
                break 'read Ok(());
            }
            cursor = e.global_offset + 1;
            let (o, key, headers) = (e.global_offset, &e.routing_key, &e.properties.headers);
            // The binding of a replay may be gone by now: what it covers is
            // decided by the replay itself.
            if (req.replay != 0 || filters.iter().any(|f| f.matches(o, key, headers)))
                && replay::owned_by(&replays.read().unwrap(), req.replay, &req.exchange, o, key, headers)
            {
                let mut entry = QueueEntry::for_event(&shared, o, e.aggregate_id.as_deref(), e.version);
                entry.replay = req.replay;
                out.push(entry);
                if out.len() >= req.want {
                    break 'read Ok(());
                }
            }
        }
    };
    let _ = back.send(QueueMsg::Paged {
        exchange: req.exchange,
        replay: req.replay,
        from: req.from,
        result: result.map(|()| (out, cursor)),
    });
}

/// Global consumer id generator.
#[derive(Clone, Default)]
pub struct ConsumerIds(Arc<AtomicU64>);

impl ConsumerIds {
    pub fn next(&self) -> ConsumerId {
        self.0.fetch_add(1, Ordering::Relaxed) + 1
    }
}
