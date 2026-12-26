//! Pure state machine of the `QueueActor` (no I/O, deterministically
//! testable). Each operation accumulates [`Effect`]s; the actor persists all
//! `Persist` effects to the `QueueStateStore` (with `fsync`) **before**
//! executing deliveries and DLQ copies.
//!
//! Core guarantee: two consumers never process events of the same
//! `AggregateId` at the same time, and per-aggregate ordering is strict.
//!
//! # Paging
//!
//! At most `resident_limit` pending pointers stay in RAM. Past it, the
//! queue stops loading an exchange's events at some offset `from` and only
//! remembers the range (`LogBacklog`); as consumers drain the queue, the
//! actor reads that range back from the log ([`QueueEngine::page_requests`],
//! [`QueueEngine::paged`]). While an exchange has a range in the log, RAM
//! never holds its pointers at or past `from`, so per-aggregate order holds:
//! an aggregate's later events always have higher offsets.

use super::QueueEntry;
use std::sync::Arc;
use super::dlq::{DeadLetterJob, DeadLetterReason, DlqPolicy};
use super::in_flight::{FencingTokens, InFlightLock, InFlightTable};
use super::metrics::QueueMetrics;
use super::replay::{ReplayKey, UnboundKey, reserved};
use crate::exchange::router::BindingFilter;
use super::{is_lane_key, lane_key};
use super::sweeper::DeadlineHeap;
use crate::core::command::{ConsumerId, ConsumerSpec, Delivery, DeliverySink, LockToken};
use crate::core::error::CoreError;
use crate::storage::traits::{
    AggregateQueueState, DlqEntry, QueueRecoveredState, QueueStateChange,
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::time::Instant;

const CHECKPOINT_EVERY: usize = 1000;
/// Pointers read per page while acknowledging a purged range.
const DISCARD_PAGE: usize = 4096;
/// Wait before reading the log again after a failed page.
const PAGE_RETRY: Duration = Duration::from_secs(1);

#[derive(Clone, Debug)]
pub struct QueueConfig {
    pub name: String,
    pub dead_letter_exchange: Option<String>,
    pub dead_letter_routing_key: Option<String>,
    pub max_retries: u32,
    pub ack_timeout: Duration,
    pub dlq_policy: DlqPolicy,
    /// Limit used when the consumer declares `prefetch_count = 0`.
    pub default_prefetch: u16,
    pub dispatch_mode: DispatchMode,
    /// Pending pointers kept in RAM before the backlog is left in the log
    /// (0 = no limit).
    pub resident_limit: usize,
}

/// Pending events of one exchange left in the log: `[from, until]`.
#[derive(Debug)]
struct LogBacklog {
    /// First offset not loaded into RAM.
    from: u64,
    /// Highest offset that may still be pending in the log.
    until: u64,
    /// Unacknowledged events in the range (exact when counted at boot or
    /// while dropping live pointers; reset when the range is done).
    count: u64,
    /// A read of the range is in progress.
    paging: bool,
    retry_at: Option<Instant>,
    /// `queue.purge`: events up to this offset are acknowledged as they
    /// are read instead of delivered.
    discard_until: Option<u64>,
    /// A replay took over part of the range during the current read: its
    /// result is thrown away and read again.
    reread: bool,
}

impl LogBacklog {
    fn new(from: u64, until: u64, count: u64) -> Self {
        Self { from, until, count, paging: false, retry_at: None, discard_until: None, reread: false }
    }
}

/// Exchange of a progress name.
fn exchange_of<'a>(replays: &'a [Replay], restarted: &'a HashMap<String, Arc<str>>, progress: &'a str) -> &'a str {
    if let Some(r) = replays.iter().find(|r| *r.key == *progress) {
        return &r.exchange;
    }
    restarted.iter().find(|(_, k)| ***k == *progress).map_or(progress, |(x, _)| x)
}

/// A replay with its own progress (see [`super::replay`]).
struct Replay {
    /// Name of its progress.
    key: Arc<str>,
    exchange: Arc<str>,
    to: u64,
}

/// A read of a queue's backlog from the log (see [`QueueEngine::paged`]).
#[derive(Debug, PartialEq)]
pub struct PageRequest {
    pub exchange: String,
    /// Whose backlog it is (`QueueEntry::replay`).
    pub replay: u16,
    pub from: u64,
    pub until: u64,
    /// Matching pointers wanted.
    pub want: usize,
}

/// `x-dispatch-mode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DispatchMode {
    /// Per-event dynamic lock: the next event goes to any free consumer.
    Dynamic,
    /// Consistent-hash affinity per `AggregateId`.
    Sticky,
}

const RING_VNODES: u32 = 64;

/// Stable 64-bit FNV-1a hash (ring placement and partitioning must not depend
/// on process seeds).
pub fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    // splitmix64 finalizer: FNV alone has weak avalanche on short, similar
    // keys, which would cluster ring points.
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

pub enum Effect {
    Persist(QueueStateChange),
    Deliver {
        consumer: ConsumerId,
        sink: DeliverySink,
        delivery: Delivery,
    },
    DeadLetter(DeadLetterJob),
}

struct ConsumerState {
    id: ConsumerId,
    spec: ConsumerSpec,
    in_flight: usize,
    /// `false` after `Basic.Cancel`: leaves the rotation but drains its ACKs.
    active: bool,
    /// Outbound channel full: paused until the next tick.
    blocked: bool,
}

pub type ReplayId = u64;

/// Replays of one exchange still reading the log.
#[derive(Default)]
struct Replays {
    /// Next offset each replay has to read.
    next: HashMap<ReplayId, u64>,
    /// Live events held until every replay ends.
    held: Vec<QueueEntry>,
    /// Forced retention deleted the events below this offset: a page read
    /// before that may still bring them.
    gone_below: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueueStats {
    pub messages_ready: u32,
    pub consumers: u32,
}

pub struct QueueEngine {
    cfg: QueueConfig,
    tokens: FencingTokens,
    // Keys share the entries' `Arc<str>` names: one allocation per aggregate
    // and per exchange, not one per index (see `QueueEntry`).
    subqueues: HashMap<Arc<str>, VecDeque<QueueEntry>>,
    total_entries: usize,
    ready: VecDeque<Arc<str>>,
    in_ready: HashSet<Arc<str>>,
    in_flight: InFlightTable,
    deadlines: DeadlineHeap,
    states: HashMap<String, AggregateQueueState>,
    /// New events parked during `DrainingDLQ`.
    parked: HashMap<Arc<str>, VecDeque<QueueEntry>>,
    parked_total: usize,
    dlq_entries: HashMap<String, Vec<DlqEntry>>,
    ack_cursors: HashMap<(String, String), u64>,
    retries: HashMap<(String, u64), u32>,
    known: HashSet<(Arc<str>, u64)>,
    consumers: Vec<ConsumerState>,
    rr: usize,
    replaying: HashMap<String, Replays>,
    last_replay: ReplayId,
    checkpoints: HashMap<String, u64>,
    ring: Vec<(u64, ConsumerId)>,
    ring_dirty: bool,
    high_seen: HashMap<Arc<str>, u64>,
    /// Replays with their own progress (`QueueEntry::replay` - 1).
    replays: Vec<Replay>,
    /// Name of the normal progress in the exchanges that were deleted since
    /// the queue exists (the others: their own name).
    restarted: HashMap<String, Arc<str>>,
    /// Aggregates that may hold an event ahead of an older one of the same
    /// progress: acknowledging it must not cover the older one.
    unordered: HashSet<Arc<str>>,
    /// Some acknowledgement was recorded for a single event (see
    /// [`Self::acknowledge`]).
    has_singles: bool,
    /// Backlogs that continue in the log (see "Paging"), by the name of
    /// their progress: the exchange, or a replay's key.
    in_log: HashMap<Arc<str>, LogBacklog>,
    changes_since_checkpoint: usize,
    effects: Vec<Effect>,
}

impl QueueEngine {
    pub fn new(cfg: QueueConfig, tokens: FencingTokens, mut recovered: QueueRecoveredState) -> Self {
        recovered.prune_below_checkpoints();
        let restarted = ReplayKey::restarts(recovered.checkpoints.keys())
            .into_iter()
            .map(|(x, k)| (x, Arc::from(k.to_string())))
            .collect();
        let has_singles = recovered.ack_cursors.keys().any(|(_, agg)| is_lane_key(agg));
        Self {
            cfg,
            tokens,
            subqueues: HashMap::new(),
            total_entries: 0,
            ready: VecDeque::new(),
            in_ready: HashSet::new(),
            in_flight: InFlightTable::default(),
            deadlines: DeadlineHeap::default(),
            states: recovered.aggregate_states,
            parked: HashMap::new(),
            parked_total: 0,
            dlq_entries: recovered.dlq_entries,
            ack_cursors: recovered.ack_cursors,
            retries: recovered.retries,
            known: HashSet::new(),
            consumers: Vec::new(),
            rr: 0,
            replaying: HashMap::new(),
            last_replay: 0,
            checkpoints: recovered.checkpoints,
            ring: Vec::new(),
            ring_dirty: true,
            high_seen: HashMap::new(),
            replays: Vec::new(),
            restarted,
            unordered: HashSet::new(),
            has_singles,
            in_log: HashMap::new(),
            changes_since_checkpoint: 0,
            effects: Vec::new(),
        }
    }

    pub fn config(&self) -> &QueueConfig {
        &self.cfg
    }

    pub fn take_effects(&mut self) -> Vec<Effect> {
        std::mem::take(&mut self.effects)
    }

    fn persist(&mut self, c: QueueStateChange) {
        self.effects.push(Effect::Persist(c));
    }

    fn state_of(&self, agg: &str) -> AggregateQueueState {
        self.states
            .get(agg)
            .copied()
            .unwrap_or(AggregateQueueState::Active)
    }

    fn set_state(&mut self, agg: &str, state: AggregateQueueState) {
        if self.state_of(agg) == state {
            return;
        }
        if state == AggregateQueueState::Active {
            self.states.remove(agg);
        } else {
            self.states.insert(agg.to_string(), state);
        }
        self.persist(QueueStateChange::AggregateState {
            aggregate_id: agg.to_string(),
            state,
        });
    }

    fn cursor(&self, exchange: &str, agg: &str) -> u64 {
        self.ack_cursors
            .get(&(exchange.to_string(), agg.to_string()))
            .copied()
            .unwrap_or(0)
    }

    fn advance_cursor(&mut self, exchange: &str, agg: &str, offset: u64) {
        let c = self
            .ack_cursors
            .entry((exchange.to_string(), agg.to_string()))
            .or_insert(0);
        *c = (*c).max(offset);
        self.persist(QueueStateChange::Ack {
            exchange: exchange.to_string(),
            aggregate_id: agg.to_string(),
            offset,
        });
        self.changes_since_checkpoint += 1;
    }

    /// Name under which the progress of the entry's source is kept.
    fn progress_of(&self, entry: &QueueEntry) -> Arc<str> {
        match entry.replay {
            0 => self.normal_progress(&entry.exchange),
            r => self.replays[r as usize - 1].key.clone(),
        }
    }

    fn normal_progress(&self, exchange: &Arc<str>) -> Arc<str> {
        self.restarted.get(&**exchange).unwrap_or(exchange).clone()
    }

    /// Exchange of a progress name.
    fn exchange_of<'a>(&'a self, progress: &'a str) -> &'a str {
        exchange_of(&self.replays, &self.restarted, progress)
    }

    /// The event is done with (it already left the queue). The cursor covers
    /// every older event of the aggregate: while one of them is still
    /// pending, the event is recorded by itself instead, as if it were an
    /// aggregate of its own.
    fn acknowledge(&mut self, entry: &QueueEntry) {
        let retry = (entry.exchange.to_string(), entry.offset);
        // `Ack` clears the count, but not that of a replay (another name)
        // nor of a redrive (no `Ack`).
        if self.retries.remove(&retry).is_some() && (entry.replay != 0 || entry.from_dlq) {
            self.persist(QueueStateChange::Retry { exchange: retry.0, offset: retry.1, count: 0 });
        }
        if entry.from_dlq {
            // Recorded when it was dead-lettered. The aggregate may have
            // older events pending since.
            self.changes_since_checkpoint += 1;
            return;
        }
        let progress = self.progress_of(entry);
        if self.unordered.contains(&entry.aggregate_id) && self.older_pending(&progress, entry) {
            self.acknowledge_single(&progress, &entry.exchange, entry.offset);
        } else {
            self.advance_cursor(&progress, &entry.aggregate_id, entry.offset);
        }
    }

    fn acknowledge_single(&mut self, progress: &str, exchange: &str, offset: u64) {
        self.has_singles = true;
        self.advance_cursor(progress, &lane_key(exchange, offset), offset);
    }

    /// Whether the aggregate may have older events of the same progress.
    fn older_pending(&self, progress: &str, entry: &QueueEntry) -> bool {
        let agg = &entry.aggregate_id;
        self.in_log.get(progress).is_some_and(|b| b.from < entry.offset)
            || self.subqueues.get(agg).into_iter().chain(self.parked.get(agg)).flatten().any(|e| {
                e.replay == entry.replay && !e.from_dlq && e.offset < entry.offset && *e.exchange == *entry.exchange
            })
    }

    /// Whether the event was acknowledged in the progress of its source.
    fn is_acknowledged(&self, entry: &QueueEntry) -> bool {
        let progress = self.progress_of(entry);
        entry.offset <= self.cursor(&progress, &entry.aggregate_id)
            || (self.has_singles && entry.offset <= self.cursor(&progress, &lane_key(&entry.exchange, entry.offset)))
    }

    /// Whether the event is already queued. One that a replay brings then
    /// moves to that replay's progress, which covers it from now on.
    fn already_queued(&mut self, entry: &QueueEntry) -> bool {
        if !self.known.contains(&(entry.exchange.clone(), entry.offset)) {
            return false;
        }
        if entry.replay != 0 {
            let agg = &entry.aggregate_id;
            let queued = self
                .subqueues
                .get_mut(agg)
                .into_iter()
                .chain(self.parked.get_mut(agg))
                .flatten()
                .find(|e| e.offset == entry.offset && *e.exchange == *entry.exchange);
            match queued {
                Some(e) if e.from_dlq => {
                    // The redrive delivers it, and the DLQ keeps it until then.
                    let progress = self.progress_of(entry);
                    self.acknowledge_single(&progress, &entry.exchange, entry.offset);
                }
                Some(e) => {
                    e.replay = entry.replay;
                    self.unordered.insert(agg.clone());
                }
                None => {}
            }
        }
        true
    }

    fn mark_ready(&mut self, agg: &str) {
        if self.in_ready.contains(agg) || self.in_flight.contains(agg) {
            return;
        }
        if let Some((key, q)) = self.subqueues.get_key_value(agg)
            && !q.is_empty()
        {
            let key = key.clone();
            self.in_ready.insert(key.clone());
            self.ready.push_back(key);
        }
    }

    fn drop_empty(&mut self, agg: &str) {
        if self.subqueues.get(agg).is_some_and(|q| q.is_empty()) {
            self.subqueues.remove(agg);
            if !self.unordered.is_empty() && !self.parked.contains_key(agg) {
                self.unordered.remove(agg);
            }
        }
    }

    // ------------------------------------------------------------------
    // Event intake
    // ------------------------------------------------------------------

    /// Pointer coming live from the exchange.
    pub fn enqueue(&mut self, entry: QueueEntry) {
        if self.is_paged_out(&entry.exchange) {
            self.leave_in_log(entry);
            return;
        }
        let full = self.is_full();
        if let Some(r) = self.replaying.get_mut(&*entry.exchange) {
            if full {
                self.leave_in_log(entry);
            } else {
                r.held.push(entry);
            }
            return;
        }
        self.enqueue_internal(entry);
    }

    /// Replay/recovery pointer (bypasses the replay buffer).
    pub fn enqueue_internal(&mut self, entry: QueueEntry) {
        if self.cfg.resident_limit > 0 {
            let full = self.is_full();
            let progress = self.progress_of(&entry);
            if let Some(b) = self.in_log.get(&progress) {
                if entry.offset >= b.from || full {
                    // A replay can bring offsets below `from`: the range
                    // grows down so RAM keeps holding only lower offsets.
                    self.leave_in_log(entry);
                    return;
                }
            } else if full || (entry.replay == 0 && self.is_paged_out(&entry.exchange)) {
                self.leave_in_log(entry);
                return;
            }
        }
        self.admit(entry);
    }

    /// Pending pointers held in RAM (ready, in flight, parked, or held
    /// during a replay).
    fn resident(&self) -> usize {
        self.total_entries
            + self.parked_total
            + self.replaying.values().map(|r| r.held.len()).sum::<usize>()
    }

    fn is_full(&self) -> bool {
        self.cfg.resident_limit > 0 && self.resident() >= self.cfg.resident_limit
    }

    /// Leaves the pointer in the log: it will be read back by paging.
    fn leave_in_log(&mut self, entry: QueueEntry) {
        let progress = self.progress_of(&entry);
        if let Some(b) = self.in_log.get_mut(&progress) {
            b.from = b.from.min(entry.offset);
        }
        let hs = self.high_seen.entry(entry.exchange.clone()).or_insert(0);
        *hs = (*hs).max(entry.offset);
        if self.is_acknowledged(&entry) || self.already_queued(&entry) {
            return;
        }
        if !self.in_log.contains_key(&progress) {
            // Debug: a queue hovering at the limit starts a range per refill.
            tracing::debug!(
                queue = %self.cfg.name,
                exchange = %entry.exchange,
                from = entry.offset,
                resident_limit = self.cfg.resident_limit,
                "queue backlog past the resident limit: the rest stays in the log"
            );
        }
        let b = self.in_log.entry(progress).or_insert(LogBacklog::new(entry.offset, entry.offset, 0));
        b.until = b.until.max(entry.offset);
        b.count += 1;
    }

    /// Boot: part of the backlog the log scan did not load.
    pub fn restore_paged_out(&mut self, p: super::PagedOut) {
        let exchange: Arc<str> = Arc::from(p.exchange.as_str());
        let hs = self.high_seen.entry(exchange.clone()).or_insert(0);
        *hs = (*hs).max(p.until);
        let progress = match p.replay {
            0 => self.normal_progress(&exchange),
            r => self.replays[r as usize - 1].key.clone(),
        };
        self.in_log.insert(progress, LogBacklog::new(p.from, p.until, p.count));
    }

    /// Whether part of this exchange's backlog is still in the log.
    pub fn is_paged_out(&self, exchange: &str) -> bool {
        !self.in_log.is_empty()
            && (self.in_log.contains_key(self.restarted.get(exchange).map_or(exchange, |k| &**k))
                || self.replay_paged_out(exchange))
    }

    fn waits_for_replay(&self, progress: &str) -> bool {
        !self.replays.iter().any(|r| *r.key == *progress) && self.replay_paged_out(self.exchange_of(progress))
    }

    fn replay_paged_out(&self, exchange: &str) -> bool {
        !self.in_log.is_empty()
            && self.replays.iter().any(|r| *r.exchange == *exchange && self.in_log.contains_key(&r.key))
    }

    /// A purge is still acknowledging events it has to read from the log.
    pub fn discarding(&self) -> bool {
        self.in_log.values().any(|b| b.discard_until.is_some())
    }

    fn paged_out_count(&self) -> u64 {
        self.in_log.values().map(|b| b.count).sum()
    }

    /// Log reads to start now: when RAM falls below half the limit (or a
    /// purge is pending), for every range not already being read.
    pub fn page_requests(&mut self, now: Instant) -> Vec<PageRequest> {
        if self.in_log.is_empty() {
            return Vec::new();
        }
        let limit = self.cfg.resident_limit;
        let resident = self.resident();
        let refill = limit == 0 || resident <= limit / 2;
        let eligible: Vec<Arc<str>> = self
            .in_log
            .iter()
            .filter(|(_, b)| !b.paging && b.retry_at.is_none_or(|t| t <= now))
            // What a replay left in the log goes first: it is older.
            .filter(|(x, b)| b.discard_until.is_some() || (refill && !self.waits_for_replay(x)))
            .map(|(x, _)| x.clone())
            .collect();
        if eligible.is_empty() {
            return Vec::new();
        }
        let room = if limit == 0 { DISCARD_PAGE } else { limit.saturating_sub(resident) };
        let share = (room / eligible.len()).max(1);
        let mut out = Vec::new();
        for progress in eligible {
            let replay = self.replays.iter().position(|r| r.key == progress).map_or(0, |i| i as u16 + 1);
            let exchange = self.exchange_of(&progress).to_string();
            let b = self.in_log.get_mut(&progress).unwrap();
            let want = if b.discard_until.is_some() { share.max(DISCARD_PAGE) } else { share };
            b.paging = true;
            b.retry_at = None;
            out.push(PageRequest {
                exchange,
                replay,
                from: b.from,
                until: b.until,
                want,
            });
        }
        out
    }

    /// Pointers read back from the log: every match in `[from, next)`.
    /// Ignored when the range changed while it was being read (a replay
    /// lowered `from`, retention cut it): it is read again.
    pub fn paged(&mut self, exchange: &str, replay: u16, from: u64, entries: Vec<QueueEntry>, next: u64) {
        let progress = self.progress_name(exchange, replay);
        let Some(b) = self.in_log.get_mut(&progress) else {
            return;
        };
        if !std::mem::take(&mut b.paging) {
            return; // read for an exchange that was deleted
        }
        if std::mem::take(&mut b.reread) || b.from != from {
            return;
        }
        let discard = b.discard_until;
        b.from = next;
        if discard.is_some_and(|d| next > d) {
            b.discard_until = None;
        }
        if b.from > b.until {
            self.in_log.remove(&progress);
        }
        let mut kept = 0u64;
        for e in entries {
            if self.is_acknowledged(&e) || self.already_queued(&e) {
                continue;
            }
            if discard.is_some_and(|d| e.offset <= d) {
                self.discard_entry(e);
            } else {
                kept += 1;
                self.admit(e);
            }
        }
        if let Some(b) = self.in_log.get_mut(&progress) {
            b.count = b.count.saturating_sub(kept);
        }
    }

    fn progress_name(&self, exchange: &str, replay: u16) -> Arc<str> {
        match replay {
            0 => self.normal_progress(&Arc::from(exchange)),
            r => self.replays[r as usize - 1].key.clone(),
        }
    }

    /// The read failed: retried after [`PAGE_RETRY`]; when the exchange no
    /// longer exists its events are gone and the range is dropped.
    pub fn page_failed(&mut self, exchange: &str, replay: u16, gone: bool, now: Instant) {
        let progress = self.progress_name(exchange, replay);
        if gone {
            self.in_log.remove(&progress);
        } else if let Some(b) = self.in_log.get_mut(&progress) {
            b.paging = false;
            b.reread = false;
            b.retry_at = Some(now + PAGE_RETRY);
        }
    }

    /// Purged event read from the log: acknowledged without delivery.
    /// Quarantined aggregates keep their rule (new events go to the DLQ).
    fn discard_entry(&mut self, entry: QueueEntry) {
        if self.state_of(&entry.aggregate_id) == AggregateQueueState::Quarantined {
            self.admit(entry);
        } else {
            self.acknowledge(&entry);
        }
    }

    /// Puts the pointer in its sub-queue (or parks / dead-letters it,
    /// depending on the aggregate's state).
    fn admit(&mut self, mut entry: QueueEntry) {
        let hs = self.high_seen.entry(entry.exchange.clone()).or_insert(0);
        *hs = (*hs).max(entry.offset);
        if self.is_acknowledged(&entry) || self.already_queued(&entry) {
            return;
        }
        let key = (entry.exchange.clone(), entry.offset);
        if !self.retries.is_empty()
            && let Some(&c) = self.retries.get(&(entry.exchange.to_string(), entry.offset))
        {
            entry.retry_count = c;
            entry.redelivered = c > 0;
        }
        let agg = entry.aggregate_id.clone();
        match self.state_of(&agg) {
            AggregateQueueState::Quarantined => {
                self.dead_letter_entry(entry, DeadLetterReason::PrecedingEventDeadLettered);
            }
            AggregateQueueState::DrainingDLQ => {
                self.known.insert(key);
                self.parked.entry(agg).or_default().push_back(entry);
                self.parked_total += 1;
            }
            AggregateQueueState::Active => {
                self.known.insert(key);
                // Most aggregates have one pending event: start the
                // sub-queue at capacity 1 instead of VecDeque's default 4.
                self.subqueues
                    .entry(agg.clone())
                    .or_insert_with(|| VecDeque::with_capacity(1))
                    .push_back(entry);
                self.total_entries += 1;
                self.mark_ready(&agg);
            }
        }
    }

    /// Gives a replay of `[from, to]` its own progress (see
    /// [`super::replay`]), or `None` if it can use the normal one: the queue
    /// has no progress in the exchange yet. Called before `begin_replay`.
    pub fn separate_replay(&mut self, exchange: &str, from: u64, to: u64, binding: u64) -> Option<(u16, Arc<str>)> {
        let used = self.checkpoints.contains_key(exchange)
            || self.high_seen.contains_key(exchange)
            || self.replaying.contains_key(exchange)
            || self.is_paged_out(exchange)
            || self.restarted.contains_key(exchange)
            || self.ack_cursors.keys().any(|(x, _)| x == exchange);
        if !used || self.replays.len() >= u16::MAX as usize {
            return None;
        }
        let id = self.next_key_id();
        let key = ReplayKey { id, from, to, binding, exchange: exchange.to_string() }.to_string();
        // Its existence is what tells the next boot about the replay.
        self.checkpoints.insert(key.clone(), from);
        self.persist(QueueStateChange::Checkpoint { exchange: key.clone(), offset: from });
        self.changes_since_checkpoint += 1;
        for (progress, b) in self.in_log.iter_mut() {
            b.reread |= b.paging && exchange_of(&self.replays, &self.restarted, progress) == exchange;
        }
        let key: Arc<str> = Arc::from(key);
        Some((self.restore_replay(key.clone(), exchange, to), key))
    }

    fn next_key_id(&self) -> u64 {
        self.checkpoints.keys().filter_map(|k| reserved(k)).map(|(id, _)| id).max().unwrap_or(0) + 1
    }

    /// A binding was removed; `to` is the last event it routed. Recorded if
    /// the queue still has something of the exchange, for the next boot.
    pub fn unbound(&mut self, exchange: &str, filter: &BindingFilter, to: u64) {
        if filter.start_offset > to || self.oldest_referenced(exchange).is_none() {
            return;
        }
        let key = UnboundKey {
            id: self.next_key_id(),
            from: filter.start_offset,
            to,
            binding_key: filter.binding_key.clone(),
            arguments: filter.arguments.clone(),
            exchange: exchange.to_string(),
        };
        let Some(name) = key.name() else {
            tracing::warn!(queue = %self.cfg.name, %exchange, "the arguments of the removed binding are too large to record: what it routed and is still pending will not survive a restart");
            return;
        };
        self.checkpoints.insert(name.clone(), 1);
        self.persist(QueueStateChange::Checkpoint { exchange: name, offset: 1 });
        self.changes_since_checkpoint += 1;
    }

    /// The exchange was deleted, and its events with it: drops what the queue
    /// has from it, and starts its progress over for the next exchange of
    /// that name. `false` = the queue had nothing of it.
    pub fn forget_exchange(&mut self, exchange: &str) -> bool {
        let progress = self.normal_progress(&Arc::from(exchange));
        let started = match self.checkpoints.get(&*progress) {
            Some(cp) => *cp > 1 || !self.restarted.contains_key(exchange),
            None => false,
        };
        // Replays and removed bindings since then.
        let restart = ReplayKey::parse(&progress).map_or(0, |k| k.id);
        let replayed =
            self.checkpoints.keys().filter_map(|k| reserved(k)).any(|(id, x)| x == exchange && id > restart);
        let traces = started
            || replayed
            || self.high_seen.contains_key(exchange)
            || self.replaying.contains_key(exchange)
            || self.is_paged_out(exchange)
            || self.ack_cursors.keys().any(|(x, _)| **x == *progress)
            || self.retries.keys().any(|(x, _)| x == exchange)
            || self.dlq_entries.values().flatten().any(|e| e.exchange == exchange);
        if !traces {
            return false;
        }
        self.drop_below(exchange, u64::MAX);
        // Deliveries still out: their acks must not count for the next one.
        let out: Vec<LockToken> =
            self.in_flight.iter().filter(|(_, l)| *l.exchange == *exchange).map(|(_, l)| l.token).collect();
        for token in out {
            self.release(token);
        }
        let retried: Vec<_> = self.retries.keys().filter(|(x, _)| x == exchange).cloned().collect();
        for (x, offset) in retried {
            self.retries.remove(&(x.clone(), offset));
            self.persist(QueueStateChange::Retry { exchange: x, offset, count: 0 });
        }
        self.high_seen.remove(exchange);
        self.replaying.remove(exchange);
        for r in self.replays.iter_mut().filter(|r| *r.exchange == *exchange) {
            r.to = 0; // over: keeps its position in the list
        }
        let key = ReplayKey::restart(self.next_key_id(), exchange).to_string();
        self.checkpoints.insert(key.clone(), 1);
        self.persist(QueueStateChange::Checkpoint { exchange: key.clone(), offset: 1 });
        self.changes_since_checkpoint += 1;
        self.restarted.insert(exchange.to_string(), Arc::from(key));
        true
    }

    /// Adds a replay that has its own progress; returns what its entries
    /// carry in `QueueEntry::replay`.
    pub fn restore_replay(&mut self, key: Arc<str>, exchange: &str, to: u64) -> u16 {
        self.replays.push(Replay { key, exchange: Arc::from(exchange), to });
        self.replays.len() as u16
    }

    /// A replay will read `exchange` from offset `from`.
    pub fn begin_replay(&mut self, exchange: &str, from: u64) -> ReplayId {
        self.last_replay += 1;
        self.replaying
            .entry(exchange.to_string())
            .or_default()
            .next
            .insert(self.last_replay, from);
        self.last_replay
    }

    /// What a replay read up to `next` (exclusive); `None` = it ended.
    pub fn replay_batch(&mut self, exchange: &str, id: ReplayId, entries: Vec<QueueEntry>, next: Option<u64>) {
        let Some(gone_below) = self.replaying.get(exchange).filter(|r| r.next.contains_key(&id)).map(|r| r.gone_below)
        else {
            return; // its exchange was deleted
        };
        for e in entries.into_iter().filter(|e| e.offset >= gone_below) {
            self.enqueue_internal(e);
        }
        let Some(r) = self.replaying.get_mut(exchange) else {
            return;
        };
        match next {
            Some(next) => {
                r.next.insert(id, next);
            }
            None => {
                r.next.remove(&id);
            }
        }
        if r.next.is_empty() {
            for e in self.replaying.remove(exchange).unwrap().held {
                self.enqueue_internal(e);
            }
        }
    }

    /// After the initial load at boot: re-injects in-progress redrives and
    /// re-sends DLX copies that were not confirmed before the crash.
    pub fn finish_recovery(&mut self) {
        let draining: Vec<String> = self
            .states
            .iter()
            .filter(|(_, s)| **s == AggregateQueueState::DrainingDLQ)
            .map(|(a, _)| a.clone())
            .collect();
        for agg in draining {
            if self.inject_dlq_entries(&agg) == 0 {
                // Nothing left to redrive (purged, or deleted by retention):
                // earlier versions left the aggregate in this state.
                self.after_head_resolved(&agg);
            }
        }
        if let Some(dlx) = self.cfg.dead_letter_exchange.clone() {
            let pending: Vec<(String, DlqEntry)> = self
                .dlq_entries
                .iter()
                .flat_map(|(a, l)| {
                    l.iter()
                        .filter(|e| !e.copied)
                        .map(move |e| (a.clone(), e.clone()))
                })
                .collect();
            for (agg, e) in pending {
                self.effects.push(Effect::DeadLetter(DeadLetterJob {
                    queue: self.cfg.name.clone(),
                    exchange: e.exchange,
                    offset: e.offset,
                    aggregate_id: agg,
                    version: e.version,
                    reason: e.reason,
                    retry_count: e.retry_count,
                    dead_letter_exchange: dlx.clone(),
                    dead_letter_routing_key: self.cfg.dead_letter_routing_key.clone(),
                }));
            }
        }
    }

    // ------------------------------------------------------------------
    // Consumers
    // ------------------------------------------------------------------

    pub fn add_consumer(&mut self, id: ConsumerId, spec: ConsumerSpec) -> Result<(), CoreError> {
        if spec.no_ack {
            return Err(CoreError::NoAckNotAllowed);
        }
        let active: Vec<&ConsumerState> = self.consumers.iter().filter(|c| c.active).collect();
        if active.iter().any(|c| c.spec.exclusive) {
            return Err(CoreError::AccessRefused(format!(
                "a fila '{}' possui um consumidor exclusivo",
                self.cfg.name
            )));
        }
        if spec.exclusive && !active.is_empty() {
            return Err(CoreError::AccessRefused(format!(
                "a fila '{}' já possui consumidores; consumo exclusivo negado",
                self.cfg.name
            )));
        }
        self.ring_dirty = true;
        self.consumers.push(ConsumerState {
            id,
            spec,
            in_flight: 0,
            active: true,
            blocked: false,
        });
        Ok(())
    }

    fn consumer_mut(&mut self, id: ConsumerId) -> Option<&mut ConsumerState> {
        self.consumers.iter_mut().find(|c| c.id == id)
    }

    fn release_consumer_slot(&mut self, id: ConsumerId) {
        if let Some(c) = self.consumer_mut(id) {
            c.in_flight = c.in_flight.saturating_sub(1);
        }
        // Cancelled consumer with no locks left: can be dropped.
        self.consumers.retain(|c| c.active || c.in_flight > 0);
    }

    /// Consumers to notify with `ConsumerCancelled` when the queue is deleted.
    pub fn consumer_sinks(&self) -> Vec<(DeliverySink, u64, String)> {
        self.consumers
            .iter()
            .filter(|c| c.active)
            .map(|c| {
                (
                    c.spec.sink.clone(),
                    c.spec.route,
                    c.spec.consumer_tag.clone(),
                )
            })
            .collect()
    }

    pub fn active_consumers(&self) -> usize {
        self.consumers.iter().filter(|c| c.active).count()
    }

    /// `Basic.Cancel`: stops new deliveries; in-flight locks remain valid
    /// until ACKed (KEDA graceful shutdown).
    pub fn cancel(&mut self, id: ConsumerId) -> usize {
        self.ring_dirty = true;
        if let Some(c) = self.consumer_mut(id) {
            c.active = false;
        }
        self.consumers.retain(|c| c.active || c.in_flight > 0);
        self.active_consumers()
    }

    /// Channel/connection closed (including drops detected by heartbeat):
    /// immediately revokes the locks and increments `retry_count`.
    pub fn consumer_gone(&mut self, id: ConsumerId) -> usize {
        self.ring_dirty = true;
        for token in self.in_flight.tokens_of(id) {
            if let Some((agg, lock)) = self.in_flight.remove_by_token(token)
                && !self.drop_if_gone(&agg, &lock)
            {
                self.retry_head(&agg, DeadLetterReason::MaxRetriesExceeded);
            }
        }
        self.consumers.retain(|c| c.id != id);
        self.active_consumers()
    }

    fn pick_consumer(&mut self) -> Option<usize> {
        let n = self.consumers.len();
        let default_prefetch = self.cfg.default_prefetch.max(1) as usize;
        for i in 0..n {
            let idx = (self.rr + i) % n;
            let c = &self.consumers[idx];
            let limit = if c.spec.prefetch == 0 {
                default_prefetch
            } else {
                c.spec.prefetch as usize
            };
            if c.active && !c.blocked && c.in_flight < limit {
                self.rr = idx + 1;
                return Some(idx);
            }
        }
        None
    }

    /// `dynamic` dispatch: the next event of a free aggregate goes to any
    /// consumer with capacity (prefetch = distinct aggregates).
    pub fn dispatch(&mut self, now: Instant) {
        match self.cfg.dispatch_mode {
            DispatchMode::Dynamic => self.dispatch_dynamic(now),
            DispatchMode::Sticky => self.dispatch_sticky(now),
        }
    }

    fn dispatchable(&self, agg: &str) -> bool {
        !self.in_flight.contains(agg)
            && self.state_of(agg) != AggregateQueueState::Quarantined
            && self.subqueues.get(agg).is_some_and(|q| !q.is_empty())
    }

    fn dispatch_dynamic(&mut self, now: Instant) {
        while !self.ready.is_empty() {
            let Some(ci) = self.pick_consumer() else {
                break;
            };
            let Some(agg) = self.ready.pop_front() else {
                break;
            };
            self.in_ready.remove(&agg);
            if self.dispatchable(&agg) {
                self.deliver_head(&agg, ci, now);
            }
        }
    }

    /// `sticky`: affinity by consistent hash of the `AggregateId`. The ring is
    /// recomputed only for new dispatches; an active lock always has absolute
    /// precedence (an aggregate is never ready while locked), so the next
    /// event only migrates to the new owner after the old lock ends.
    fn dispatch_sticky(&mut self, now: Instant) {
        if self.ring_dirty {
            self.rebuild_ring();
        }
        let mut skipped = Vec::new();
        for _ in 0..self.ready.len() {
            let Some(agg) = self.ready.pop_front() else {
                break;
            };
            self.in_ready.remove(&agg);
            if !self.dispatchable(&agg) {
                continue;
            }
            let owner = self.ring_owner(&agg);
            let ci = owner.and_then(|id| self.consumers.iter().position(|c| c.id == id));
            match ci {
                Some(ci) if self.has_capacity(ci) => self.deliver_head(&agg, ci, now),
                _ => skipped.push(agg),
            }
        }
        for agg in skipped {
            self.in_ready.insert(agg.clone());
            self.ready.push_back(agg);
        }
    }

    fn has_capacity(&self, ci: usize) -> bool {
        let c = &self.consumers[ci];
        let limit = if c.spec.prefetch == 0 {
            self.cfg.default_prefetch.max(1) as usize
        } else {
            c.spec.prefetch as usize
        };
        c.active && !c.blocked && c.in_flight < limit
    }

    fn rebuild_ring(&mut self) {
        self.ring.clear();
        for c in self.consumers.iter().filter(|c| c.active) {
            for v in 0..RING_VNODES {
                self.ring
                    .push((fnv1a(format!("{}#{v}", c.id).as_bytes()), c.id));
            }
        }
        self.ring.sort_unstable();
        self.ring_dirty = false;
    }

    fn ring_owner(&self, agg: &str) -> Option<ConsumerId> {
        if self.ring.is_empty() {
            return None;
        }
        let h = fnv1a(agg.as_bytes());
        let i = self.ring.partition_point(|(k, _)| *k < h) % self.ring.len();
        Some(self.ring[i].1)
    }

    fn deliver_head(&mut self, agg: &str, ci: usize, now: Instant) {
        let agg = agg.to_string();
        let Some(entry) = self.subqueues.get_mut(&*agg).and_then(|q| q.front_mut()) else {
            return;
        };
        let redelivered = entry.redelivered;
        entry.redelivered = true;
        let entry = entry.clone();
        let token = self.tokens.next();
        let deadline = now + self.cfg.ack_timeout;
        let consumer = &mut self.consumers[ci];
        consumer.in_flight += 1;
        let delivery = Delivery {
            queue: self.cfg.name.clone(),
            route: consumer.spec.route,
            consumer_tag: consumer.spec.consumer_tag.clone(),
            token,
            exchange: entry.exchange.to_string(),
            global_offset: entry.offset,
            aggregate_id: agg.clone(),
            version: entry.version,
            redelivered,
            retry_count: entry.retry_count,
        };
        let sink = consumer.spec.sink.clone();
        let cid = consumer.id;
        self.in_flight.insert(
            &agg,
            InFlightLock {
                consumer: cid,
                token,
                exchange: entry.exchange.to_string(),
                offset: entry.offset,
                dispatched_at: now,
                deadline,
                gone: false,
            },
        );
        self.deadlines.push(deadline, token);
        self.effects.push(Effect::Deliver {
            consumer: cid,
            sink,
            delivery,
        });
    }

    /// Session outbound channel full/closed: undoes the dispatch without
    /// counting it as an attempt.
    pub fn delivery_failed(&mut self, consumer: ConsumerId, token: LockToken, closed: bool) {
        if let Some((agg, lock)) = self.in_flight.remove_by_token(token)
            && !self.drop_if_gone(&agg, &lock)
        {
            if let Some(e) = self.subqueues.get_mut(&*agg).and_then(|q| q.front_mut()) {
                e.redelivered = e.retry_count > 0;
            }
            self.mark_ready(&agg);
        }
        if let Some(c) = self.consumer_mut(consumer) {
            c.in_flight = c.in_flight.saturating_sub(1);
            c.blocked = true;
            if closed {
                c.active = false;
                self.ring_dirty = true;
            }
        }
        self.consumers.retain(|c| c.active || c.in_flight > 0);
    }

    /// Delivery the session could not perform (consumer already cancelled):
    /// returns the event to the head of the sub-queue without counting an attempt.
    pub fn release(&mut self, token: LockToken) {
        if let Some((agg, lock)) = self.in_flight.remove_by_token(token) {
            self.release_consumer_slot(lock.consumer);
            if self.drop_if_gone(&agg, &lock) {
                return;
            }
            if let Some(e) = self.subqueues.get_mut(&*agg).and_then(|q| q.front_mut()) {
                e.redelivered = e.retry_count > 0;
            }
            self.mark_ready(&agg);
        }
    }

    // ------------------------------------------------------------------
    // Acknowledgements
    // ------------------------------------------------------------------

    /// Removes the event from its sub-queue. Offsets are per exchange, so
    /// the exchange is part of the event's identity.
    fn pop_head(&mut self, exchange: &str, agg: &str, offset: u64) -> Option<QueueEntry> {
        let q = self.subqueues.get_mut(agg)?;
        let is_event = |e: &QueueEntry| e.offset == offset && *e.exchange == *exchange;
        let entry = if q.front().is_some_and(is_event) {
            q.pop_front()
        } else {
            let pos = q.iter().position(is_event)?;
            q.remove(pos)
        }?;
        self.total_entries -= 1;
        self.known.remove(&(entry.exchange.clone(), entry.offset));
        Some(entry)
    }

    /// `Basic.Ack`: persists the progress and releases the aggregate lock.
    /// ACKs for revoked tokens are silently discarded.
    pub fn ack(&mut self, token: LockToken) -> bool {
        let Some((agg, lock)) = self.in_flight.remove_by_token(token) else {
            return false;
        };
        self.release_consumer_slot(lock.consumer);
        self.settle(&lock.exchange, &agg, lock.offset);
        true
    }

    /// The event is done with: removes it and records the progress. `false`
    /// if it was not queued.
    fn settle(&mut self, exchange: &str, agg: &str, offset: u64) -> bool {
        let entry = self.pop_head(exchange, agg, offset);
        if let Some(entry) = &entry {
            self.acknowledge(entry);
            if entry.from_dlq {
                self.persist(QueueStateChange::DlqEntryDone {
                    aggregate_id: agg.to_string(),
                    exchange: entry.exchange.to_string(),
                    offset: entry.offset,
                });
                self.forget_dlq_entry(agg, entry);
            }
        }
        self.drop_empty(agg);
        self.after_head_resolved(agg);
        entry.is_some()
    }

    fn forget_dlq_entry(&mut self, agg: &str, entry: &QueueEntry) {
        if let Some(list) = self.dlq_entries.get_mut(agg) {
            list.retain(|e| !(*e.exchange == *entry.exchange && e.offset == entry.offset));
            if list.is_empty() {
                self.dlq_entries.remove(agg);
            }
        }
    }

    /// A delivery came back without an ack. If forced retention deleted its
    /// event meanwhile, there is nothing to deliver again or to keep in the
    /// DLQ: it is dropped like the pointers that were waiting (`true`).
    fn drop_if_gone(&mut self, agg: &str, lock: &InFlightLock) -> bool {
        if lock.gone {
            tracing::warn!(
                queue = %self.cfg.name,
                exchange = %lock.exchange,
                offset = lock.offset,
                "forced retention: returned delivery dropped, its event was deleted"
            );
            self.settle(&lock.exchange, agg, lock.offset);
        }
        lock.gone
    }

    /// Durable identity of the delivery holding `token`.
    pub fn describe(&self, token: LockToken) -> Option<super::AckDesc> {
        let (agg, lock) = self.in_flight.iter().find(|(_, l)| l.token == token)?;
        let from_dlq = self
            .subqueues
            .get(agg.as_str())
            .and_then(|q| q.iter().find(|e| e.offset == lock.offset && *e.exchange == *lock.exchange))
            .map(|e| e.from_dlq)
            .unwrap_or(false);
        Some(super::AckDesc {
            aggregate_id: agg.clone(),
            exchange: lock.exchange.clone(),
            offset: lock.offset,
            from_dlq,
        })
    }

    /// Ack by durable identity (committed transaction): works whether the
    /// delivery is still locked by the committing consumer, was revoked
    /// and redelivered to another one (that lock is dropped: its ack will
    /// be stale), or is waiting to be redelivered.
    pub fn ack_desc(&mut self, d: &super::AckDesc) -> bool {
        if let Some(lock) = self.in_flight.get(&d.aggregate_id)
            && lock.exchange == d.exchange
            && lock.offset == d.offset
        {
            let token = lock.token;
            return self.ack(token);
        }
        // Other events of the aggregate may be older and still pending.
        let agg: Arc<str> = Arc::from(d.aggregate_id.as_str());
        self.unordered.insert(agg.clone());
        let done = self.settle(&d.exchange, &agg, d.offset)
            || self.settle_parked(&d.exchange, &agg, d.offset)
            || (!d.from_dlq && self.settle_in_log(&d.exchange, &agg, d.offset));
        if !self.subqueues.contains_key(&agg) && !self.parked.contains_key(&agg) {
            self.unordered.remove(&agg);
        }
        done // `false`: already acknowledged.
    }

    /// Like [`Self::settle`], for an event waiting for the end of a redrive.
    fn settle_parked(&mut self, exchange: &str, agg: &str, offset: u64) -> bool {
        let Some(q) = self.parked.get_mut(agg) else { return false };
        let Some(entry) = q
            .iter()
            .position(|e| e.offset == offset && *e.exchange == *exchange)
            .and_then(|i| q.remove(i))
        else {
            return false;
        };
        if q.is_empty() {
            self.parked.remove(agg);
        }
        self.parked_total -= 1;
        self.known.remove(&(entry.exchange.clone(), entry.offset));
        self.acknowledge(&entry);
        true
    }

    /// Acknowledges an event that is still in the log. Which progress it
    /// belongs to is only known when it is read, so all that may bring it
    /// record it.
    fn settle_in_log(&mut self, exchange: &str, agg: &str, offset: u64) -> bool {
        let ranges: Vec<Arc<str>> = self
            .in_log
            .iter()
            .filter(|(p, b)| self.exchange_of(p) == exchange && b.from <= offset && offset <= b.until)
            .map(|(p, _)| p.clone())
            .collect();
        let single = lane_key(exchange, offset);
        let mut done = false;
        for progress in ranges {
            if offset <= self.cursor(&progress, agg) || offset <= self.cursor(&progress, &single) {
                continue;
            }
            self.acknowledge_single(&progress, exchange, offset);
            if !std::mem::replace(&mut done, true) {
                let b = self.in_log.get_mut(&progress).unwrap();
                b.count = b.count.saturating_sub(1);
            }
        }
        if done && self.retries.remove(&(exchange.to_string(), offset)).is_some() {
            self.persist(QueueStateChange::Retry { exchange: exchange.to_string(), offset, count: 0 });
        }
        done
    }

    /// `Basic.Nack` / `Basic.Reject`.
    pub fn nack(&mut self, token: LockToken, requeue: bool) -> bool {
        let Some((agg, lock)) = self.in_flight.remove_by_token(token) else {
            return false;
        };
        self.release_consumer_slot(lock.consumer);
        if self.drop_if_gone(&agg, &lock) {
            return true;
        }
        if requeue {
            self.retry_head(&agg, DeadLetterReason::MaxRetriesExceeded);
        } else {
            self.dead_letter_head(&agg, DeadLetterReason::RejectedNoRequeue);
        }
        true
    }

    /// Sweeper: revokes locks whose `ack_timeout` has expired.
    pub fn on_tick(&mut self, now: Instant) {
        for token in self.deadlines.pop_expired(now) {
            if !self.in_flight.is_current(token) {
                continue;
            }
            if let Some((agg, lock)) = self.in_flight.remove_by_token(token) {
                tracing::warn!(
                    queue = %self.cfg.name,
                    aggregate_id = %agg,
                    offset = lock.offset,
                    consumer = lock.consumer,
                    "ack_timeout: lock revogado"
                );
                self.release_consumer_slot(lock.consumer);
                if !self.drop_if_gone(&agg, &lock) {
                    self.retry_head(&agg, DeadLetterReason::AckTimeout);
                }
            }
        }
        if self.deadlines.len() > 2 * self.in_flight.len() + 1024 {
            let live: Vec<_> = self
                .in_flight
                .iter()
                .map(|(_, l)| (l.deadline, l.token))
                .collect();
            self.deadlines.rebuild(live.into_iter());
        }
        for c in &mut self.consumers {
            c.blocked = false;
        }
        self.shrink_drained();
    }

    /// Hands back the capacity of indexes that a drained backlog left
    /// mostly empty: hash maps keep their peak capacity after removals, so
    /// without this a queue that held a million pointers keeps paying for
    /// them (and the memory circuit breaker would never release).
    fn shrink_drained(&mut self) {
        fn oversized(len: usize, cap: usize) -> bool {
            cap > 4 * len + 1024
        }
        if oversized(self.subqueues.len(), self.subqueues.capacity()) {
            self.subqueues.shrink_to_fit();
        }
        if oversized(self.in_ready.len(), self.in_ready.capacity()) {
            self.in_ready.shrink_to_fit();
        }
        if oversized(self.ready.len(), self.ready.capacity()) {
            self.ready.shrink_to_fit();
        }
        if oversized(self.known.len(), self.known.capacity()) {
            self.known.shrink_to_fit();
        }
        if oversized(self.parked.len(), self.parked.capacity()) {
            self.parked.shrink_to_fit();
        }
        if oversized(self.retries.len(), self.retries.capacity()) {
            self.retries.shrink_to_fit();
        }
    }

    fn retry_head(&mut self, agg: &str, exceeded: DeadLetterReason) {
        let Some(entry) = self.subqueues.get_mut(agg).and_then(|q| q.front_mut()) else {
            return;
        };
        entry.retry_count += 1;
        entry.redelivered = true;
        let (exchange, offset, count) = (entry.exchange.to_string(), entry.offset, entry.retry_count);
        self.retries.insert((exchange.clone(), offset), count);
        self.persist(QueueStateChange::Retry {
            exchange,
            offset,
            count,
        });
        if count >= self.cfg.max_retries {
            self.dead_letter_head(agg, exceeded);
        } else {
            self.after_head_resolved(agg);
        }
    }

    fn after_head_resolved(&mut self, agg: &str) {
        if self.state_of(agg) == AggregateQueueState::DrainingDLQ
            && !self.in_flight.contains(agg)
            && !self
                .subqueues
                .get(agg)
                .is_some_and(|q| q.iter().any(|e| e.from_dlq))
        {
            self.activate(agg);
        }
        self.mark_ready(agg);
    }

    /// End of redrive: the aggregate returns to `Active` and the buffer of new
    /// events is released in the correct sequence.
    fn activate(&mut self, agg: &str) {
        self.set_state(agg, AggregateQueueState::Active);
        if let Some((key, parked)) = self.parked.remove_entry(agg) {
            self.parked_total -= parked.len();
            let n = parked.len();
            self.subqueues.entry(key).or_default().extend(parked);
            self.total_entries += n;
        }
    }

    // ------------------------------------------------------------------
    // Dead Letter Queue
    // ------------------------------------------------------------------

    fn dead_letter_head(&mut self, agg: &str, reason: DeadLetterReason) {
        let Some((exchange, offset)) = self
            .subqueues
            .get(agg)
            .and_then(|q| q.front())
            .map(|e| (e.exchange.clone(), e.offset))
        else {
            return;
        };
        let entry = self.pop_head(&exchange, agg, offset).unwrap();
        self.dead_letter_entry(entry, reason);
        match self.cfg.dlq_policy {
            DlqPolicy::CascadeAggregate => {
                self.set_state(agg, AggregateQueueState::Quarantined);
                if let Some(rest) = self.subqueues.remove(agg) {
                    self.total_entries -= rest.len();
                    for e in rest {
                        self.known.remove(&(e.exchange.clone(), e.offset));
                        if e.from_dlq {
                            // Already recorded in the DLQ: stays as a pointer.
                            continue;
                        }
                        self.dead_letter_entry(e, DeadLetterReason::PrecedingEventDeadLettered);
                    }
                }
                if let Some(parked) = self.parked.remove(agg) {
                    self.parked_total -= parked.len();
                    for e in parked {
                        self.known.remove(&(e.exchange.clone(), e.offset));
                        self.dead_letter_entry(e, DeadLetterReason::PrecedingEventDeadLettered);
                    }
                }
            }
            DlqPolicy::MessageOnly => {
                self.drop_empty(agg);
                self.after_head_resolved(agg);
            }
        }
    }

    fn dead_letter_entry(&mut self, entry: QueueEntry, reason: DeadLetterReason) {
        let agg = entry.aggregate_id.clone();
        self.persist(QueueStateChange::DeadLettered {
            aggregate_id: agg.to_string(),
            exchange: entry.exchange.to_string(),
            offset: entry.offset,
            version: entry.version,
            reason: reason.as_str().to_string(),
            retry_count: entry.retry_count,
        });
        self.acknowledge(&entry);
        let list = self.dlq_entries.entry(agg.to_string()).or_default();
        if let Some(e) = list
            .iter_mut()
            .find(|e| *e.exchange == *entry.exchange && e.offset == entry.offset)
        {
            e.reason = reason.as_str().to_string();
            e.retry_count = entry.retry_count;
            e.copied = false;
        } else {
            list.push(DlqEntry {
                exchange: entry.exchange.to_string(),
                offset: entry.offset,
                version: entry.version,
                reason: reason.as_str().to_string(),
                retry_count: entry.retry_count,
                copied: false,
            });
            list.sort_by_key(|e| (e.version, e.offset));
        }
        tracing::info!(
            queue = %self.cfg.name,
            aggregate_id = %agg,
            offset = entry.offset,
            version = entry.version,
            reason = reason.as_str(),
            "evento movido para a DLQ"
        );
        if let Some(dlx) = &self.cfg.dead_letter_exchange {
            self.effects.push(Effect::DeadLetter(DeadLetterJob {
                queue: self.cfg.name.clone(),
                exchange: entry.exchange.to_string(),
                offset: entry.offset,
                aggregate_id: agg.to_string(),
                version: entry.version,
                reason: reason.as_str().to_string(),
                retry_count: entry.retry_count,
                dead_letter_exchange: dlx.clone(),
                dead_letter_routing_key: self.cfg.dead_letter_routing_key.clone(),
            }));
        }
    }

    /// DLX copy confirmed.
    pub fn dead_letter_copied(&mut self, exchange: &str, offset: u64) {
        let mut found = false;
        for list in self.dlq_entries.values_mut() {
            if let Some(e) = list
                .iter_mut()
                .find(|e| e.exchange == exchange && e.offset == offset)
            {
                e.copied = true;
                found = true;
            }
        }
        if found {
            self.persist(QueueStateChange::DeadLetterCopied {
                exchange: exchange.to_string(),
                offset,
            });
        }
    }

    fn inject_dlq_entries(&mut self, agg: &str) -> usize {
        let Some(list) = self.dlq_entries.get(agg).cloned() else {
            return 0;
        };
        let shared_agg: Arc<str> = Arc::from(agg);
        let mut exchanges: HashMap<&str, Arc<str>> = HashMap::new();
        let mut entries: VecDeque<QueueEntry> = VecDeque::new();
        for e in &list {
            let exchange = exchanges
                .entry(e.exchange.as_str())
                .or_insert_with(|| Arc::from(e.exchange.as_str()))
                .clone();
            self.retries.remove(&(e.exchange.clone(), e.offset));
            self.known.insert((exchange.clone(), e.offset));
            let mut q = QueueEntry::new(exchange, e.offset, shared_agg.clone(), e.version);
            q.from_dlq = true;
            q.redelivered = true;
            entries.push_back(q);
        }
        let n = entries.len();
        // The redrive also covers what a replay left in the log.
        if !self.in_log.is_empty() {
            for e in &list {
                self.settle_in_log(&e.exchange, agg, e.offset);
            }
        }
        // Events already pending for the aggregate (at boot, already parked)
        // now come after the redrive.
        let mut parked = self.subqueues.remove(agg).unwrap_or_default();
        self.total_entries -= parked.len();
        if let Some(old) = self.parked.remove(agg) {
            self.parked_total -= old.len();
            parked.extend(old);
        }
        // A replay may have queued again an event that is in the DLQ: the
        // redrive is what delivers it.
        let (twice, parked): (VecDeque<_>, VecDeque<_>) = parked
            .into_iter()
            .partition(|e| list.iter().any(|d| d.offset == e.offset && *d.exchange == *e.exchange));
        for e in twice {
            let progress = self.progress_of(&e);
            self.acknowledge_single(&progress, &e.exchange, e.offset);
        }
        if !parked.is_empty() {
            self.parked_total += parked.len();
            self.parked.insert(shared_agg.clone(), parked);
        }
        self.subqueues.insert(shared_agg, entries);
        self.total_entries += n;
        self.mark_ready(agg);
        n
    }

    /// Safe *redrive*: `Quarantined -> DrainingDLQ`, re-injects the DLQ pointers
    /// at the front of the sub-queue (version order, `retry_count = 0`) and
    /// parks new events until every reprocessed one is ACKed.
    /// Aggregates with an in-flight lock are skipped (retry later).
    pub fn redrive(&mut self, aggregate_id: Option<&str>) -> usize {
        let targets: Vec<String> = match aggregate_id {
            Some(a) => {
                if self.dlq_entries.contains_key(a) {
                    vec![a.to_string()]
                } else {
                    Default::default()
                }
            }
            None => self.dlq_entries.keys().cloned().collect(),
        };
        let mut n = 0;
        for agg in targets {
            if self.state_of(&agg) == AggregateQueueState::DrainingDLQ
                || self.in_flight.contains(&agg)
            {
                continue;
            }
            self.set_state(&agg, AggregateQueueState::DrainingDLQ);
            for e in self.dlq_entries.get(&agg).cloned().unwrap_or_default() {
                self.persist(QueueStateChange::Retry {
                    exchange: e.exchange,
                    offset: e.offset,
                    count: 0,
                });
            }
            if self.inject_dlq_entries(&agg) > 0 {
                n += 1;
            }
        }
        n
    }

    /// `queue.purge`: acknowledges every ready (not in-flight) event.
    pub fn purge(&mut self) -> u32 {
        let mut purged = Vec::new();
        let aggs: Vec<Arc<str>> = self.subqueues.keys().cloned().collect();
        for agg in aggs {
            let locked = self.in_flight.contains(&agg);
            let q = self.subqueues.get_mut(&*agg).unwrap();
            let keep = if locked { q.pop_front() } else { None };
            purged.extend(q.drain(..).map(|e| (agg.clone(), e)));
            if let Some(k) = keep {
                q.push_back(k);
            }
            self.drop_empty(&agg);
        }
        for (agg, parked) in std::mem::take(&mut self.parked) {
            purged.extend(parked.into_iter().map(|e| (agg.clone(), e)));
        }
        let parked_total = std::mem::take(&mut self.parked_total);
        let n = purged.len();
        self.total_entries -= n - parked_total;
        let mut redriven: HashSet<Arc<str>> = HashSet::new();
        for (agg, e) in purged {
            self.known.remove(&(e.exchange.clone(), e.offset));
            if e.from_dlq {
                self.forget_dlq_entry(&agg, &e);
                redriven.insert(agg.clone());
                self.persist(QueueStateChange::DlqEntryDone {
                    aggregate_id: agg.to_string(),
                    exchange: e.exchange.to_string(),
                    offset: e.offset,
                });
            } else {
                self.acknowledge(&e);
            }
        }
        self.ready.retain(|a| self.subqueues.contains_key(a));
        self.in_ready.retain(|a| self.subqueues.contains_key(a));
        for agg in redriven {
            self.after_head_resolved(&agg); // nothing left to redrive
        }
        // The part still in the log is acknowledged as paging reads it
        // (see `discarding`); events published after the purge are kept.
        let mut in_log = 0u64;
        for b in self.in_log.values_mut() {
            in_log += std::mem::take(&mut b.count);
            b.discard_until = Some(b.until);
        }
        (n as u64 + in_log).min(u32::MAX as u64) as u32
    }

    // ------------------------------------------------------------------
    // Checkpoint and metrics
    // ------------------------------------------------------------------

    /// Changes between two checkpoints. Each one scans the resident entries,
    /// so it waits for as many changes: a constant cost per change. The
    /// periodic (forced) checkpoint bounds the wait.
    fn checkpoint_every(&self) -> usize {
        CHECKPOINT_EVERY.max(self.total_entries + self.parked_total)
    }

    /// Writes `Checkpoint{exchange, offset}` with the lowest offset still pending
    /// (bounds the log scan on the next boot).
    pub fn maybe_checkpoint(&mut self, force: bool) {
        if self.changes_since_checkpoint == 0
            || (!force && self.changes_since_checkpoint < self.checkpoint_every())
        {
            return;
        }
        self.changes_since_checkpoint = 0;
        // Few exchanges feed a queue, and neighbours mostly share theirs: a
        // list with the last hit first avoids a hash per entry.
        let mut low: Vec<((&Arc<str>, u16), u64)> = Vec::new();
        for e in self
            .subqueues
            .values()
            .flatten()
            .chain(self.parked.values().flatten())
            .filter(|e| !e.from_dlq)
        {
            match low.iter().position(|((x, r), _)| *r == e.replay && (Arc::ptr_eq(x, &e.exchange) || **x == e.exchange)) {
                Some(i) => {
                    low[i].1 = low[i].1.min(e.offset);
                    low.swap(0, i);
                }
                None => low.push(((&e.exchange, e.replay), e.offset)),
            }
        }
        let low: HashMap<Arc<str>, u64> = low
            .into_iter()
            .map(|((x, r), o)| (if r == 0 { self.normal_progress(x) } else { self.replays[r as usize - 1].key.clone() }, o))
            .collect();
        // Name of each progress, and the last offset it covers so far.
        let mut progress: Vec<(String, u64)> = self
            .high_seen
            .iter()
            .filter(|(x, _)| !self.replaying.contains_key(&***x))
            .map(|(k, v)| (self.normal_progress(k).to_string(), *v))
            .collect();
        for r in &self.replays {
            if !self.replaying.contains_key(&*r.exchange) && self.checkpoints.get(&*r.key).is_none_or(|cp| *cp <= r.to) {
                progress.push((r.key.to_string(), r.to));
            }
        }
        for (ex, high) in progress {
            let mut cp = low.get(ex.as_str()).copied().unwrap_or(high + 1);
            if let Some(b) = self.in_log.get(ex.as_str()) {
                cp = cp.min(b.from);
            }
            if cp > self.checkpoints.get(&ex).copied().unwrap_or(0) {
                self.checkpoints.insert(ex.clone(), cp);
                crate::storage::traits::prune_cursors(&mut self.ack_cursors, &ex, cp);
                self.persist(QueueStateChange::Checkpoint {
                    exchange: ex,
                    offset: cp,
                });
            }
        }
    }

    pub fn stats(&self) -> QueueStats {
        QueueStats {
            messages_ready: (self.total_entries as u64 - self.in_flight.len() as u64
                + self.parked_total as u64
                + self.paged_out_count())
            .min(u32::MAX as u64) as u32,
            consumers: self.active_consumers() as u32,
        }
    }

    pub fn publish_metrics(&self, m: &QueueMetrics, with_depth: bool) {
        let quarantined = self
            .states
            .values()
            .filter(|s| **s == AggregateQueueState::Quarantined)
            .count();
        let draining = self.states.len() - quarantined;
        // Events still in the log may each be a distinct aggregate: count
        // them so autoscaling sees the backlog (an upper bound).
        let paged_out = self.paged_out_count();
        m.paged_out.store(paged_out, Ordering::Relaxed);
        let active = self.subqueues.len() as u64 + paged_out;
        let prev = m.active_aggregates.swap(active, Ordering::Relaxed);
        if (prev == 0) != (active == 0) {
            m.changed.notify_waiters();
        }
        m.in_flight
            .store(self.in_flight.len() as u64, Ordering::Relaxed);
        m.quarantined.store(quarantined as u64, Ordering::Relaxed);
        m.draining.store(draining as u64, Ordering::Relaxed);
        m.messages_ready
            .store(self.stats().messages_ready as u64, Ordering::Relaxed);
        m.consumers
            .store(self.active_consumers() as u64, Ordering::Relaxed);
        m.dlq_pointers.store(
            self.dlq_entries.values().map(|l| l.len() as u64).sum(),
            Ordering::Relaxed,
        );
        if with_depth {
            let depth = self.subqueues.values().map(|q| q.len()).max().unwrap_or(0);
            m.max_aggregate_depth.store(depth as u64, Ordering::Relaxed);
        }
    }

    /// Whether the queue holds no ready or parked messages.
    pub fn is_empty(&self) -> bool {
        self.total_entries == 0 && self.parked_total == 0 && self.in_log.is_empty()
    }
}


impl QueueEngine {
    /// Read-only snapshot of the queue for the admin dashboard.
    pub fn inspect(&self, limit: usize) -> super::inspect::QueueInspection {
        use super::inspect::*;
        let now = Instant::now();
        let state_name = |a: &str| match self.state_of(a) {
            AggregateQueueState::Active => "active",
            AggregateQueueState::Quarantined => "quarantined",
            AggregateQueueState::DrainingDLQ => "draining_dlq",
        };
        let mut aggs: Vec<AggregateView> = self
            .subqueues
            .iter()
            .filter(|(_, q)| !q.is_empty())
            .map(|(a, q)| {
                let head = q.front();
                let parked = self.parked.get(a).map(|p| p.len()).unwrap_or(0) as u64;
                AggregateView {
                    aggregate_id: a.to_string(),
                    depth: q.len() as u64 + parked,
                    head_exchange: head.map(|e| e.exchange.to_string()),
                    head_offset: head.map(|e| e.offset),
                    head_version: head.map(|e| e.version),
                    state: state_name(a).into(),
                    in_flight: self.in_flight.contains(a),
                    parked,
                }
            })
            .collect();
        for (a, p) in &self.parked {
            if self.subqueues.get(a).is_none_or(|q| q.is_empty()) && !p.is_empty() {
                aggs.push(AggregateView {
                    aggregate_id: a.to_string(),
                    depth: p.len() as u64,
                    head_exchange: p.front().map(|e| e.exchange.to_string()),
                    head_offset: p.front().map(|e| e.offset),
                    head_version: p.front().map(|e| e.version),
                    state: state_name(a).into(),
                    in_flight: false,
                    parked: p.len() as u64,
                });
            }
        }
        let aggregates_with_work = aggs.len() as u64;
        aggs.sort_by(|x, y| y.depth.cmp(&x.depth).then_with(|| x.aggregate_id.cmp(&y.aggregate_id)));
        aggs.truncate(limit);

        let consumer = |id: ConsumerId| self.consumers.iter().find(|c| c.id == id);
        let mut in_flight: Vec<InFlightView> = self
            .in_flight
            .iter()
            .map(|(a, l)| {
                let c = consumer(l.consumer);
                InFlightView {
                    aggregate_id: a.clone(),
                    exchange: l.exchange.clone(),
                    offset: l.offset,
                    token: l.token,
                    leader_epoch: l.token >> 32,
                    consumer_id: l.consumer,
                    consumer_tag: c.map(|c| c.spec.consumer_tag.clone()),
                    connection_id: c.map(|c| c.spec.connection_id),
                    age_ms: now.saturating_duration_since(l.dispatched_at).as_millis() as u64,
                    expires_in_ms: l.deadline.saturating_duration_since(now).as_millis() as u64,
                    retry_count: self
                        .retries
                        .get(&(l.exchange.clone(), l.offset))
                        .copied()
                        .unwrap_or(0),
                }
            })
            .collect();
        in_flight.sort_by_key(|f| std::cmp::Reverse(f.age_ms));
        in_flight.truncate(limit);

        let consumers = self
            .consumers
            .iter()
            .map(|c| ConsumerView {
                consumer_id: c.id,
                consumer_tag: c.spec.consumer_tag.clone(),
                connection_id: c.spec.connection_id,
                prefetch: c.spec.prefetch,
                in_flight: c.in_flight as u64,
                active: c.active,
                blocked: c.blocked,
            })
            .collect();
        let mut dlq: Vec<DlqView> = self
            .dlq_entries
            .iter()
            .flat_map(|(a, list)| {
                list.iter().map(move |e| DlqView {
                    aggregate_id: a.clone(),
                    exchange: e.exchange.clone(),
                    offset: e.offset,
                    version: e.version,
                    reason: e.reason.clone(),
                    retry_count: e.retry_count,
                    copied: e.copied,
                })
            })
            .collect();
        let dlq_count = dlq.len() as u64;
        dlq.sort_by_key(|d| std::cmp::Reverse(d.offset));
        dlq.truncate(limit);
        let mut retries: Vec<RetryView> = self
            .retries
            .iter()
            .filter(|(_, c)| **c > 0)
            .map(|((exchange, offset), count)| RetryView {
                exchange: exchange.clone(),
                offset: *offset,
                count: *count,
            })
            .collect();
        retries.sort_by(|x, y| y.count.cmp(&x.count).then(x.offset.cmp(&y.offset)));
        retries.truncate(limit);

        let mut backlog: HashMap<Arc<str>, ExchangeBacklog> = HashMap::new();
        let all = self
            .subqueues
            .values()
            .chain(self.parked.values())
            .flat_map(|q| q.iter());
        for e in all {
            let b = backlog.entry(e.exchange.clone()).or_insert_with(|| ExchangeBacklog {
                exchange: e.exchange.to_string(),
                pending: 0,
                oldest_pending_offset: None,
                high_seen: 0,
                checkpoint: 0,
                paged_out: 0,
            });
            b.pending += 1;
            b.oldest_pending_offset = Some(b.oldest_pending_offset.map_or(e.offset, |o| o.min(e.offset)));
        }
        for (x, hs) in &self.high_seen {
            backlog
                .entry(x.clone())
                .or_insert_with(|| ExchangeBacklog {
                    exchange: x.to_string(),
                    pending: 0,
                    oldest_pending_offset: None,
                    high_seen: 0,
                    checkpoint: 0,
                    paged_out: 0,
                })
                .high_seen = *hs;
        }
        for (x, b) in &self.in_log {
            if let Some(v) = backlog.get_mut(self.exchange_of(x)) {
                v.pending += b.count;
                v.paged_out += b.count;
                v.oldest_pending_offset =
                    Some(v.oldest_pending_offset.map_or(b.from, |o| o.min(b.from)));
            }
        }
        for (x, b) in backlog.iter_mut() {
            let progress = self.restarted.get(&**x).map_or(&**x, |k| &**k);
            b.checkpoint = self.checkpoints.get(progress).copied().unwrap_or(0);
        }
        let mut backlog: Vec<ExchangeBacklog> = backlog.into_values().collect();
        backlog.sort_by(|x, y| x.exchange.cmp(&y.exchange));

        QueueInspection {
            queue: self.cfg.name.clone(),
            pending: (self.total_entries + self.parked_total) as u64 + self.paged_out_count(),
            in_flight_count: self.in_flight.len() as u64,
            aggregates_with_work,
            quarantined_count: self
                .states
                .values()
                .filter(|s| **s != AggregateQueueState::Active)
                .count() as u64,
            dlq_count,
            aggregates: aggs,
            in_flight,
            consumers,
            dlq,
            retries,
            backlog,
            config: QueueConfigView {
                max_retries: self.cfg.max_retries,
                ack_timeout_ms: self.cfg.ack_timeout.as_millis() as u64,
                dispatch_mode: format!("{:?}", self.cfg.dispatch_mode).to_lowercase(),
            },
        }
    }

    /// Forced retention deleted every event of `exchange` below `before`:
    /// queued pointers to them (and DLQ entries) are dropped as handled —
    /// they could never be delivered again. The pointer in flight stays
    /// until its consumer, who already has the event, acknowledges or
    /// returns it. Returns how many were dropped.
    pub fn drop_below(&mut self, exchange: &str, before: u64) -> usize {
        self.in_flight.mark_gone(exchange, before);
        let mut held = 0;
        if let Some(r) = self.replaying.get_mut(exchange) {
            r.gone_below = r.gone_below.max(before);
            held = r.held.len();
            r.held.retain(|e| e.offset >= before);
            held -= r.held.len();
        }
        let mut dropped: Vec<(String, QueueEntry, bool)> = Vec::new();
        let inflight = &self.in_flight;
        for (agg, q) in self.subqueues.iter_mut() {
            let lock = inflight.get(agg);
            q.retain(|e| {
                let gone = &*e.exchange == exchange
                    && e.offset < before
                    && !lock.is_some_and(|l| l.offset == e.offset && *l.exchange == *e.exchange);
                if gone {
                    dropped.push((agg.to_string(), e.clone(), false));
                }
                !gone
            });
        }
        for (agg, q) in self.parked.iter_mut() {
            q.retain(|e| {
                let gone = &*e.exchange == exchange && e.offset < before;
                if gone {
                    dropped.push((agg.to_string(), e.clone(), true));
                }
                !gone
            });
        }
        let live = dropped.iter().filter(|d| !d.2).count();
        self.total_entries -= live;
        self.parked_total -= dropped.len() - live;
        self.subqueues.retain(|_, q| !q.is_empty());
        self.parked.retain(|_, q| !q.is_empty());
        self.ready.retain(|a| self.subqueues.contains_key(a));
        self.in_ready.retain(|a| self.subqueues.contains_key(a));
        let n = dropped.len();
        for (agg, e, _) in dropped {
            self.known.remove(&(e.exchange.clone(), e.offset));
            if e.from_dlq {
                self.persist(QueueStateChange::DlqEntryDone {
                    aggregate_id: agg,
                    exchange: e.exchange.to_string(),
                    offset: e.offset,
                });
            } else {
                self.acknowledge(&e);
            }
        }
        let mut gone_dlq = Vec::new();
        for (agg, list) in self.dlq_entries.iter_mut() {
            list.retain(|e| {
                let gone = e.exchange == exchange && e.offset < before;
                if gone {
                    gone_dlq.push((agg.clone(), e.offset));
                }
                !gone
            });
        }
        self.dlq_entries.retain(|_, l| !l.is_empty());
        let (replays, restarted) = (&self.replays, &self.restarted);
        self.in_log.retain(|progress, b| {
            if exchange_of(replays, restarted, progress) == exchange {
                // Retention deleted the start of the range: nothing to read
                // there (the count is corrected when the range is done).
                b.from = b.from.max(before);
            }
            b.from <= b.until
        });
        for (agg, offset) in &gone_dlq {
            self.persist(QueueStateChange::DlqEntryDone {
                aggregate_id: agg.clone(),
                exchange: exchange.to_string(),
                offset: *offset,
            });
        }
        // Redrives that have nothing left go back to normal.
        let draining: Vec<String> = self
            .states
            .iter()
            .filter(|(_, s)| **s == AggregateQueueState::DrainingDLQ)
            .map(|(a, _)| a.clone())
            .collect();
        for agg in draining {
            self.after_head_resolved(&agg);
        }
        n + gone_dlq.len() + held
    }

    /// Oldest offset of `exchange` this queue still needs (pending, in
    /// flight, parked, not replayed yet or in its DLQ — a redrive reads the
    /// event again).
    pub fn oldest_referenced(&self, exchange: &str) -> Option<u64> {
        let queued = self
            .subqueues
            .values()
            .chain(self.parked.values())
            .flat_map(|q| q.iter())
            .filter(|e| &*e.exchange == exchange)
            .map(|e| e.offset);
        let dlq = self
            .dlq_entries
            .values()
            .flat_map(|l| l.iter())
            .filter(|e| e.exchange == exchange)
            .map(|e| e.offset);
        // Events left in the log are still needed: retention must keep them.
        let in_log = self.in_log.iter().filter(|(p, _)| self.exchange_of(p) == exchange).map(|(_, b)| b.from);
        // So is what a replay has not read yet, and what waits for its end.
        let replay = self
            .replaying
            .get(exchange)
            .into_iter()
            .flat_map(|r| r.next.values().copied().chain(r.held.iter().map(|e| e.offset)));
        queued.chain(dlq).chain(in_log).chain(replay).min()
    }

    /// Pending pointers in queue order (aggregate by aggregate, oldest
    /// first), optionally for one aggregate, paged.
    pub fn pending(&self, aggregate: Option<&str>, skip: usize, limit: usize) -> super::inspect::PendingPage {
        use super::inspect::*;
        let mut keys: Vec<&Arc<str>> = match aggregate {
            Some(a) => self
                .subqueues
                .keys()
                .chain(self.parked.keys())
                .filter(|k| &***k == a)
                .take(1)
                .collect(),
            None => {
                let mut k: Vec<&Arc<str>> = self.subqueues.keys().chain(self.parked.keys()).collect();
                k.sort();
                k.dedup();
                k
            }
        };
        keys.dedup();
        let mut total = 0u64;
        let mut entries = Vec::new();
        for a in keys {
            let live = self.subqueues.get(&**a).into_iter().flat_map(|q| q.iter()).map(|e| (e, false));
            let parked = self.parked.get(&**a).into_iter().flat_map(|q| q.iter()).map(|e| (e, true));
            for (pos, (e, is_parked)) in live.chain(parked).enumerate() {
                if total as usize >= skip && entries.len() < limit {
                    entries.push(PendingView {
                        exchange: e.exchange.to_string(),
                        offset: e.offset,
                        aggregate_id: e.aggregate_id.to_string(),
                        version: e.version,
                        retry_count: e.retry_count,
                        redelivered: e.redelivered,
                        from_dlq: e.from_dlq,
                        position: pos as u64,
                        in_flight: pos == 0
                            && !is_parked
                            && self.in_flight.get(a).is_some_and(|l| l.offset == e.offset && *l.exchange == *e.exchange),
                        parked: is_parked,
                    });
                }
                total += 1;
            }
        }
        PendingPage { total, entries }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::command::OutboundEvent;
    use tokio::sync::mpsc;

    fn cfg(policy: DlqPolicy, max_retries: u32) -> QueueConfig {
        QueueConfig {
            name: "fila".into(),
            dead_letter_exchange: Some("dlx".into()),
            dead_letter_routing_key: Some("travadas".into()),
            max_retries,
            ack_timeout: Duration::from_secs(30),
            dlq_policy: policy,
            default_prefetch: 100,
            dispatch_mode: DispatchMode::Dynamic,
            resident_limit: 0,
        }
    }

    fn engine(policy: DlqPolicy) -> QueueEngine {
        QueueEngine::new(
            cfg(policy, 3),
            FencingTokens::new(1),
            QueueRecoveredState::default(),
        )
    }

    fn consumer(e: &mut QueueEngine, id: u64, prefetch: u16) -> mpsc::Receiver<OutboundEvent> {
        let (tx, rx) = mpsc::channel(100);
        e.add_consumer(
            id,
            ConsumerSpec {
                connection_id: 1,
                route: id,
                consumer_tag: format!("c{id}"),
                prefetch,
                exclusive: false,
                no_ack: false,
                sink: tx,
                arguments: Default::default(),
            },
        )
        .unwrap();
        rx
    }

    fn ev(agg: &str, offset: u64, version: u64) -> QueueEntry {
        QueueEntry::new("ex", offset, agg, version)
    }

    /// Runs the dispatch and returns the deliveries `(consumer, agg, offset, token)`.
    fn run(e: &mut QueueEngine) -> Vec<(u64, String, u64, u64)> {
        e.dispatch(Instant::now());
        e.take_effects()
            .into_iter()
            .filter_map(|f| match f {
                Effect::Deliver {
                    consumer, delivery, ..
                } => Some((
                    consumer,
                    delivery.aggregate_id,
                    delivery.global_offset,
                    delivery.token,
                )),
                _ => None,
            })
            .collect()
    }

    fn effects_of(e: &mut QueueEngine) -> (Vec<QueueStateChange>, Vec<DeadLetterJob>) {
        let mut p = vec![];
        let mut d = vec![];
        for f in e.take_effects() {
            match f {
                Effect::Persist(c) => p.push(c),
                Effect::DeadLetter(j) => d.push(j),
                _ => {}
            }
        }
        (p, d)
    }

    #[test]
    fn same_aggregate_is_never_parallel() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r1 = consumer(&mut e, 1, 5);
        let _r2 = consumer(&mut e, 2, 5);
        e.enqueue(ev("a", 1, 1));
        e.enqueue(ev("a", 2, 2));
        e.enqueue(ev("b", 3, 1));
        let d = run(&mut e);
        assert_eq!(d.len(), 2, "apenas a cabeça de cada agregado: {d:?}");
        let a = d.iter().find(|x| x.1 == "a").unwrap();
        assert_eq!(a.2, 1);
        // While v1 of "a" is in flight, v2 is not released.
        assert!(run(&mut e).is_empty());
        assert!(e.ack(a.3));
        let d2 = run(&mut e);
        assert_eq!(d2.len(), 1);
        assert_eq!((d2[0].1.as_str(), d2[0].2), ("a", 2));
    }

    /// Offsets are per exchange: a queue bound to two exchanges can hold two
    /// events of one aggregate with the same offset. Re-applying the ack of
    /// the first one (transaction recovery) must not touch the second.
    #[test]
    fn reapplied_ack_desc_spares_the_same_offset_of_another_exchange() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r = consumer(&mut e, 1, 1);
        e.enqueue(QueueEntry::new("ex_a", 1, "a", 1));
        e.enqueue(QueueEntry::new("ex_b", 1, "a", 1));
        let desc = crate::queue::AckDesc {
            aggregate_id: "a".into(),
            exchange: "ex_a".into(),
            offset: 1,
            from_dlq: false,
        };
        assert!(e.ack_desc(&desc));
        effects_of(&mut e);
        assert!(!e.ack_desc(&desc), "the event was already acknowledged");
        assert!(effects_of(&mut e).0.is_empty(), "nothing to persist");
        assert_eq!(e.cursor("ex_b", "a"), 0);
        assert_eq!(e.stats().messages_ready, 1);
        e.dispatch(Instant::now());
        let delivered: Vec<_> = e
            .take_effects()
            .into_iter()
            .filter_map(|f| match f {
                Effect::Deliver { delivery, .. } => Some((delivery.exchange, delivery.global_offset)),
                _ => None,
            })
            .collect();
        assert_eq!(delivered, [("ex_b".to_string(), 1)]);
    }

    /// The same, when the acknowledged event is not at the head: the entry
    /// of the other exchange comes first in the sub-queue.
    #[test]
    fn ack_desc_picks_the_event_of_its_exchange() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        e.enqueue(QueueEntry::new("ex_b", 1, "a", 1));
        e.enqueue(QueueEntry::new("ex_a", 1, "a", 1));
        assert!(e.ack_desc(&crate::queue::AckDesc {
            aggregate_id: "a".into(),
            exchange: "ex_a".into(),
            offset: 1,
            from_dlq: false,
        }));
        assert_eq!((e.cursor("ex_a", "a"), e.cursor("ex_b", "a")), (1, 0));
        assert_eq!(e.stats().messages_ready, 1);
    }

    #[test]
    fn prefetch_limits_distinct_aggregates() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r = consumer(&mut e, 1, 2);
        for (i, a) in ["a", "b", "c", "d"].iter().enumerate() {
            e.enqueue(ev(a, i as u64 + 1, 1));
        }
        assert_eq!(run(&mut e).len(), 2);
        assert_eq!(e.stats().messages_ready, 2);
    }

    #[test]
    fn stale_ack_after_timeout_is_discarded_and_token_grows() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r = consumer(&mut e, 1, 1);
        e.enqueue(ev("a", 1, 1));
        let t0 = Instant::now();
        e.dispatch(t0);
        let first = match e.take_effects().pop() {
            Some(Effect::Deliver { delivery, .. }) => delivery,
            _ => panic!(),
        };
        e.on_tick(t0 + Duration::from_secs(31));
        let (persist, _) = effects_of(&mut e);
        assert!(persist.contains(&QueueStateChange::Retry {
            exchange: "ex".into(),
            offset: 1,
            count: 1
        }));
        let d = run(&mut e);
        assert_eq!(d.len(), 1);
        assert!(d[0].3 > first.token, "novo x-lock-epoch deve ser maior");
        // Late ACK from the zombie consumer is ignored.
        assert!(!e.ack(first.token));
        assert!(e.ack(d[0].3));
    }

    #[test]
    fn retries_then_cascade_quarantine() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r = consumer(&mut e, 1, 5);
        e.enqueue(ev("a", 1, 1));
        e.enqueue(ev("a", 2, 2));
        e.enqueue(ev("b", 3, 1));
        for _ in 0..3 {
            let d = run(&mut e);
            let a = d.iter().find(|x| x.1 == "a").unwrap();
            assert_eq!(a.2, 1);
            e.nack(a.3, true);
        }
        let (persist, jobs) = effects_of(&mut e);
        assert!(persist.contains(&QueueStateChange::AggregateState {
            aggregate_id: "a".into(),
            state: AggregateQueueState::Quarantined
        }));
        let reasons: Vec<_> = jobs.iter().map(|j| (j.offset, j.reason.as_str())).collect();
        assert_eq!(
            reasons,
            vec![
                (1, "max_retries_exceeded"),
                (2, "preceding_event_dead_lettered")
            ]
        );
        // A future event of the quarantined aggregate goes straight to the DLQ.
        e.enqueue(ev("a", 4, 3));
        let (_, jobs) = effects_of(&mut e);
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].offset, 4);
        // "b" proceeds normally (in flight since the start).
        assert_eq!(e.stats().messages_ready, 0);
    }

    #[test]
    fn reject_without_requeue_message_only_continues() {
        let mut e = engine(DlqPolicy::MessageOnly);
        let _r = consumer(&mut e, 1, 5);
        e.enqueue(ev("a", 1, 1));
        e.enqueue(ev("a", 2, 2));
        let d = run(&mut e);
        e.nack(d[0].3, false);
        let (_, jobs) = effects_of(&mut e);
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].reason, "rejected_no_requeue");
        let d = run(&mut e);
        assert_eq!(d[0].2, 2);
    }

    #[test]
    fn redrive_drains_dlq_before_new_events() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r = consumer(&mut e, 1, 5);
        e.enqueue(ev("a", 1, 1));
        e.enqueue(ev("a", 2, 2));
        let d = run(&mut e);
        e.nack(d[0].3, false); // v1 and v2 go to the DLQ
        e.take_effects();
        assert_eq!(e.redrive(Some("a")), 1);
        // A new event arrives during the redrive: it gets parked.
        e.enqueue(ev("a", 3, 3));
        let mut order = vec![];
        loop {
            let d = run(&mut e);
            if d.is_empty() {
                break;
            }
            for x in d {
                order.push(x.2);
                e.ack(x.3);
            }
        }
        assert_eq!(order, vec![1, 2, 3]);
        assert_eq!(e.state_of("a"), AggregateQueueState::Active);
        assert!(e.dlq_entries.is_empty());
    }

    /// Sends offset 1 of "a" to the DLQ and starts its redrive.
    fn redriving() -> (QueueEngine, mpsc::Receiver<OutboundEvent>) {
        let mut e = engine(DlqPolicy::MessageOnly);
        let r = consumer(&mut e, 1, 5);
        e.enqueue(ev("a", 1, 1));
        let d = run(&mut e);
        e.nack(d[0].3, false);
        assert_eq!(e.redrive(None), 1);
        (e, r)
    }

    fn assert_goes_on(e: &mut QueueEngine, offset: u64) {
        assert_eq!(e.state_of("a"), AggregateQueueState::Active);
        assert!(e.dlq_entries.is_empty() && e.parked.is_empty());
        let d = run(e);
        assert_eq!(d.iter().map(|d| d.2).collect::<Vec<_>>(), vec![offset]);
        assert!(e.ack(d[0].3) && e.is_empty());
    }

    /// #104
    #[test]
    fn a_purge_ends_the_redrive() {
        let (mut e, _r) = redriving();
        e.enqueue(ev("a", 2, 2)); // parked, purged too
        assert_eq!(e.purge(), 2);
        e.enqueue(ev("a", 3, 3));
        assert_goes_on(&mut e, 3);

        // With the redriven event in flight, its ack ends the redrive.
        let (mut e, _r) = redriving();
        let d = run(&mut e);
        e.enqueue(ev("a", 2, 2));
        assert_eq!(e.purge(), 1);
        e.enqueue(ev("a", 3, 3));
        assert!(run(&mut e).is_empty());
        assert!(e.ack(d[0].3));
        assert_goes_on(&mut e, 3);
    }

    /// #104: a queue that an earlier version left in that state recovers.
    #[test]
    fn boot_ends_a_redrive_with_nothing_left() {
        let mut rec = QueueRecoveredState::default();
        rec.aggregate_states.insert("a".into(), AggregateQueueState::DrainingDLQ);
        let mut e = QueueEngine::new(cfg(DlqPolicy::MessageOnly, 3), FencingTokens::new(2), rec);
        let _r = consumer(&mut e, 1, 5);
        e.enqueue_internal(ev("a", 2, 2));
        e.finish_recovery();
        assert_goes_on(&mut e, 2);
    }

    /// #105
    #[test]
    fn forced_retention_ends_the_redrive() {
        let (mut e, _r) = redriving();
        e.enqueue(ev("a", 5, 2));
        assert_eq!(e.drop_below("ex", 2), 2, "the pointer and its DLQ entry");
        assert_goes_on(&mut e, 5);

        // In flight: when the delivery comes back.
        let (mut e, _r) = redriving();
        let d = run(&mut e);
        e.enqueue(ev("a", 5, 2));
        e.drop_below("ex", 2);
        assert!(run(&mut e).is_empty());
        assert!(e.nack(d[0].3, true));
        assert_goes_on(&mut e, 5);
    }

    /// #107
    #[test]
    fn forced_retention_tells_apart_the_same_offset_of_two_exchanges() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r = consumer(&mut e, 1, 5);
        e.enqueue(QueueEntry::new("ex_b", 1, "a", 1));
        e.enqueue(QueueEntry::new("ex_a", 1, "a", 1));
        let d = run(&mut e);
        assert_eq!(e.drop_below("ex_a", 2), 1);
        assert!(e.ack(d[0].3) && e.is_empty());
        assert_eq!((e.cursor("ex_a", "a"), e.cursor("ex_b", "a")), (1, 1));
    }

    /// A crash during a redrive, with a replay that had queued the same
    /// event again: only one of them delivers it.
    #[test]
    fn a_redrive_resumed_at_boot_does_not_repeat_a_replayed_event() {
        let mut rec = QueueRecoveredState::default();
        rec.aggregate_states.insert("a".into(), AggregateQueueState::DrainingDLQ);
        rec.dlq_entries.insert(
            "a".into(),
            vec![DlqEntry {
                exchange: "ex".into(),
                offset: 1,
                version: 1,
                reason: "rejected".into(),
                retry_count: 0,
                copied: true,
            }],
        );
        let key = ReplayKey { id: 1, from: 1, to: 2, binding: 0, exchange: "ex".into() }.to_string();
        let mut e = QueueEngine::new(cfg(DlqPolicy::MessageOnly, 3), FencingTokens::new(2), rec);
        let _r = consumer(&mut e, 1, 5);
        let replay = e.restore_replay(Arc::from(key), "ex", 2);
        for o in 1..=2 {
            let mut x = ev("a", o, o);
            x.replay = replay;
            e.enqueue_internal(x);
        }
        e.finish_recovery();
        let d = run(&mut e);
        assert_eq!(d[0].2, 1);
        assert!(e.ack(d[0].3));
        assert_goes_on(&mut e, 2);
        assert_eq!(e.parked_total, 0);
    }

    /// #135: at boot, with the bindings gone, a replay that had its own
    /// progress is only known by its key.
    #[test]
    fn a_deleted_exchange_that_was_only_replayed_is_forgotten() {
        let mut rec = QueueRecoveredState::default();
        let key = ReplayKey { id: 3, from: 1, to: 9, binding: 7, exchange: "ex".into() };
        rec.checkpoints.insert(key.to_string(), 1);
        let mut e = QueueEngine::new(cfg(DlqPolicy::MessageOnly, 3), FencingTokens::new(2), rec);
        assert!(e.forget_exchange("ex"));
        assert!(!e.forget_exchange("ex"));
        assert_eq!(e.restarted["ex"].to_string(), ReplayKey::restart(4, "ex").to_string());
    }

    /// #135: a delivery of the old exchange is still out when it is deleted.
    #[test]
    fn a_deleted_exchange_leaves_nothing_to_the_next_one() {
        let mut e = engine(DlqPolicy::MessageOnly);
        let _r = consumer(&mut e, 1, 5);
        for o in 1..=5 {
            e.enqueue(ev("a", o, o));
        }
        e.enqueue(QueueEntry::new("other", 1, "b", 1));
        let d = run(&mut e);
        e.ack(d.iter().find(|d| d.2 == 1).unwrap().3);
        let old = run(&mut e);
        assert_eq!((old[0].2, e.forget_exchange("ex")), (2, true));
        assert!(!e.forget_exchange("ex"), "nothing of it is left");
        assert!(!e.forget_exchange("never bound"));
        assert_eq!(e.total_entries, 1, "the other exchange's event");

        for o in 1..=3 {
            e.enqueue(ev("a", o, o));
        }
        assert!(!e.ack(old[0].3), "it is not the new offset 2");
        for o in 1..=3 {
            let d = run(&mut e);
            assert_eq!(d[0].2, o);
            assert!(e.ack(d[0].3));
        }
        e.maybe_checkpoint(true);
        assert_eq!(e.inspect(10).backlog.iter().find(|b| b.exchange == "ex").unwrap().checkpoint, 4);
    }

    fn desc(offset: u64) -> crate::queue::AckDesc {
        crate::queue::AckDesc { aggregate_id: "a".into(), exchange: "ex".into(), offset, from_dlq: false }
    }

    /// #106: the event stayed in the log, and so did an older one of its
    /// aggregate, which must still be delivered.
    #[test]
    fn ack_desc_reaches_an_event_still_in_the_log() {
        let mut e = limited(1);
        let _r = consumer(&mut e, 1, 5);
        let log = [ev("z", 1, 1), ev("a", 2, 1), ev("a", 3, 2), ev("a", 4, 3)];
        for x in &log {
            e.enqueue(x.clone());
        }
        assert!(e.ack_desc(&desc(3)));
        assert!(!e.ack_desc(&desc(3)), "only once");
        assert_eq!(e.stats().messages_ready, 3);
        let mut got = vec![];
        for _ in 0..10 {
            for d in run(&mut e) {
                got.push(d.2);
                e.ack(d.3);
            }
            serve_pages(&mut e, &log);
        }
        assert_eq!(got, vec![1, 2, 4]);
        assert!(e.is_empty());
    }

    /// #106: the same, for an event parked by a redrive.
    #[test]
    fn ack_desc_reaches_a_parked_event() {
        let (mut e, _r) = redriving();
        e.enqueue(ev("a", 2, 2));
        e.enqueue(ev("a", 3, 3));
        assert!(e.ack_desc(&desc(3)));
        let d = run(&mut e);
        assert!(e.ack(d[0].3));
        assert_goes_on(&mut e, 2);
        assert_eq!(e.parked_total, 0);
    }

    #[test]
    fn consumer_gone_revokes_locks_and_counts_retry() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r1 = consumer(&mut e, 1, 5);
        e.enqueue(ev("a", 1, 1));
        let d = run(&mut e);
        assert_eq!(d[0].0, 1);
        assert_eq!(e.consumer_gone(1), 0);
        let _r2 = consumer(&mut e, 2, 5);
        let d = run(&mut e);
        assert_eq!(d[0].0, 2);
        assert_eq!(d[0].2, 1);
    }

    #[test]
    fn cancel_keeps_locks_until_ack() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r1 = consumer(&mut e, 1, 5);
        e.enqueue(ev("a", 1, 1));
        e.enqueue(ev("b", 2, 1));
        let d = run(&mut e);
        assert_eq!(e.cancel(1), 0);
        e.enqueue(ev("c", 3, 1));
        assert!(
            run(&mut e).is_empty(),
            "consumidor cancelado não recebe novos"
        );
        for x in d {
            assert!(e.ack(x.3), "ACKs em voo continuam válidos após cancel");
        }
    }

    #[test]
    fn duplicates_and_acked_offsets_are_skipped() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        e.enqueue(ev("a", 1, 1));
        e.enqueue(ev("a", 1, 1));
        assert_eq!(e.stats().messages_ready, 1);
        let mut rec = QueueRecoveredState::default();
        rec.ack_cursors.insert(("ex".into(), "a".into()), 5);
        let mut e2 = QueueEngine::new(
            cfg(DlqPolicy::CascadeAggregate, 3),
            FencingTokens::new(1),
            rec,
        );
        e2.enqueue(ev("a", 4, 4));
        e2.enqueue(ev("a", 6, 6));
        assert_eq!(e2.stats().messages_ready, 1);
    }

    #[test]
    fn live_events_are_held_during_replay() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r = consumer(&mut e, 1, 5);
        let id = e.begin_replay("ex", 1);
        e.enqueue(ev("a", 10, 10)); // live
        assert!(run(&mut e).is_empty());
        e.replay_batch("ex", id, vec![ev("a", 3, 3)], Some(4));
        e.replay_batch("ex", id, vec![], None);
        let mut order = vec![];
        loop {
            let d = run(&mut e);
            if d.is_empty() {
                break;
            }
            for x in d {
                order.push(x.2);
                e.ack(x.3);
            }
        }
        assert_eq!(order, vec![3, 10]);
    }

    #[test]
    fn retention_waits_for_what_a_replay_has_not_read() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let (a, b) = (e.begin_replay("ex", 1), e.begin_replay("ex", 5));
        e.enqueue(ev("live", 10, 1));
        assert_eq!(e.oldest_referenced("ex"), Some(1));
        assert_eq!(e.oldest_referenced("other"), None);
        // Nothing in 1..8 matched the binding: only the position moves.
        e.replay_batch("ex", a, vec![], Some(8));
        assert_eq!(e.oldest_referenced("ex"), Some(5));
        e.replay_batch("ex", b, vec![], None);
        assert_eq!(e.oldest_referenced("ex"), Some(8));
        e.replay_batch("ex", a, vec![], None);
        assert_eq!(e.oldest_referenced("ex"), Some(10));
    }

    #[test]
    fn forced_retention_reaches_events_a_replay_brings_late() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r = consumer(&mut e, 1, 10);
        let id = e.begin_replay("ex", 1);
        e.enqueue(ev("held", 6, 1));
        assert_eq!(e.drop_below("ex", 8), 1, "the held event is gone too");
        e.replay_batch("ex", id, (5..=9).map(|o| ev(&format!("a{o}"), o, 1)).collect(), Some(10));
        e.replay_batch("ex", id, vec![], None);
        let mut got: Vec<u64> = run(&mut e).iter().map(|d| d.2).collect();
        got.sort_unstable();
        assert_eq!(got, vec![8, 9]);
    }

    /// However a delivery comes back, an event that forced retention deleted
    /// meanwhile is dropped, and its aggregate goes on with the next one.
    #[test]
    fn a_returned_delivery_of_a_deleted_event_is_dropped() {
        type Return = fn(&mut QueueEngine, LockToken);
        let ways: [(&str, Return); 7] = [
            ("ack", |e, t| assert!(e.ack(t))),
            ("requeue", |e, t| assert!(e.nack(t, true))),
            ("reject", |e, t| assert!(e.nack(t, false))),
            ("release", |e, t| e.release(t)),
            ("not sent", |e, t| e.delivery_failed(1, t, false)),
            ("consumer gone", |e, _| assert_eq!(e.consumer_gone(1), 0)),
            ("timeout", |e, _| e.on_tick(Instant::now() + Duration::from_secs(3600))),
        ];
        for policy in [DlqPolicy::CascadeAggregate, DlqPolicy::MessageOnly] {
            for (way, give_back) in ways {
                let mut e = engine(policy);
                let _r = consumer(&mut e, 1, 10);
                for o in [1, 2, 9] {
                    e.enqueue(ev("a", o, o));
                }
                let token = run(&mut e)[0].3;
                assert_eq!(e.drop_below("ex", 5), 1, "{way}: 2 was waiting");
                give_back(&mut e, token);
                let (persisted, dead) = effects_of(&mut e);
                assert!(dead.is_empty(), "{way}: nothing to dead-letter");
                assert!(
                    persisted.contains(&QueueStateChange::Ack { exchange: "ex".into(), aggregate_id: "a".into(), offset: 1 }),
                    "{way}: {persisted:?}"
                );
                let _r2 = consumer(&mut e, 2, 10);
                e.on_tick(Instant::now()); // unblocks consumer 1
                let next = run(&mut e);
                assert_eq!(next.iter().map(|d| d.2).collect::<Vec<_>>(), vec![9], "{way}");
                assert!(e.ack(next[0].3), "{way}");
                assert!(e.is_empty() && e.dlq_entries.is_empty(), "{way}");
            }
        }
    }

    #[test]
    fn no_ack_consumers_are_refused() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let (tx, _rx) = mpsc::channel(1);
        let r = e.add_consumer(
            1,
            ConsumerSpec {
                connection_id: 1,
                route: 1,
                consumer_tag: "x".into(),
                prefetch: 1,
                exclusive: false,
                no_ack: true,
                sink: tx,
                arguments: Default::default(),
            },
        );
        assert_eq!(r, Err(CoreError::NoAckNotAllowed));
    }

    #[test]
    fn checkpoint_tracks_lowest_pending_offset() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r = consumer(&mut e, 1, 5);
        e.enqueue(ev("a", 1, 1));
        e.enqueue(ev("b", 2, 1));
        let d = run(&mut e);
        let b = d.iter().find(|x| x.1 == "b").unwrap();
        e.ack(b.3);
        e.take_effects();
        e.maybe_checkpoint(true);
        let (p, _) = effects_of(&mut e);
        assert!(p.contains(&QueueStateChange::Checkpoint {
            exchange: "ex".into(),
            offset: 1
        }));
        let a = d.iter().find(|x| x.1 == "a").unwrap();
        e.ack(a.3);
        e.maybe_checkpoint(true);
        let (p, _) = effects_of(&mut e);
        assert!(p.contains(&QueueStateChange::Checkpoint {
            exchange: "ex".into(),
            offset: 3
        }));
    }

    #[test]
    fn a_deep_queue_waits_for_as_many_changes_between_checkpoints() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        for i in 1..=3000 {
            e.enqueue(ev(&format!("a{i}"), i, 1));
        }
        let checkpoints = |e: &mut QueueEngine| {
            effects_of(e).0.iter().filter(|c| matches!(c, QueueStateChange::Checkpoint { .. })).count()
        };
        checkpoints(&mut e);
        e.changes_since_checkpoint = CHECKPOINT_EVERY;
        e.maybe_checkpoint(false);
        assert_eq!(checkpoints(&mut e), 0, "the scan would cost more than the changes");
        e.maybe_checkpoint(true);
        assert_eq!(checkpoints(&mut e), 1, "the periodic checkpoint does not wait");
        e.changes_since_checkpoint = 3000;
        e.checkpoints.clear();
        e.maybe_checkpoint(false);
        assert_eq!(checkpoints(&mut e), 1);
    }

    #[test]
    fn metrics_exclude_quarantined_and_include_in_flight() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _r = consumer(&mut e, 1, 5);
        for i in 0..10 {
            e.enqueue(ev("hot", i + 1, i + 1));
        }
        e.enqueue(ev("x", 100, 1));
        let d = run(&mut e);
        let x = d.iter().find(|d| d.1 == "x").unwrap();
        e.nack(x.3, false); // "x" goes into quarantine
        let m = QueueMetrics::default();
        e.publish_metrics(&m, true);
        let s = m.snapshot("fila");
        assert_eq!(
            s.active_aggregates, 1,
            "10 eventos de 1 agregado => paralelismo 1"
        );
        assert_eq!(s.quarantined, 1);
        assert_eq!(s.in_flight, 1);
        assert_eq!(s.max_aggregate_depth, 10);
    }

    #[test]
    fn sticky_affinity_and_lock_precedence_on_rebalance() {
        let mut c = cfg(DlqPolicy::CascadeAggregate, 3);
        c.dispatch_mode = DispatchMode::Sticky;
        let mut e = QueueEngine::new(c, FencingTokens::new(1), QueueRecoveredState::default());
        let _r1 = consumer(&mut e, 1, 100);
        let _r2 = consumer(&mut e, 2, 100);
        let aggs: Vec<String> = (0..40).map(|i| format!("agg-{i}")).collect();
        let mut offset = 0;
        for v in 1..=3 {
            for a in &aggs {
                offset += 1;
                e.enqueue(ev(a, offset, v));
            }
        }
        // Same aggregate always goes to the same consumer across versions.
        let mut owner: HashMap<String, u64> = HashMap::new();
        for _ in 0..3 {
            for (cid, agg, _, token) in run(&mut e) {
                assert_eq!(
                    *owner.entry(agg.clone()).or_insert(cid),
                    cid,
                    "{agg} migrated"
                );
                e.ack(token);
            }
        }
        assert_eq!(owner.len(), 40);
        assert!(owner.values().any(|c| *c == 1) && owner.values().any(|c| *c == 2));

        // Rebalance: v4 of every aggregate is in flight when consumer 3 joins.
        for a in &aggs {
            offset += 1;
            e.enqueue(ev(a, offset, 4));
        }
        let inflight = run(&mut e);
        assert_eq!(inflight.len(), 40);
        let _r3 = consumer(&mut e, 3, 100);
        for a in &aggs {
            offset += 1;
            e.enqueue(ev(a, offset, 5));
        }
        // While locks are held, nothing migrates (in_flight has precedence).
        assert!(run(&mut e).is_empty());
        for (_, _, _, t) in &inflight {
            e.ack(*t);
        }
        let after = run(&mut e);
        assert_eq!(after.len(), 40);
        assert!(
            after.iter().any(|(cid, ..)| *cid == 3),
            "new consumer takes part of the ring"
        );
        for (cid, agg, _, _) in &after {
            if *cid != 3 {
                assert_eq!(owner[agg], *cid, "non-migrated aggregates keep their owner");
            }
        }
    }

    fn limited(limit: usize) -> QueueEngine {
        let mut c = cfg(DlqPolicy::CascadeAggregate, 3);
        c.resident_limit = limit;
        QueueEngine::new(c, FencingTokens::new(1), QueueRecoveredState::default())
    }

    /// Answers the engine's page requests from `log` like `page_task`.
    fn serve_pages(e: &mut QueueEngine, log: &[QueueEntry]) -> usize {
        let reqs = e.page_requests(Instant::now());
        let n = reqs.len();
        for r in reqs {
            let mut out = Vec::new();
            let mut next = r.until + 1;
            for x in log.iter().filter(|x| x.offset >= r.from && x.offset <= r.until) {
                out.push(x.clone());
                if out.len() >= r.want {
                    next = x.offset + 1;
                    break;
                }
            }
            for x in &mut out {
                x.replay = r.replay;
            }
            e.paged(&r.exchange, r.replay, r.from, out, next);
        }
        n
    }

    #[test]
    fn backlog_past_the_limit_is_paged_back_in_order() {
        let mut e = limited(4);
        let log: Vec<QueueEntry> = (1..=40u64)
            .map(|o| ev(["a", "b", "c"][(o % 3) as usize], o, o))
            .collect();
        for x in &log {
            e.enqueue(x.clone());
        }
        assert_eq!(e.resident(), 4);
        assert!(e.is_paged_out("ex"));
        assert_eq!(e.stats().messages_ready, 40);
        assert!(e.page_requests(Instant::now()).is_empty(), "RAM is not low yet");

        let _rx = consumer(&mut e, 1, 10);
        let mut seen: HashMap<String, Vec<u64>> = HashMap::new();
        for _ in 0..200 {
            let delivered = run(&mut e);
            for (_, agg, offset, token) in &delivered {
                seen.entry(agg.clone()).or_default().push(*offset);
                assert!(e.ack(*token));
            }
            e.take_effects();
            assert!(e.resident() <= 4, "resident {} over the limit", e.resident());
            if serve_pages(&mut e, &log) == 0 && delivered.is_empty() {
                break;
            }
        }
        let total: usize = seen.values().map(|v| v.len()).sum();
        assert_eq!(total, 40, "every event delivered exactly once");
        for (agg, offsets) in &seen {
            let mut sorted = offsets.clone();
            sorted.sort();
            assert_eq!(offsets, &sorted, "aggregate {agg} out of order");
        }
        assert!(!e.is_paged_out("ex"));
        assert!(e.is_empty());
    }

    #[test]
    fn checkpoint_and_retention_stop_at_the_log_range() {
        let mut e = limited(2);
        for o in 1..=5 {
            e.enqueue(ev(&format!("a{o}"), o, 1));
        }
        assert_eq!(e.oldest_referenced("ex"), Some(1));
        let _rx = consumer(&mut e, 1, 10);
        for (_, _, _, token) in run(&mut e) {
            e.ack(token);
        }
        e.take_effects();
        e.maybe_checkpoint(true);
        let (persisted, _) = effects_of(&mut e);
        // RAM is empty and the highest offset seen is 5, but 3..=5 are
        // still in the log: the next boot must scan them.
        assert!(persisted.contains(&QueueStateChange::Checkpoint {
            exchange: "ex".into(),
            offset: 3
        }));
        assert_eq!(e.oldest_referenced("ex"), Some(3));
    }

    #[test]
    fn stale_page_is_ignored_when_the_range_moved() {
        let mut e = limited(1);
        for o in 1..=3 {
            e.enqueue(ev(&format!("a{o}"), o, 1));
        }
        let _rx = consumer(&mut e, 1, 10);
        for (_, _, _, token) in run(&mut e) {
            e.ack(token);
        }
        let reqs = e.page_requests(Instant::now());
        assert_eq!(reqs, vec![PageRequest { exchange: "ex".into(), replay: 0, from: 2, until: 3, want: 1 }]);
        // Retention removed offset 2 while it was being read.
        e.drop_below("ex", 3);
        e.paged("ex", 0, 2, vec![ev("a2", 2, 1)], 3);
        assert_eq!(e.resident(), 0, "stale page not admitted");
        let reqs = e.page_requests(Instant::now());
        assert_eq!(reqs[0].from, 3);
    }

    #[test]
    fn purge_acknowledges_the_part_in_the_log() {
        let mut e = limited(2);
        let mut log: Vec<QueueEntry> = (1..=5).map(|o| ev(&format!("a{o}"), o, 1)).collect();
        for x in &log {
            e.enqueue(x.clone());
        }
        assert_eq!(e.purge(), 5);
        assert!(e.discarding());
        assert_eq!(e.stats().messages_ready, 0);
        // Published after the purge: kept.
        log.push(ev("late", 6, 1));
        e.enqueue(log[5].clone());
        e.take_effects();
        serve_pages(&mut e, &log);
        assert!(!e.discarding());
        let (persisted, _) = effects_of(&mut e);
        for o in 3..=5 {
            assert!(persisted.contains(&QueueStateChange::Ack {
                exchange: "ex".into(),
                aggregate_id: format!("a{o}"),
                offset: o
            }));
        }
        assert_eq!(e.stats().messages_ready, 1);
        assert!(!e.is_paged_out("ex"));
    }

    #[test]
    fn boot_restores_the_part_left_in_the_log() {
        let mut e = limited(10);
        e.restore_paged_out(super::super::PagedOut {
            exchange: "ex".into(),
            replay: 0,
            from: 10,
            until: 20,
            count: 5,
        });
        assert_eq!(e.stats().messages_ready, 5);
        // A live event past the range stays in the log behind it.
        e.enqueue(ev("a", 21, 1));
        assert_eq!(e.resident(), 0);
        assert_eq!(e.stats().messages_ready, 6);
        let reqs = e.page_requests(Instant::now());
        assert_eq!(reqs[0].from, 10);
        assert_eq!(reqs[0].until, 21);
    }

    #[test]
    fn ack_cursors_below_the_checkpoint_are_pruned() {
        let mut e = engine(DlqPolicy::CascadeAggregate);
        let _rx = consumer(&mut e, 1, 10);
        for (agg, off) in [("a", 1), ("b", 2), ("c", 3)] {
            e.enqueue(ev(agg, off, 1));
        }
        for (_, agg, _, token) in run(&mut e) {
            if agg != "b" {
                assert!(e.ack(token));
            }
        }
        e.maybe_checkpoint(true);
        // "b"@2 is pending: checkpoint 2. "a"@1 is below it, "c"@3 is not.
        assert_eq!(e.ack_cursors.len(), 1);
        assert!(e.ack_cursors.contains_key(&("ex".to_string(), "c".to_string())));
        // Above the checkpoint the cursor still deduplicates.
        e.enqueue(ev("c", 3, 1));
        assert_eq!(e.resident(), 1, "only b is pending");

        let token = e.in_flight.iter().next().map(|(_, l)| l.token).unwrap();
        assert!(e.ack(token));
        e.maybe_checkpoint(true);
        assert!(e.ack_cursors.is_empty(), "nothing pending: every cursor is below");
    }

    #[test]
    fn recovered_cursors_below_the_checkpoint_are_dropped() {
        let mut rec = QueueRecoveredState::default();
        rec.ack_cursors.insert(("ex".into(), "old".into()), 4);
        rec.ack_cursors.insert(("ex".into(), "new".into()), 12);
        rec.checkpoints.insert("ex".into(), 10);
        let e = QueueEngine::new(cfg(DlqPolicy::CascadeAggregate, 3), FencingTokens::new(1), rec);
        assert_eq!(e.ack_cursors.len(), 1);
        assert!(e.ack_cursors.contains_key(&("ex".to_string(), "new".to_string())));
    }
}
