//! `ExchangeActor`: single, serialized writer of an exchange's log.
//!
//! For each batch of publishes: validates `x-aggregate-id` /
//! `x-expected-version` / `x-message-id` (VersionGuard + idempotency),
//! persists through `EventLogStore::append` (group commit + fsync), routes
//! `(global_offset, aggregate_id, version)` pointers to the queues and only
//! then confirms to the producer. Uses only `Arc<dyn EventLogStore>` — no
//! file or protocol details.

pub mod idempotency;
pub mod router;
pub mod version_guard;

use crate::core::command::{ExchangeKind, PublishReceipt, PublishRequest};
use crate::core::error::CoreError;
use crate::core::value::{HeaderMap, arg_bool, arg_u64};
use crate::queue::{QueueEntry, QueueMsg, QueueSender};
use crate::storage::DiskGuard;
use crate::storage::traits::{
    DEFAULT_IDEMPOTENCY_WINDOW_MS, EventLogStore, ExchangeDef, MessageKey, NewEvent, StorageError,
};
use idempotency::{IdempotencyCache, RecordedWrite, is_retry};
use router::{BindingFilter, ExchangeRouter, QueueId};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, oneshot, watch};
use version_guard::VersionGuard;

const MAX_GROUP_COMMIT: usize = 512;
const IDEMPOTENCY_WARMUP_EVENTS: u64 = 10_000;

pub type PublishReply = oneshot::Sender<Result<PublishReceipt, CoreError>>;

#[allow(clippy::large_enum_variant)]
pub enum ExchangeMsg {
    Publish {
        req: PublishRequest,
        reply: PublishReply,
    },
    /// Registers the binding in the router, serialized with the
    /// publishes. Replies with the binding's effective `start_offset`.
    Bind {
        queue: QueueId,
        binding_key: String,
        arguments: HeaderMap,
        replay_from: Option<u64>,
        queue_tx: QueueSender,
        reply: oneshot::Sender<u64>,
    },
    Unbind {
        queue: QueueId,
        binding_key: String,
        arguments: HeaderMap,
        reply: oneshot::Sender<bool>,
    },
    RemoveQueue {
        queue: QueueId,
    },
    HasBindings {
        reply: oneshot::Sender<bool>,
    },
}

#[derive(Clone)]
pub struct ExchangeHandle {
    pub def: ExchangeDef,
    pub tx: mpsc::Sender<ExchangeMsg>,
    /// Last durable offset of the log (stream consumers wait on it
    /// instead of polling).
    pub head: watch::Receiver<u64>,
}

/// Pre-existing binding handed to the actor at boot.
pub struct AttachedBinding {
    pub queue: QueueId,
    pub binding_key: String,
    pub arguments: HeaderMap,
    pub queue_tx: QueueSender,
}

pub struct ExchangeOptions {
    pub version_cache_capacity: usize,
    pub idempotency_capacity: usize,
    pub mailbox: usize,
}

impl Default for ExchangeOptions {
    fn default() -> Self {
        Self {
            version_cache_capacity: 100_000,
            idempotency_capacity: 100_000,
            mailbox: 4096,
        }
    }
}

pub fn require_aggregate_id(def: &ExchangeDef) -> bool {
    arg_bool(&def.arguments, "x-require-aggregate-id")
        .ok()
        .flatten()
        .unwrap_or(true)
}

struct ExchangeActor {
    name: String,
    /// `name`, shared by every queue pointer this exchange creates.
    shared_name: Arc<str>,
    kind: ExchangeKind,
    require_aggregate_id: bool,
    store: Arc<dyn EventLogStore>,
    router: Box<dyn ExchangeRouter>,
    queues: HashMap<QueueId, QueueSender>,
    guard: VersionGuard,
    idem: IdempotencyCache,
    /// `x-idempotency-window-ms` for aggregate-less message ids.
    idempotency_window_ms: u64,
    disk: Arc<DiskGuard>,
    head: u64,
    head_tx: watch::Sender<u64>,
}

/// Starts the actor. The log must already be open in the store (`open_exchange`).
pub fn spawn(
    def: ExchangeDef,
    store: Arc<dyn EventLogStore>,
    disk: Arc<DiskGuard>,
    attached: Vec<AttachedBinding>,
    opts: ExchangeOptions,
) -> Result<ExchangeHandle, CoreError> {
    let mut router = router::router_for(def.kind).ok_or_else(|| {
        CoreError::NotImplemented(format!(
            "exchange do tipo '{}' chega na v0.2 (v0.1 suporta direct e fanout)",
            def.kind
        ))
    })?;
    let mut queues = HashMap::new();
    for b in attached {
        router.bind(&b.queue, &b.binding_key, &b.arguments);
        queues.insert(b.queue, b.queue_tx);
    }
    let (tx, rx) = mpsc::channel(opts.mailbox);
    let (head_tx, head) = watch::channel(0);
    let actor = ExchangeActor {
        name: def.name.clone(),
        shared_name: Arc::from(def.name.as_str()),
        kind: def.kind,
        require_aggregate_id: require_aggregate_id(&def),
        store,
        router,
        queues,
        guard: VersionGuard::new(opts.version_cache_capacity),
        idem: IdempotencyCache::new(opts.idempotency_capacity),
        idempotency_window_ms: arg_u64(&def.arguments, "x-idempotency-window-ms")
            .ok()
            .flatten()
            .unwrap_or(DEFAULT_IDEMPOTENCY_WINDOW_MS),
        disk,
        head: 0,
        head_tx,
    };
    tokio::spawn(actor.run(rx));
    Ok(ExchangeHandle { def, tx, head })
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

struct Accepted {
    req: PublishRequest,
    reply: PublishReply,
    version: Option<u64>,
    key: Option<MessageKey>,
}

impl ExchangeActor {
    async fn run(mut self, mut rx: mpsc::Receiver<ExchangeMsg>) {
        match self.store.latest_global_offset(&self.name).await {
            Ok(h) => {
                self.head = h;
                self.head_tx.send_replace(h);
            }
            Err(e) => {
                tracing::error!(exchange = %self.name, error = %e, "falha ao ler head do log");
                return;
            }
        }
        self.warm_idempotency().await;
        let mut deferred: Option<ExchangeMsg> = None;
        loop {
            let first = match deferred.take() {
                Some(m) => m,
                None => match rx.recv().await {
                    Some(m) => m,
                    None => break,
                },
            };
            match first {
                ExchangeMsg::Publish { req, reply } => {
                    // Group commit: gather publishes that are already queued.
                    let mut batch = vec![(req, reply)];
                    while batch.len() < MAX_GROUP_COMMIT {
                        match rx.try_recv() {
                            Ok(ExchangeMsg::Publish { req, reply }) => batch.push((req, reply)),
                            Ok(other) => {
                                deferred = Some(other);
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                    self.publish_batch(batch).await;
                }
                other => self.handle_control(other),
            }
        }
        tracing::debug!(exchange = %self.name, "ExchangeActor encerrado");
    }

    async fn warm_idempotency(&mut self) {
        let mut from = self.head.saturating_sub(IDEMPOTENCY_WARMUP_EVENTS) + 1;
        while from <= self.head {
            let page = match self.store.read_from(&self.name, from, 1024).await {
                Ok(p) if !p.is_empty() => p,
                _ => break,
            };
            for e in &page {
                if let (Some(m), false) = (&e.message_id, e.dead_letter_copy) {
                    self.idem.record(
                        MessageKey {
                            aggregate_id: e.aggregate_id.clone(),
                            message_id: m.clone(),
                        },
                        RecordedWrite {
                            version: e.version,
                            global_offset: e.global_offset,
                            timestamp_ms: e.timestamp_ms,
                        },
                    );
                }
            }
            from = page.last().unwrap().global_offset + 1;
        }
    }

    fn handle_control(&mut self, msg: ExchangeMsg) {
        match msg {
            ExchangeMsg::Publish { .. } => unreachable!(),
            ExchangeMsg::Bind {
                queue,
                binding_key,
                arguments,
                replay_from,
                queue_tx,
                reply,
            } => {
                self.router.bind(&queue, &binding_key, &arguments);
                let start = replay_from.map_or(self.head + 1, |r| r.max(1));
                let filter = BindingFilter {
                    kind: self.kind,
                    binding_key,
                    arguments,
                    start_offset: start,
                    end_offset: u64::MAX,
                };
                // The queue learns the filter before any event routed by it
                // (same channel, FIFO): it needs it to page its backlog.
                let _ = queue_tx.send(QueueMsg::Bound {
                    exchange: self.name.clone(),
                    filter: filter.clone(),
                });
                if start <= self.head {
                    let _ = queue_tx.send(QueueMsg::Replay {
                        exchange: self.name.clone(),
                        from: start,
                        to: self.head,
                        filter,
                    });
                }
                self.queues.insert(queue, queue_tx);
                let _ = reply.send(start);
            }
            ExchangeMsg::Unbind {
                queue,
                binding_key,
                arguments,
                reply,
            } => {
                let removed = self.router.unbind(&queue, &binding_key, &arguments);
                if removed && let Some(tx) = self.queues.get(&queue) {
                    // Events up to the head were routed by this binding.
                    let _ = tx.send(QueueMsg::Unbound {
                        exchange: self.name.clone(),
                        binding_key: binding_key.clone(),
                        arguments: arguments.clone(),
                        last_offset: self.head,
                    });
                }
                if !self.router.is_bound(&queue) {
                    self.queues.remove(&queue);
                }
                let _ = reply.send(removed);
            }
            ExchangeMsg::RemoveQueue { queue } => {
                self.router.unbind_queue(&queue);
                self.queues.remove(&queue);
            }
            ExchangeMsg::HasBindings { reply } => {
                let _ = reply.send(self.router.has_bindings());
            }
        }
    }

    /// Deduplication key of a publish (`None` = not deduplicated).
    fn dedup_key(&self, req: &PublishRequest) -> Option<MessageKey> {
        if req.dead_letter_copy_version.is_some()
            || (req.aggregate_id.is_none() && self.require_aggregate_id)
        {
            return None;
        }
        Some(MessageKey {
            aggregate_id: req.aggregate_id.clone(),
            message_id: req.message_id.clone()?,
        })
    }

    /// Retry with a stale `expected_version` (spec 9.4): the original write
    /// can only be the aggregate's event at `expected + 1`, found through the
    /// aggregate index. Valid for the whole log, independent of the
    /// idempotency window, and needs no message-id index.
    async fn retry_of_transition(
        &mut self,
        aggregate_id: &str,
        expected: u64,
        message_id: &str,
    ) -> Option<RecordedWrite> {
        let e = self
            .store
            .read_aggregate(&self.name, aggregate_id, expected + 1, 1)
            .await
            .ok()?
            .into_iter()
            .next()?;
        (e.version == Some(expected + 1) && e.message_id.as_deref() == Some(message_id)).then_some(
            RecordedWrite {
                version: e.version,
                global_offset: e.global_offset,
                timestamp_ms: e.timestamp_ms,
            },
        )
    }

    async fn publish_batch(&mut self, batch: Vec<(PublishRequest, PublishReply)>) {
        let mut accepted: Vec<Accepted> = Vec::with_capacity(batch.len());
        let mut events: Vec<NewEvent> = Vec::with_capacity(batch.len());
        let mut reserved: Vec<String> = Vec::new();
        let ts = now_ms();
        let window = self.idempotency_window_ms;

        // Persistent idempotency lookup for the keys the LRU does not know:
        // one round trip per batch. Aggregate publishes with
        // `expected_version` skip it — a persisted retry necessarily
        // conflicts with the current version and is resolved lazily below.
        let mut prefetch: Vec<MessageKey> = Vec::new();
        let mut seen: HashSet<MessageKey> = HashSet::new();
        for (req, _) in &batch {
            if let Some(k) = self.dedup_key(req)
                && (k.aggregate_id.is_none() || req.expected_version.is_none())
                && self.idem.get(&k).is_none()
                && seen.insert(k.clone())
            {
                prefetch.push(k);
            }
        }
        let mut persisted: HashMap<MessageKey, RecordedWrite> = HashMap::new();
        if !prefetch.is_empty() {
            match self
                .store
                .find_message_ids(&self.name, &prefetch, window)
                .await
            {
                Ok(hits) => {
                    for (k, h) in prefetch.into_iter().zip(hits) {
                        if let Some(h) = h {
                            persisted.insert(k, h.into());
                        }
                    }
                }
                Err(e) => {
                    // Without the index a retry could be duplicated: refuse.
                    tracing::error!(exchange = %self.name, error = %e, "idempotency lookup failed");
                    let err: CoreError = e.into();
                    for (_, reply) in batch {
                        let _ = reply.send(Err(err.clone()));
                    }
                    return;
                }
            }
        }
        // Retries of a publish accepted earlier in this same batch share its
        // outcome once the batch is persisted.
        let mut in_batch: HashMap<MessageKey, usize> = HashMap::new();
        let mut followers: Vec<(usize, PublishReply)> = Vec::new();

        for (req, reply) in batch {
            if self.disk.is_tripped() {
                let _ = reply.send(Err(CoreError::DiskFull));
                continue;
            }
            if crate::storage::memory::is_tripped() {
                let _ = reply.send(Err(CoreError::MemoryHigh));
                continue;
            }
            let key = self.dedup_key(&req);
            if let Some(k) = &key {
                if let Some(&idx) = in_batch.get(k) {
                    let lead = RecordedWrite {
                        version: accepted[idx].version,
                        global_offset: 0,
                        timestamp_ms: ts,
                    };
                    if is_retry(k, &lead, req.expected_version, window, ts) {
                        followers.push((idx, reply));
                        continue;
                    }
                    if let Some(agg) = &k.aggregate_id {
                        let _ = reply.send(Err(message_id_reused(&k.message_id, agg, lead.version)));
                        continue;
                    }
                }
                let known = self.idem.get(k).or_else(|| persisted.get(k).copied());
                if let Some(w) = known {
                    if is_retry(k, &w, req.expected_version, window, ts) {
                        let _ = reply.send(Ok(PublishReceipt {
                            global_offset: w.global_offset,
                            version: w.version,
                            routed: true,
                            duplicate: true,
                        }));
                        continue;
                    }
                    // Not a retry: a new transition reusing the id of another
                    // event of the aggregate. Refused on every connector while
                    // the broker remembers the id (PostgreSQL also enforces it
                    // forever with a UNIQUE constraint).
                    if let Some(agg) = &k.aggregate_id {
                        let _ = reply.send(Err(message_id_reused(&k.message_id, agg, w.version)));
                        continue;
                    }
                }
            }
            let version = if let Some(v) = req.dead_letter_copy_version {
                // Internal copy to the DLX: keeps the original version.
                Some(v)
            } else if req.aggregate_id.is_none() && !self.require_aggregate_id {
                // Hybrid mode: no VersionGuard, delivered through the lock-free lane.
                None
            } else {
                let Some(agg) = req.aggregate_id.clone() else {
                    let _ = reply.send(Err(CoreError::MissingAggregateId(self.name.clone())));
                    continue;
                };
                let current = match self.guard.current(&*self.store, &self.name, &agg).await {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = reply.send(Err(e.into()));
                        continue;
                    }
                };
                if let Some(expected) = req.expected_version
                    && expected != current
                {
                    // A stale `expected_version` may be the retry of a write
                    // the LRU no longer remembers.
                    if let Some(k) = &key
                        && !in_batch.contains_key(k)
                        && let Some(w) = self
                            .retry_of_transition(&agg, expected, &k.message_id)
                            .await
                    {
                        self.idem.record(k.clone(), w);
                        let _ = reply.send(Ok(PublishReceipt {
                            global_offset: w.global_offset,
                            version: w.version,
                            routed: true,
                            duplicate: true,
                        }));
                        continue;
                    }
                    let _ = reply.send(Err(CoreError::VersionConflict {
                        aggregate_id: agg,
                        expected,
                        current,
                    }));
                    continue;
                }
                // Optimistic reservation in the guard (undone if the append fails).
                self.guard.set(&agg, current + 1);
                reserved.push(agg);
                Some(current + 1)
            };
            if let Some(k) = &key {
                in_batch.insert(k.clone(), accepted.len());
            }
            events.push(NewEvent {
                timestamp_ms: ts,
                aggregate_id: req.aggregate_id.clone(),
                version,
                message_id: req.message_id.clone(),
                routing_key: req.routing_key.clone(),
                properties: req.properties.clone(),
                payload: req.payload.to_vec(),
                dead_letter_copy: req.dead_letter_copy_version.is_some(),
            });
            accepted.push(Accepted {
                req,
                reply,
                version,
                key,
            });
        }
        if events.is_empty() {
            return;
        }

        let mut outcomes: Vec<Result<PublishReceipt, CoreError>> =
            Vec::with_capacity(accepted.len());
        match self.store.append(&self.name, events).await {
            Ok(receipts) => {
                if let Some(last) = receipts.last() {
                    self.head_tx.send_replace(self.head.max(last.global_offset));
                }
                for (a, r) in accepted.into_iter().zip(receipts) {
                    self.head = self.head.max(r.global_offset);
                    let entry = QueueEntry::for_event(
                        &self.shared_name,
                        r.global_offset,
                        a.req.aggregate_id.as_deref(),
                        a.version,
                    );
                    if let Some(k) = a.key {
                        self.idem.record(
                            k,
                            RecordedWrite {
                                version: a.version,
                                global_offset: r.global_offset,
                                timestamp_ms: ts,
                            },
                        );
                    }
                    let targets = self
                        .router
                        .route(&a.req.routing_key, &a.req.properties.headers);
                    let mut routed = false;
                    for q in &targets {
                        if let Some(tx) = self.queues.get(q) {
                            routed |= tx.send(QueueMsg::Enqueue(entry.clone())).is_ok();
                        }
                    }
                    let receipt = PublishReceipt {
                        global_offset: r.global_offset,
                        version: a.version,
                        routed,
                        duplicate: false,
                    };
                    outcomes.push(Ok(receipt.clone()));
                    let _ = a.reply.send(Ok(receipt));
                }
                for (idx, reply) in followers {
                    let _ = reply.send(outcomes[idx].clone().map(|r| PublishReceipt {
                        duplicate: true,
                        ..r
                    }));
                }
            }
            Err(StorageError::MessageIdReused(_)) if accepted.len() > 1 => {
                // One event of the batch reused a message id the checks above
                // did not know (older than the cache and the window). The
                // connector refused the whole batch; publish its requests one
                // by one so only the offending one fails.
                for agg in reserved {
                    self.guard.invalidate(&agg);
                }
                let mut waiting: HashMap<usize, Vec<PublishReply>> = HashMap::new();
                for (idx, reply) in followers {
                    waiting.entry(idx).or_default().push(reply);
                }
                for (idx, a) in accepted.into_iter().enumerate() {
                    let (tx, rx) = oneshot::channel();
                    Box::pin(self.publish_batch(vec![(a.req, tx)])).await;
                    let out = rx
                        .await
                        .unwrap_or_else(|_| Err(CoreError::Internal("publish dropped".into())));
                    for reply in waiting.remove(&idx).unwrap_or_default() {
                        let _ = reply.send(out.clone().map(|r| PublishReceipt {
                            duplicate: true,
                            ..r
                        }));
                    }
                    let _ = a.reply.send(out);
                }
            }
            Err(e) => {
                tracing::error!(exchange = %self.name, error = %e, "falha ao persistir lote");
                for agg in reserved {
                    self.guard.invalidate(&agg);
                }
                let err: CoreError = e.into();
                for a in accepted {
                    let _ = a.reply.send(Err(err.clone()));
                }
                for (_, reply) in followers {
                    let _ = reply.send(Err(err.clone()));
                }
            }
        }
    }
}

fn message_id_reused(message_id: &str, aggregate_id: &str, version: Option<u64>) -> CoreError {
    let by = version.map_or_else(|| "another event".to_string(), |v| format!("version {v}"));
    CoreError::PreconditionFailed(format!(
        "x-message-id '{message_id}' already used by {by} of aggregate '{aggregate_id}': \
         a retry must repeat its x-expected-version, a new event needs a new id"
    ))
}
