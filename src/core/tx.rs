//! AMQP transactions (`tx.select` / `tx.commit` / `tx.rollback`) with a
//! durable intent: exactly-once *consume → transform → produce*.
//!
//! `tx.commit` of a channel's buffered publishes and acks:
//!
//! 1. the acked deliveries are resolved to their durable identity
//!    (`AckDesc`: queue, exchange, aggregate, offset) — an expired lock
//!    fails the commit before anything is written;
//! 2. every publish gets a message id (`<tx id>-<n>` when the client gave
//!    none), so re-applying it is recognized by the idempotency index;
//! 3. an **intent** (publishes + ack identities) is appended to the
//!    internal `amq.gmq.tx` log — replicated like any exchange log in Raft
//!    modes, kept by backups;
//! 4. the publishes are applied and confirmed (fsync / quorum);
//! 5. only then the acks are applied, synchronously (by identity, so a lock
//!    revoked meanwhile cannot cause a redelivery);
//! 6. a `done` marker closes the intent.
//!
//! A crash after 3 leaves a pending intent: the next broker start (or the
//! next Raft leader) completes it — publishes are deduplicated, acks are
//! idempotent — before accepting clients. A crash before 3 leaves nothing:
//! the inputs are redelivered and nothing was published. If a publish is
//! rejected (version conflict, missing exchange), the acks are not applied
//! (the intent is marked `failed`): outputs already confirmed stay, inputs
//! are redelivered — the failure direction is at-least-once, never loss.
//!
//! Visibility is per exchange as each publish is confirmed (no
//! read-committed isolation across exchanges).

use super::*;
use crate::core::command::PublishReceipt;
use crate::core::message::MessageProperties;
use crate::queue::AckDesc;
use crate::storage::traits::NewEvent;
use std::collections::BTreeMap;
use serde::{Deserialize, Serialize};

/// Internal log of transaction intents.
pub const TX_LOG: &str = "amq.gmq.tx";

pub fn tx_log_def() -> ExchangeDef {
    ExchangeDef {
        name: TX_LOG.into(),
        kind: ExchangeKind::Direct,
        durable: true,
        auto_delete: false,
        internal: true,
        arguments: [("x-segment-max-bytes".to_string(), FieldValue::I64(65_536))].into(),
    }
}

/// A buffered publish, as stored in an intent.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TxPublish {
    pub exchange: String,
    pub routing_key: String,
    pub mandatory: bool,
    pub properties: MessageProperties,
    #[serde(with = "crate::storage::payload_serde")]
    pub payload: Vec<u8>,
    pub aggregate_id: Option<String>,
    pub expected_version: Option<u64>,
    pub message_id: Option<String>,
}

impl From<&PublishRequest> for TxPublish {
    fn from(p: &PublishRequest) -> Self {
        Self {
            exchange: p.exchange.clone(),
            routing_key: p.routing_key.clone(),
            mandatory: p.mandatory,
            properties: p.properties.clone(),
            payload: p.payload.to_vec(),
            aggregate_id: p.aggregate_id.clone(),
            expected_version: p.expected_version,
            message_id: p.message_id.clone(),
        }
    }
}

impl TxPublish {
    pub fn request(&self) -> PublishRequest {
        PublishRequest {
            exchange: self.exchange.clone(),
            routing_key: self.routing_key.clone(),
            mandatory: self.mandatory,
            properties: self.properties.clone(),
            payload: bytes::Bytes::from(self.payload.clone()),
            aggregate_id: self.aggregate_id.clone(),
            expected_version: self.expected_version,
            message_id: self.message_id.clone(),
            dead_letter_copy_version: None,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct TxIntent {
    publishes: Vec<TxPublish>,
    acks: Vec<(String, AckDesc)>,
}

/// What a channel commits: its publishes and the deliveries it acked.
#[derive(Debug, Default)]
pub struct TxBatch {
    pub publishes: Vec<PublishRequest>,
    pub acks: Vec<(String, LockToken)>,
}

/// Fault injection for the crash tests: `GUARAMQ_CRASH_POINT=<point>:<n>`
/// kills the process (exit 99) the n-th time `point` is reached.
fn crash_point(point: &str) {
    static HITS: std::sync::Mutex<u64> = std::sync::Mutex::new(0);
    let Ok(spec) = std::env::var("GUARAMQ_CRASH_POINT") else { return };
    let Some((p, n)) = spec.split_once(':') else { return };
    if p != point {
        return;
    }
    let mut hits = HITS.lock().unwrap();
    *hits += 1;
    if n.parse::<u64>().ok() == Some(*hits) {
        tracing::error!(point, "GUARAMQ_CRASH_POINT: encerrando o processo (teste de falha)");
        std::process::exit(99);
    }
}

const INTENT: &str = "intent";
const DONE: &str = "done";
const FAILED: &str = "failed";

impl Broker {
    fn next_tx_id(&self) -> String {
        let n = self.inner.tx_seq.fetch_add(1, Ordering::Relaxed);
        format!(
            "tx-{}-{}-{:x}-{n}",
            self.inner.settings.node_id,
            self.inner.leader_epoch,
            crate::storage::traits::now_ms()
        )
    }

    async fn append_tx_log(&self, id: &str, kind: &str, payload: Vec<u8>) -> Result<u64, CoreError> {
        // One writer: concurrent appends to a replicated log would race on
        // the expected offset.
        let _w = self.inner.tx_log_lock.lock().await;
        let ev = NewEvent {
            timestamp_ms: crate::storage::traits::now_ms(),
            aggregate_id: None,
            version: None,
            message_id: Some(id.to_string()),
            routing_key: kind.to_string(),
            properties: MessageProperties::default(),
            payload: payload.into(),
            dead_letter_copy: false,
        };
        let r = self.inner.events.append(TX_LOG, vec![ev]).await?;
        let off = r.first().map(|r| r.global_offset).unwrap_or(0);
        if kind == INTENT {
            // Registered under the lock: compaction never cuts an intent
            // that is still being applied.
            self.inner.tx_open.lock().unwrap().insert(off);
        }
        Ok(off)
    }

    async fn describe(&self, queue: &str, tokens: Vec<LockToken>) -> Result<Vec<Option<AckDesc>>, CoreError> {
        let (tx, rx) = oneshot::channel();
        self.send_queue(queue, QueueMsg::Describe { tokens, reply: tx });
        rx.await
            .map_err(|_| CoreError::NotFound(format!("fila '{queue}' indisponível")))
    }

    /// `tx.commit`: see the module documentation.
    pub async fn commit_tx(&self, batch: TxBatch) -> Result<Vec<PublishReceipt>, CoreError> {
        self.ensure_leader()?;
        if batch.publishes.is_empty() && batch.acks.is_empty() {
            return Ok(vec![]);
        }
        let mut by_queue: BTreeMap<String, Vec<LockToken>> = BTreeMap::new();
        for (q, t) in &batch.acks {
            by_queue.entry(q.clone()).or_default().push(*t);
        }
        let mut acks = Vec::new();
        for (q, tokens) in by_queue {
            for d in self.describe(&q, tokens).await? {
                let d = d.ok_or_else(|| {
                    CoreError::PreconditionFailed(
                        "uma entrega confirmada na transação não está mais reservada a este consumidor \
                         (ack_timeout expirou): a transação foi desfeita e a mensagem será reentregue"
                            .into(),
                    )
                })?;
                acks.push((q.clone(), d));
            }
        }
        for p in &batch.publishes {
            self.check_publish_target(&p.exchange)?;
        }
        let id = self.next_tx_id();
        let publishes: Vec<TxPublish> = batch
            .publishes
            .iter()
            .enumerate()
            .map(|(i, p)| {
                let mut t = TxPublish::from(p);
                if t.message_id.is_none() {
                    t.message_id = Some(format!("{id}-{i}"));
                }
                t
            })
            .collect();
        let intent = postcard::to_stdvec(&TxIntent { publishes, acks })
            .map_err(|e| CoreError::Internal(e.to_string()))?;
        let off = self.append_tx_log(&id, INTENT, intent.clone()).await?;
        crash_point("tx-after-intent");
        let intent: TxIntent = postcard::from_bytes(&intent).map_err(|e| CoreError::Internal(e.to_string()))?;
        let r = self.apply_intent(&intent).await;
        let mark = if r.is_ok() { DONE } else { FAILED };
        if let Err(e) = self.append_tx_log(&id, mark, vec![]).await {
            // The intent stays pending: the next start re-applies it
            // (idempotently).
            tracing::error!(tx = %id, error = %e, "transação: falha ao gravar o marcador de conclusão");
        }
        self.inner.tx_open.lock().unwrap().remove(&off);
        r
    }

    /// Missing or internal target exchange: refused before the intent.
    fn check_publish_target(&self, exchange: &str) -> Result<(), CoreError> {
        let reg = &self.inner.registry;
        if let Some((_, internal)) = reg.partitions.read().unwrap().get(exchange).copied() {
            return if internal {
                Err(CoreError::AccessRefused(format!("não é permitido publicar na exchange interna '{exchange}'")))
            } else {
                Ok(())
            };
        }
        match self.exchange(exchange) {
            None => Err(CoreError::NotFound(format!("no exchange '{exchange}'"))),
            Some(h) if h.def.internal => {
                Err(CoreError::AccessRefused(format!("não é permitido publicar na exchange interna '{exchange}'")))
            }
            Some(_) => Ok(()),
        }
    }

    /// Publishes (confirmed), then acks (persisted).
    async fn apply_intent(&self, intent: &TxIntent) -> Result<Vec<PublishReceipt>, CoreError> {
        let mut receipts = Vec::with_capacity(intent.publishes.len());
        for p in &intent.publishes {
            let rx = self.publish(p.request()).await?;
            let r = rx.await.map_err(|_| CoreError::Internal("publicação interrompida".into()))??;
            receipts.push(r);
        }
        crash_point("tx-after-publish");
        let mut by_queue: BTreeMap<&str, Vec<AckDesc>> = BTreeMap::new();
        for (q, d) in &intent.acks {
            by_queue.entry(q.as_str()).or_default().push(d.clone());
        }
        for (q, descs) in by_queue {
            if self.queue_metrics_handle(q).is_none() {
                continue; // queue deleted meanwhile: nothing left to ack
            }
            let (tx, rx) = oneshot::channel();
            self.send_queue(q, QueueMsg::AckDescs { descs, reply: tx });
            let _ = rx.await;
        }
        crash_point("tx-after-acks");
        Ok(receipts)
    }

    /// Completes the intents a crash left pending (startup, before clients).
    pub(super) async fn recover_transactions(&self) -> Result<usize, CoreError> {
        let ev = &self.inner.events;
        let head = match ev.latest_global_offset(TX_LOG).await {
            Ok(h) => h,
            Err(StorageError::ExchangeNotFound(_)) => return Ok(0),
            Err(e) => return Err(e.into()),
        };
        let mut from = ev.log_start(TX_LOG).await.unwrap_or(1);
        let mut intents: BTreeMap<u64, (String, bytes::Bytes)> = BTreeMap::new();
        let mut closed: std::collections::HashSet<String> = Default::default();
        while from <= head {
            let page = ev.read_from(TX_LOG, from, 1024).await?;
            let Some(last) = page.last() else { break };
            from = last.global_offset + 1;
            for e in page {
                let id = e.message_id.clone().unwrap_or_default();
                match e.routing_key.as_str() {
                    INTENT => {
                        intents.insert(e.global_offset, (id, e.payload));
                    }
                    _ => {
                        closed.insert(id);
                    }
                }
            }
        }
        let mut n = 0;
        for (_, (id, payload)) in intents.into_iter().filter(|(_, (id, _))| !closed.contains(id)) {
            let intent: TxIntent = match postcard::from_bytes(&payload) {
                Ok(i) => i,
                Err(e) => {
                    tracing::error!(tx = %id, error = %e, "transação pendente ilegível; ignorada");
                    continue;
                }
            };
            tracing::warn!(tx = %id, publishes = intent.publishes.len(), acks = intent.acks.len(), "transação pendente após falha: concluindo");
            let mark = match self.apply_intent(&intent).await {
                Ok(_) => DONE,
                Err(e) => {
                    tracing::error!(tx = %id, error = %e, "transação pendente não pôde ser concluída: acks não aplicados (as entradas serão reentregues)");
                    FAILED
                }
            };
            self.append_tx_log(&id, mark, vec![]).await?;
            n += 1;
        }
        Ok(n)
    }

    /// Drops closed intents from the transaction log (retention pass).
    pub(super) async fn compact_tx_log(&self) {
        let ev = &self.inner.events;
        let _w = self.inner.tx_log_lock.lock().await;
        let Ok(head) = ev.latest_global_offset(TX_LOG).await else { return };
        let open = self.inner.tx_open.lock().unwrap().iter().next().copied();
        let mut cut = open.unwrap_or(head);
        // Whole segments are enough here: the newest one is not closed early.
        if let Ok(Some((newest, _, _))) = ev.segment_sizes(TX_LOG).await.map(|s| s.last().copied()) {
            cut = cut.min(newest);
        }
        if cut > ev.log_start(TX_LOG).await.unwrap_or(1) {
            match ev.truncate_before(TX_LOG, cut).await {
                Ok(_) | Err(StorageError::Unsupported(_)) => {}
                Err(e) => tracing::debug!(error = %e, "transações: compactação do log adiada"),
            }
        }
    }
}
