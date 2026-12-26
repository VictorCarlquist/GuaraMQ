//! Ephemeral table of in-flight locks (`AggregateId -> lock`) and fencing
//! token generator (`x-lock-epoch`).

use crate::core::command::{ConsumerId, LockToken};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::time::Instant;

/// Generates `x-lock-epoch = (leader_epoch << 32) | local_sequence`.
///
/// Any token issued after a restart (or a leader change in future phases)
/// is strictly greater than any previous token.
#[derive(Clone, Debug)]
pub struct FencingTokens {
    epoch: u64,
    seq: Arc<AtomicU64>,
}

impl FencingTokens {
    pub fn new(leader_epoch: u64) -> Self {
        Self {
            epoch: leader_epoch,
            seq: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn next(&self) -> LockToken {
        let s = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        (self.epoch << 32) | (s & 0xFFFF_FFFF)
    }

    pub fn epoch_of(token: LockToken) -> u64 {
        token >> 32
    }
}

#[derive(Clone, Debug)]
pub struct InFlightLock {
    pub consumer: ConsumerId,
    pub token: LockToken,
    pub exchange: String,
    pub offset: u64,
    pub dispatched_at: Instant,
    pub deadline: Instant,
    /// Forced retention deleted the event while the consumer had it: it can
    /// still be acknowledged, but never delivered again.
    pub gone: bool,
}

#[derive(Default, Debug)]
pub struct InFlightTable {
    by_agg: HashMap<String, InFlightLock>,
    by_token: HashMap<LockToken, String>,
}

impl InFlightTable {
    pub fn insert(&mut self, aggregate_id: &str, lock: InFlightLock) {
        self.by_token.insert(lock.token, aggregate_id.to_string());
        self.by_agg.insert(aggregate_id.to_string(), lock);
    }

    pub fn contains(&self, aggregate_id: &str) -> bool {
        self.by_agg.contains_key(aggregate_id)
    }

    pub fn get(&self, aggregate_id: &str) -> Option<&InFlightLock> {
        self.by_agg.get(aggregate_id)
    }

    /// Removes the lock if the token is still current. Revoked tokens (late
    /// ACK from a zombie consumer) return `None` and are discarded.
    pub fn remove_by_token(&mut self, token: LockToken) -> Option<(String, InFlightLock)> {
        let agg = self.by_token.remove(&token)?;
        let lock = self.by_agg.remove(&agg)?;
        Some((agg, lock))
    }

    /// Marks the locks on events of `exchange` below `before` as gone.
    pub fn mark_gone(&mut self, exchange: &str, before: u64) {
        for l in self.by_agg.values_mut() {
            l.gone |= l.exchange == exchange && l.offset < before;
        }
    }

    pub fn is_current(&self, token: LockToken) -> bool {
        self.by_token.contains_key(&token)
    }

    pub fn tokens_of(&self, consumer: ConsumerId) -> Vec<LockToken> {
        let mut v: Vec<_> = self
            .by_agg
            .values()
            .filter(|l| l.consumer == consumer)
            .map(|l| l.token)
            .collect();
        v.sort_unstable();
        v
    }

    pub fn len(&self) -> usize {
        self.by_agg.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_agg.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &InFlightLock)> {
        self.by_agg.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_monotonic_and_epoch_dominates() {
        let a = FencingTokens::new(1);
        let t1 = a.next();
        let t2 = a.next();
        assert!(t2 > t1);
        assert_eq!(FencingTokens::epoch_of(t1), 1);
        // After a restart (epoch 2), every token is greater than all epoch-1 tokens.
        let b = FencingTokens::new(2);
        let t3 = b.next();
        assert!(t3 > t2);
        assert_eq!(t3, (2 << 32) | 1);
    }

    #[test]
    fn stale_token_is_ignored() {
        let mut t = InFlightTable::default();
        let now = Instant::now();
        t.insert(
            "a",
            InFlightLock {
                consumer: 1,
                token: 10,
                exchange: "e".into(),
                offset: 1,
                dispatched_at: now,
                deadline: now,
                gone: false,
            },
        );
        assert!(t.remove_by_token(99).is_none());
        assert!(t.remove_by_token(10).is_some());
        assert!(t.remove_by_token(10).is_none());
    }
}
