//! Replays (`x-replay-from`) on a queue that already consumed from the
//! exchange.
//!
//! The progress of a queue is a checkpoint and one cursor per aggregate, for
//! each exchange. Neither can go back, so a replay cannot share them: what
//! it queues again would count as already handled after a restart. It gets a
//! progress of its own, stored like that of an exchange, under a reserved
//! name ([`ReplayKey`]) that also says which events belong to it.
//!
//! An event belongs to the newest replay whose range and binding match it,
//! and otherwise to the queue's normal progress ([`owned_by`]). The first
//! replay of a queue that has no progress in the exchange needs none of this.
//!
//! Deleting an exchange uses the same names: another one declared later with
//! the same name starts again at offset 1, so the queue's normal progress in
//! it goes under a new key ([`ReplayKey::restart`]), and what is older than
//! that key no longer counts.

use crate::core::value::HeaderMap;
use crate::exchange::router::BindingFilter;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// `amq.` names are reserved: no exchange can be called like this.
const PREFIX: &str = "amq.gmq.replay.";

/// Name under which the progress of a replay is stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayKey {
    /// Grows with each replay of the queue.
    pub id: u64,
    pub from: u64,
    pub to: u64,
    /// Identifies the binding (see [`binding_hash`]).
    pub binding: u64,
    pub exchange: String,
}

impl std::fmt::Display for ReplayKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{PREFIX}{}.{}.{}.{:016x}.{}", self.id, self.from, self.to, self.binding, self.exchange)
    }
}

impl ReplayKey {
    /// Progress in an exchange from its beginning, after the one that had
    /// the same name was deleted.
    pub fn restart(id: u64, exchange: &str) -> Self {
        Self { id, from: 1, to: u64::MAX, binding: 0, exchange: exchange.to_string() }
    }

    pub fn is_restart(&self) -> bool {
        self.to == u64::MAX
    }

    /// The last restart of each exchange among the names of `checkpoints`.
    pub fn restarts<'a>(checkpoints: impl Iterator<Item = &'a String>) -> HashMap<String, ReplayKey> {
        let mut out: HashMap<String, ReplayKey> = HashMap::new();
        for k in checkpoints.filter_map(|k| Self::parse(k)).filter(Self::is_restart) {
            if out.get(&k.exchange).is_none_or(|o| o.id < k.id) {
                out.insert(k.exchange.clone(), k);
            }
        }
        out
    }

    pub fn parse(name: &str) -> Option<Self> {
        let mut parts = name.strip_prefix(PREFIX)?.splitn(5, '.');
        Some(Self {
            id: parts.next()?.parse().ok()?,
            from: parts.next()?.parse().ok()?,
            to: parts.next()?.parse().ok()?,
            binding: u64::from_str_radix(parts.next()?, 16).ok()?,
            exchange: parts.next()?.to_string(),
        })
    }
}

/// Stable identity of a binding between a queue and `exchange`.
pub fn binding_hash(exchange: &str, binding_key: &str, arguments: &HeaderMap) -> u64 {
    let bytes = postcard::to_stdvec(&(exchange, binding_key, arguments)).unwrap_or_default();
    super::engine::fnv1a(&bytes)
}

/// A replay with its own progress. Its position in the queue's list, plus
/// one, is what `QueueEntry::replay` holds.
#[derive(Clone, Debug)]
pub struct ReplaySource {
    pub key: Arc<str>,
    pub exchange: Arc<str>,
    pub to: u64,
    /// The binding, limited to the replayed range.
    pub filter: BindingFilter,
}

/// Every replay of a queue, oldest first; shared with the tasks that read
/// the log for it.
pub type SharedReplays = Arc<RwLock<Vec<ReplaySource>>>;

/// Whether an event that some binding matches belongs to `replay` (0 = the
/// normal progress).
pub fn owned_by(
    replays: &[ReplaySource],
    replay: u16,
    exchange: &str,
    offset: u64,
    routing_key: &str,
    headers: &HeaderMap,
) -> bool {
    let newest = replays
        .iter()
        .rposition(|r| *r.exchange == *exchange && r.filter.matches(offset, routing_key, headers))
        .map_or(0, |i| i + 1);
    newest == replay as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_round_trip_whatever_the_exchange_name() {
        for exchange in ["orders", "a.b.c", "", "amq.gmq.replay.1.2.3.4.x"] {
            let k = ReplayKey { id: 7, from: 1, to: 90, binding: 0xab, exchange: exchange.into() };
            assert_eq!(ReplayKey::parse(&k.to_string()), Some(k));
        }
        assert_eq!(ReplayKey::parse("orders"), None);
        assert_eq!(ReplayKey::parse("amq.gmq.replay.x"), None);
    }
}
