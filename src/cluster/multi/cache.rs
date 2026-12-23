//! Bounded cache of events delivered by remote group leaders.
//!
//! A consumer connected to node A of a queue whose group is led by node B
//! receives deliveries through the bus; B ships the event with the pointer
//! (it has just been read from B's applied log). A's own replica of that
//! group may still lag behind B's commit index, so reading it could miss the
//! event and turn into a `nack` (and eventually a dead letter). The event is
//! parked here until the session sends it — bounded by bytes, oldest
//! evicted first; a miss falls back to A's replica (waiting for it to apply).

use crate::storage::traits::StoredEvent;
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

type Key = (u32, String, u64);

pub struct EventCache {
    max_bytes: usize,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    map: HashMap<Key, (StoredEvent, usize)>,
    order: VecDeque<Key>,
    bytes: usize,
    evicted: u64,
}

fn size_of(e: &StoredEvent) -> usize {
    e.payload.len() + e.routing_key.len() + 256
}

impl EventCache {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            inner: Mutex::new(Inner::default()),
        }
    }

    pub fn put(&self, group: u32, exchange: &str, e: StoredEvent) {
        let size = size_of(&e);
        let key = (group, exchange.to_string(), e.global_offset);
        let mut g = self.inner.lock().unwrap();
        if let Some((_, old)) = g.map.insert(key.clone(), (e, size)) {
            g.bytes -= old;
        } else {
            g.order.push_back(key);
        }
        g.bytes += size;
        while g.bytes > self.max_bytes {
            let Some(k) = g.order.pop_front() else { break };
            if let Some((_, s)) = g.map.remove(&k) {
                g.bytes -= s;
                g.evicted += 1;
            }
        }
    }

    /// Removes and returns the event (each delivery is sent once).
    pub fn take(&self, group: u32, exchange: &str, offset: u64) -> Option<StoredEvent> {
        let mut g = self.inner.lock().unwrap();
        let (e, size) = g.map.remove(&(group, exchange.to_string(), offset))?;
        g.bytes -= size;
        Some(e)
    }

    pub fn contains(&self, group: u32, exchange: &str, offset: u64) -> bool {
        self.inner.lock().unwrap().map.contains_key(&(group, exchange.to_string(), offset))
    }

    /// `(entries, bytes, evicted since boot)`.
    pub fn stats(&self) -> (usize, usize, u64) {
        let g = self.inner.lock().unwrap();
        // Lazily drop order entries whose events were taken.
        (g.map.len(), g.bytes, g.evicted)
    }

    /// Drops stale order keys (events already taken) to bound the queue.
    pub fn compact(&self) {
        let mut g = self.inner.lock().unwrap();
        let Inner { map, order, .. } = &mut *g;
        order.retain(|k| map.contains_key(k));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(off: u64, n: usize) -> StoredEvent {
        StoredEvent {
            global_offset: off,
            timestamp_ms: 0,
            aggregate_id: None,
            version: None,
            message_id: None,
            routing_key: String::new(),
            properties: Default::default(),
            payload: vec![0; n].into(),
            dead_letter_copy: false,
        }
    }

    #[test]
    fn bounded_by_bytes_and_take_once() {
        let c = EventCache::new(3 * (1000 + 256));
        for i in 1..=5 {
            c.put(0, "x", ev(i, 1000));
        }
        let (n, bytes, evicted) = c.stats();
        assert_eq!((n, evicted), (3, 2));
        assert!(bytes <= 3 * 1256);
        assert!(c.take(0, "x", 1).is_none(), "oldest evicted");
        assert!(c.take(0, "x", 5).is_some());
        assert!(c.take(0, "x", 5).is_none(), "taken once");
        assert!(c.take(1, "x", 4).is_none(), "groups are separate");
        c.compact();
    }
}
