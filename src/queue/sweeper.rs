//! `ack_timeout` sweep: *min-heap* of in-flight lock deadlines.
//! Already acknowledged tokens stay in the heap and are discarded when they
//! expire (lazy removal); the heap is rebuilt when it grows too large.

use crate::core::command::LockToken;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use tokio::time::Instant;

#[derive(Default, Debug)]
pub struct DeadlineHeap {
    heap: BinaryHeap<Reverse<(Instant, LockToken)>>,
}

impl DeadlineHeap {
    pub fn push(&mut self, deadline: Instant, token: LockToken) {
        self.heap.push(Reverse((deadline, token)));
    }

    /// Removes and returns every token whose deadline is `<= now`.
    pub fn pop_expired(&mut self, now: Instant) -> Vec<LockToken> {
        let mut out = Vec::new();
        while let Some(Reverse((d, t))) = self.heap.peek().copied() {
            if d > now {
                break;
            }
            self.heap.pop();
            out.push(t);
        }
        out
    }

    pub fn len(&self) -> usize {
        self.heap.len()
    }

    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    /// Rebuilds the heap with only the still-current locks.
    pub fn rebuild(&mut self, live: impl Iterator<Item = (Instant, LockToken)>) {
        self.heap = live.map(Reverse).collect();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn pops_in_deadline_order() {
        let now = Instant::now();
        let mut h = DeadlineHeap::default();
        h.push(now + Duration::from_millis(30), 3);
        h.push(now + Duration::from_millis(10), 1);
        h.push(now + Duration::from_millis(20), 2);
        assert!(h.pop_expired(now).is_empty());
        assert_eq!(h.pop_expired(now + Duration::from_millis(25)), vec![1, 2]);
        assert_eq!(h.pop_expired(now + Duration::from_secs(1)), vec![3]);
    }
}
