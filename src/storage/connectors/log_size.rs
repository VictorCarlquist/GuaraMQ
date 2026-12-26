//! Bytes stored in each log, for the connectors that keep events in a
//! database. Adding them up means reading the whole log, so it is done once
//! per boot: later passes add the new events and subtract the deleted ones.

use std::collections::HashMap;
use std::sync::Mutex;

/// `bytes` is the size of the events from `from` to `upto`, inclusive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Counted {
    pub from: u64,
    pub upto: u64,
    pub bytes: u64,
}

#[derive(Default)]
pub(super) struct LogSizes(Mutex<State>);

#[derive(Default)]
struct State {
    logs: HashMap<String, Counted>,
    /// Grows whenever a log is replaced, so that a count that was running
    /// meanwhile is not saved.
    resets: u64,
}

impl LogSizes {
    /// Where to go on counting a log that now holds `start..=head`, and the
    /// token to save the result with.
    pub fn resume(&self, exchange: &str, start: u64, head: u64) -> (Counted, u64) {
        let st = self.0.lock().unwrap();
        let known = st.logs.get(exchange).filter(|c| c.from == start && c.upto <= head).copied();
        let none = Counted { from: start, upto: start - 1, bytes: 0 };
        (known.unwrap_or(none), st.resets)
    }

    pub fn save(&self, exchange: &str, counted: Counted, token: u64) {
        let mut st = self.0.lock().unwrap();
        if st.resets == token {
            st.logs.insert(exchange.to_string(), counted);
        }
    }

    /// Retention deleted `from..to`, `bytes` in total.
    pub fn deleted(&self, exchange: &str, from: u64, to: u64, bytes: u64) {
        let mut st = self.0.lock().unwrap();
        let Some(c) = st.logs.get_mut(exchange) else { return };
        if c.from == from && to <= c.upto + 1 {
            c.from = to;
            c.bytes = c.bytes.saturating_sub(bytes);
        } else {
            st.logs.remove(exchange); // counted again when needed
        }
    }

    /// The log was opened, deleted or restarted.
    pub fn forget(&self, exchange: &str) {
        let mut st = self.0.lock().unwrap();
        st.resets += 1;
        st.logs.remove(exchange);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_only_what_is_new_and_starts_over_when_in_doubt() {
        let s = LogSizes::default();
        let none = |from| Counted { from, upto: from - 1, bytes: 0 };
        let (c, t) = s.resume("x", 1, 10);
        assert_eq!(c, none(1));
        s.save("x", Counted { from: 1, upto: 10, bytes: 100 }, t);
        assert_eq!(s.resume("x", 1, 12).0, Counted { from: 1, upto: 10, bytes: 100 });
        s.deleted("x", 1, 5, 40);
        assert_eq!(s.resume("x", 5, 12).0, Counted { from: 5, upto: 10, bytes: 60 });
        // Deleted behind its back (another leader), or past what was counted.
        assert_eq!(s.resume("x", 7, 12).0, none(7));
        s.deleted("x", 5, 12, 70);
        assert_eq!(s.resume("x", 12, 12).0, none(12));
        // A count that was running when the log was replaced is not saved.
        let (_, t) = s.resume("x", 1, 10);
        s.forget("x");
        s.save("x", Counted { from: 1, upto: 10, bytes: 100 }, t);
        assert_eq!(s.resume("x", 1, 10).0, none(1));
    }
}
