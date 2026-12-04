//! Time series behind the dashboard charts.
//!
//! A sampler records every queue's metrics and every exchange's head every
//! [`INTERVAL`] and keeps the last [`KEEP`] samples (10 minutes), so charts
//! have history as soon as they open — independent of who is watching.
//! Rates (per second) are derived from consecutive counter samples when
//! read; a counter that goes backwards (a group's broker restarted on a new
//! leader) yields no rate for that step instead of a negative one.
//!
//! Memory: ~100 bytes per sample, so ~12 KB per queue or exchange.

use crate::queue::metrics::QueueMetricsSnapshot;
use serde::Serialize;
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::Duration;

pub const INTERVAL: Duration = Duration::from_secs(5);
pub const KEEP: usize = 120;

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct QueueSample {
    pub t: u64,
    pub ready: u64,
    pub unacked: u64,
    pub consumers: u64,
    pub dlq: u64,
    pub active_aggregates: u64,
    pub enqueued_total: u64,
    pub delivered_total: u64,
    pub redelivered_total: u64,
    pub acked_total: u64,
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct ExchangeSample {
    pub t: u64,
    pub head: u64,
}

#[derive(Default)]
pub struct Stats {
    queues: Mutex<HashMap<String, VecDeque<QueueSample>>>,
    exchanges: Mutex<HashMap<String, VecDeque<ExchangeSample>>>,
    overall: Mutex<VecDeque<(QueueSample, ExchangeSample)>>,
}

fn push<T>(q: &mut VecDeque<T>, v: T) {
    if q.len() >= KEEP {
        q.pop_front();
    }
    q.push_back(v);
}

/// Per-second rate between two counter readings (None if it went backwards).
fn rate(prev: u64, cur: u64, dt_ms: u64) -> Option<f64> {
    (cur >= prev && dt_ms > 0).then(|| (cur - prev) as f64 * 1000.0 / dt_ms as f64)
}

impl Stats {
    pub fn record(&self, t: u64, queues: Vec<QueueMetricsSnapshot>, exchanges: Vec<(String, u64)>) {
        let mut total = QueueSample {
            t,
            ..Default::default()
        };
        {
            let mut map = self.queues.lock().unwrap();
            map.retain(|name, _| queues.iter().any(|q| &q.queue == name));
            for m in queues {
                let s = QueueSample {
                    t,
                    ready: m.messages_ready,
                    unacked: m.in_flight,
                    consumers: m.consumers,
                    dlq: m.dlq_pointers,
                    active_aggregates: m.active_aggregates,
                    enqueued_total: m.enqueued_total,
                    delivered_total: m.delivered_total,
                    redelivered_total: m.redelivered_total,
                    acked_total: m.acked_total,
                };
                total.ready += s.ready;
                total.unacked += s.unacked;
                total.consumers += s.consumers;
                total.dlq += s.dlq;
                total.active_aggregates += s.active_aggregates;
                total.enqueued_total += s.enqueued_total;
                total.delivered_total += s.delivered_total;
                total.redelivered_total += s.redelivered_total;
                total.acked_total += s.acked_total;
                push(map.entry(m.queue).or_default(), s);
            }
        }
        let mut heads = ExchangeSample { t, head: 0 };
        {
            let mut map = self.exchanges.lock().unwrap();
            map.retain(|name, _| exchanges.iter().any(|(x, _)| x == name));
            for (x, head) in exchanges {
                heads.head += head;
                push(map.entry(x).or_default(), ExchangeSample { t, head });
            }
        }
        push(&mut self.overall.lock().unwrap(), (total, heads));
    }

    fn queue_series(samples: &[QueueSample]) -> Vec<serde_json::Value> {
        samples
            .windows(2)
            .map(|w| {
                let (p, c) = (w[0], w[1]);
                let dt = c.t.saturating_sub(p.t);
                serde_json::json!({
                    "t": c.t,
                    "ready": c.ready,
                    "unacked": c.unacked,
                    "total": c.ready + c.unacked,
                    "consumers": c.consumers,
                    "dlq": c.dlq,
                    "active_aggregates": c.active_aggregates,
                    "publish": rate(p.enqueued_total, c.enqueued_total, dt),
                    "deliver": rate(p.delivered_total, c.delivered_total, dt),
                    "redeliver": rate(p.redelivered_total, c.redelivered_total, dt),
                    "ack": rate(p.acked_total, c.acked_total, dt),
                })
            })
            .collect()
    }

    fn exchange_series(samples: &[ExchangeSample]) -> Vec<serde_json::Value> {
        samples
            .windows(2)
            .map(|w| {
                let (p, c) = (w[0], w[1]);
                serde_json::json!({
                    "t": c.t,
                    "head": c.head,
                    "publish": rate(p.head, c.head, c.t.saturating_sub(p.t)),
                })
            })
            .collect()
    }

    pub fn queue(&self, name: &str) -> Option<Vec<serde_json::Value>> {
        let map = self.queues.lock().unwrap();
        let q = map.get(name)?;
        Some(Self::queue_series(&q.iter().copied().collect::<Vec<_>>()))
    }

    pub fn exchange(&self, name: &str) -> Option<Vec<serde_json::Value>> {
        let map = self.exchanges.lock().unwrap();
        let q = map.get(name)?;
        Some(Self::exchange_series(&q.iter().copied().collect::<Vec<_>>()))
    }

    /// Totals over every queue, plus the publish rate into all exchanges.
    pub fn overall(&self) -> Vec<serde_json::Value> {
        let all: Vec<(QueueSample, ExchangeSample)> = self.overall.lock().unwrap().iter().copied().collect();
        let queues: Vec<QueueSample> = all.iter().map(|(q, _)| *q).collect();
        let heads: Vec<ExchangeSample> = all.iter().map(|(_, x)| *x).collect();
        Self::queue_series(&queues)
            .into_iter()
            .zip(Self::exchange_series(&heads))
            .map(|(mut q, x)| {
                q["exchange_publish"] = x["publish"].clone();
                q
            })
            .collect()
    }

    /// Latest rates of every queue and exchange (list views).
    pub fn latest(&self) -> serde_json::Value {
        let last = |s: Vec<serde_json::Value>| s.last().cloned().unwrap_or(serde_json::Value::Null);
        let queues: serde_json::Map<String, serde_json::Value> = self
            .queues
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| {
                let tail: Vec<QueueSample> = v.iter().rev().take(2).rev().copied().collect();
                (k.clone(), last(Self::queue_series(&tail)))
            })
            .collect();
        let exchanges: serde_json::Map<String, serde_json::Value> = self
            .exchanges
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| {
                let tail: Vec<ExchangeSample> = v.iter().rev().take(2).rev().copied().collect();
                (k.clone(), last(Self::exchange_series(&tail)))
            })
            .collect();
        serde_json::json!({"queues": queues, "exchanges": exchanges})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(q: &str, ready: u64, enq: u64, acked: u64) -> QueueMetricsSnapshot {
        QueueMetricsSnapshot {
            queue: q.into(),
            active_aggregates: 0,
            in_flight: 1,
            quarantined: 0,
            draining: 0,
            messages_ready: ready,
            consumers: 1,
            max_aggregate_depth: 0,
            dlq_pointers: 0,
            delivered_total: acked,
            acked_total: acked,
            dead_lettered_total: 0,
            enqueued_total: enq,
            redelivered_total: 0,
            paged_out: 0,
        }
    }

    #[test]
    fn rates_window_and_counter_resets() {
        let s = Stats::default();
        s.record(0, vec![m("q", 5, 100, 50)], vec![("x".into(), 1000)]);
        s.record(5000, vec![m("q", 7, 150, 60)], vec![("x".into(), 1250)]);
        s.record(10_000, vec![m("q", 2, 10, 5)], vec![("x".into(), 1300)]); // reset
        let q = s.queue("q").unwrap();
        assert_eq!(q.len(), 2);
        assert_eq!(q[0]["publish"], 10.0);
        assert_eq!(q[0]["ack"], 2.0);
        assert_eq!(q[0]["total"], 8);
        assert!(q[1]["publish"].is_null(), "counter went backwards: no rate");
        let x = s.exchange("x").unwrap();
        assert_eq!(x[0]["publish"], 50.0);
        assert_eq!(s.overall()[0]["exchange_publish"], 50.0);
        // Removed queues are forgotten; the window is bounded.
        s.record(15_000, vec![], vec![]);
        assert!(s.queue("q").is_none());
        for i in 0..(KEEP as u64 + 10) {
            s.record(20_000 + i * 5000, vec![m("q", 1, i, i)], vec![]);
        }
        assert_eq!(s.queue("q").unwrap().len(), KEEP - 1);
    }
}
