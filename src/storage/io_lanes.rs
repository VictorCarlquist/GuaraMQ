//! I/O isolation between writes and reads.
//!
//! - **Write lane**: appends, fsyncs and other writes of the event log, the
//!   queue WAL and the Raft log run on a dedicated pool of threads, so they
//!   never wait for a thread behind reads on tokio's shared blocking pool.
//! - **Read lanes**: every storage read takes a permit from one of two
//!   semaphores before it runs. The *tail* lane serves reads near the head of
//!   a log (live deliveries, publish-path lookups) and has a large budget; the
//!   *historical* lane serves everything older (replays, catch-up of lagging
//!   queues, tiered segments downloaded from S3) and has a small one. A storm
//!   of replays then queues on its own permits instead of taking the CPU,
//!   threads and disk that the write path and tail deliveries need.
//!
//! Permits are held for one storage operation only and never nested, so the
//! lanes cannot deadlock. tokio semaphores are FIFO-fair. The budgets are per
//! process: every exchange (and every Multi-Raft group) shares them.
//! `IoThrottle` still bounds the bandwidth of replays and downloads.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Instant;
use tokio::sync::Semaphore;

/// Which read budget a read takes its permit from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    Tail,
    Historical,
}

/// Lane sizes. `0` read permits means unlimited.
#[derive(Clone, Copy, Debug)]
pub struct LaneConfig {
    pub write_threads: usize,
    pub tail_reads: usize,
    pub historical_reads: usize,
}

impl Default for LaneConfig {
    fn default() -> Self {
        Self { write_threads: 512, tail_reads: 128, historical_reads: default_historical_reads() }
    }
}

/// One historical read per four CPUs (at least one): a replay storm then
/// keeps at most a quarter of the machine busy. `available_parallelism`
/// honours cgroup CPU quotas, so a pod limited to 2 CPUs gets 1.
pub fn default_historical_reads() -> usize {
    std::thread::available_parallelism().map_or(1, |n| (n.get() / 4).max(1))
}

/// Upper bounds (seconds) of the wait-time histogram buckets.
const BUCKETS: [f64; 10] = [0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 30.0];

#[derive(Default)]
struct Histogram {
    buckets: [AtomicU64; BUCKETS.len()],
    count: AtomicU64,
    sum_micros: AtomicU64,
}

impl Histogram {
    fn observe(&self, secs: f64) {
        for (i, le) in BUCKETS.iter().enumerate() {
            if secs <= *le {
                self.buckets[i].fetch_add(1, Ordering::Relaxed);
            }
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_micros.fetch_add((secs * 1e6) as u64, Ordering::Relaxed);
    }

    fn write(&self, out: &mut String, name: &str, labels: &str) {
        use std::fmt::Write;
        let sep = if labels.is_empty() { "" } else { "," };
        for (i, le) in BUCKETS.iter().enumerate() {
            let _ = writeln!(out, "{name}_bucket{{{labels}{sep}le=\"{le}\"}} {}", self.buckets[i].load(Ordering::Relaxed));
        }
        let count = self.count.load(Ordering::Relaxed);
        let _ = writeln!(out, "{name}_bucket{{{labels}{sep}le=\"+Inf\"}} {count}");
        let braces = if labels.is_empty() { String::new() } else { format!("{{{labels}}}") };
        let sum = self.sum_micros.load(Ordering::Relaxed) as f64 / 1e6;
        let _ = writeln!(out, "{name}_sum{braces} {sum}\n{name}_count{braces} {count}");
    }
}

struct ReadLane {
    name: &'static str,
    limit: usize,
    sem: Option<Semaphore>,
    in_flight: AtomicU64,
    waiting: AtomicU64,
    /// Reads that found no permit free.
    waited: AtomicU64,
    total: AtomicU64,
    wait: Histogram,
}

impl ReadLane {
    fn new(name: &'static str, limit: usize) -> Self {
        Self {
            name,
            limit,
            sem: (limit > 0).then(|| Semaphore::new(limit)),
            in_flight: AtomicU64::new(0),
            waiting: AtomicU64::new(0),
            waited: AtomicU64::new(0),
            total: AtomicU64::new(0),
            wait: Histogram::default(),
        }
    }
}

struct Lanes {
    cfg: LaneConfig,
    writer: tokio::runtime::Runtime,
    tail: ReadLane,
    historical: ReadLane,
    writes_in_flight: AtomicU64,
    writes_total: AtomicU64,
    write_queue: Histogram,
}

static LANES: OnceLock<Lanes> = OnceLock::new();

fn build(cfg: LaneConfig) -> Lanes {
    // A runtime used only for its blocking pool: its threads run nothing but
    // writes. It lives in a static and is never dropped.
    let writer = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(cfg.write_threads.max(1))
        .thread_name("gmq-io-write")
        .build()
        .expect("I/O write runtime");
    Lanes {
        cfg,
        writer,
        tail: ReadLane::new("tail", cfg.tail_reads),
        historical: ReadLane::new("historical", cfg.historical_reads),
        writes_in_flight: AtomicU64::new(0),
        writes_total: AtomicU64::new(0),
        write_queue: Histogram::default(),
    }
}

fn lanes() -> &'static Lanes {
    LANES.get_or_init(|| build(LaneConfig::default()))
}

/// Sizes the lanes. Call once at startup, before any storage I/O; returns
/// `false` (keeping the current sizes) if the lanes are already in use.
pub fn configure(cfg: LaneConfig) -> bool {
    let mut fresh = false;
    LANES.get_or_init(|| {
        fresh = true;
        build(cfg)
    });
    fresh
}

/// Current lane sizes.
pub fn config() -> LaneConfig {
    lanes().cfg
}

/// Error of a storage task that panicked or was cancelled.
#[derive(Debug)]
pub struct TaskFailed(pub String);

impl std::fmt::Display for TaskFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "tarefa de I/O falhou: {}", self.0)
    }
}

struct Counter<'a>(&'a AtomicU64);

impl<'a> Counter<'a> {
    fn inc(c: &'a AtomicU64) -> Self {
        c.fetch_add(1, Ordering::Relaxed);
        Self(c)
    }
}

impl Drop for Counter<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Runs a blocking write on the dedicated write threads.
pub async fn write<T, F>(f: F) -> Result<T, TaskFailed>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let l = lanes();
    l.writes_total.fetch_add(1, Ordering::Relaxed);
    let queued = Instant::now();
    l.writer
        .handle()
        .spawn_blocking(move || {
            let l = lanes();
            l.write_queue.observe(queued.elapsed().as_secs_f64());
            let _busy = Counter::inc(&l.writes_in_flight);
            f()
        })
        .await
        .map_err(|e| TaskFailed(e.to_string()))
}

/// Runs a blocking read on tokio's blocking pool once `lane` grants a permit.
///
/// The permit moves into the blocking task: if the caller goes away while the
/// read runs (a consumer disconnects), the permit is released when the read
/// actually finishes, so the lane never admits more reads than its budget.
pub async fn read<T, F>(lane: Lane, f: F) -> Result<T, TaskFailed>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let l = lanes();
    let rl = match lane {
        Lane::Tail => &l.tail,
        Lane::Historical => &l.historical,
    };
    rl.total.fetch_add(1, Ordering::Relaxed);
    let permit = match &rl.sem {
        Some(sem) => {
            let t0 = Instant::now();
            let permit = match sem.try_acquire() {
                Ok(p) => p,
                Err(_) => {
                    rl.waited.fetch_add(1, Ordering::Relaxed);
                    let _waiting = Counter::inc(&rl.waiting);
                    sem.acquire().await.map_err(|e| TaskFailed(e.to_string()))?
                }
            };
            rl.wait.observe(t0.elapsed().as_secs_f64());
            Some(permit)
        }
        None => None,
    };
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _busy = Counter::inc(&rl.in_flight);
        f()
    })
    .await
    .map_err(|e| TaskFailed(e.to_string()))
}

/// Point-in-time view of one read lane.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LaneStats {
    pub limit: usize,
    pub in_flight: u64,
    pub waiting: u64,
    pub total: u64,
    pub available: usize,
}

pub fn stats(lane: Lane) -> LaneStats {
    let l = lanes();
    let rl = match lane {
        Lane::Tail => &l.tail,
        Lane::Historical => &l.historical,
    };
    LaneStats {
        limit: rl.limit,
        in_flight: rl.in_flight.load(Ordering::Relaxed),
        waiting: rl.waiting.load(Ordering::Relaxed),
        total: rl.total.load(Ordering::Relaxed),
        available: rl.sem.as_ref().map_or(usize::MAX, |s| s.available_permits()),
    }
}

/// Prometheus text for the lanes.
pub fn write_metrics(out: &mut String) {
    use std::fmt::Write;
    let l = lanes();
    let read_lanes = [&l.tail, &l.historical];
    for (name, kind, get) in [
        ("broker_storage_read_permits", "gauge", (|r: &ReadLane| r.limit as u64) as fn(&ReadLane) -> u64),
        ("broker_storage_reads_in_flight", "gauge", |r: &ReadLane| r.in_flight.load(Ordering::Relaxed)),
        ("broker_storage_reads_waiting", "gauge", |r: &ReadLane| r.waiting.load(Ordering::Relaxed)),
        ("broker_storage_reads_waited_total", "counter", |r: &ReadLane| r.waited.load(Ordering::Relaxed)),
        ("broker_storage_reads_total", "counter", |r: &ReadLane| r.total.load(Ordering::Relaxed)),
    ] {
        let _ = writeln!(out, "# TYPE {name} {kind}");
        for r in read_lanes {
            let _ = writeln!(out, "{name}{{lane=\"{}\"}} {}", r.name, get(r));
        }
    }
    let _ = writeln!(out, "# TYPE broker_storage_read_wait_seconds histogram");
    for r in read_lanes {
        r.wait.write(out, "broker_storage_read_wait_seconds", &format!("lane=\"{}\"", r.name));
    }
    for (name, kind, v) in [
        ("broker_storage_write_threads", "gauge", l.cfg.write_threads as u64),
        ("broker_storage_writes_in_flight", "gauge", l.writes_in_flight.load(Ordering::Relaxed)),
        ("broker_storage_writes_total", "counter", l.writes_total.load(Ordering::Relaxed)),
    ] {
        let _ = writeln!(out, "# TYPE {name} {kind}\n{name} {v}");
    }
    let _ = writeln!(out, "# TYPE broker_storage_write_queue_seconds histogram");
    l.write_queue.write(out, "broker_storage_write_queue_seconds", "");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    // The lanes are process-wide: these tests use the defaults
    // (historical = CPUs / 4) and take turns on them.
    static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn historical_lane_never_exceeds_its_budget() {
        let _serial = SERIAL.lock().await;
        let limit = config().historical_reads as u64;
        let peak = Arc::new(AtomicU64::new(0));
        let now = Arc::new(AtomicU64::new(0));
        let mut tasks = Vec::new();
        for _ in 0..(limit * 6) {
            let (peak, now) = (peak.clone(), now.clone());
            tasks.push(tokio::spawn(read(Lane::Historical, move || {
                let n = now.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(n, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(20));
                now.fetch_sub(1, Ordering::SeqCst);
            })));
        }
        for t in tasks {
            t.await.unwrap().unwrap();
        }
        assert!(peak.load(Ordering::SeqCst) <= limit, "peak {} > {limit}", peak.load(Ordering::SeqCst));
        assert!(peak.load(Ordering::SeqCst) >= 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancelled_reads_give_their_permits_back() {
        let _serial = SERIAL.lock().await;
        let limit = config().historical_reads;
        // Callers that go away while waiting or while the read runs.
        let mut tasks = Vec::new();
        for _ in 0..(limit * 3) {
            tasks.push(tokio::spawn(read(Lane::Historical, || std::thread::sleep(Duration::from_millis(30)))));
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        for t in &tasks {
            t.abort();
        }
        // Every permit comes back once the running reads finish.
        let deadline = Instant::now() + Duration::from_secs(5);
        while stats(Lane::Historical).available < limit {
            assert!(Instant::now() < deadline, "permits leaked: {:?}", stats(Lane::Historical));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let r = read(Lane::Historical, || 7).await.unwrap();
        assert_eq!(r, 7);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn writes_do_not_wait_behind_a_full_read_lane() {
        let _serial = SERIAL.lock().await;
        let limit = config().historical_reads;
        let gate = Arc::new(std::sync::Barrier::new(limit + 1));
        let mut readers = Vec::new();
        for _ in 0..limit {
            let g = gate.clone();
            readers.push(tokio::spawn(read(Lane::Historical, move || {
                g.wait();
            })));
        }
        // Every historical permit is busy and more reads are queued.
        let queued = tokio::spawn(read(Lane::Historical, || ()));
        while stats(Lane::Historical).available > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let name = tokio::time::timeout(Duration::from_secs(2), write(|| std::thread::current().name().map(str::to_owned)))
            .await
            .expect("a write waited behind reads")
            .unwrap();
        assert_eq!(name.as_deref(), Some("gmq-io-write"));
        gate.wait();
        for r in readers {
            r.await.unwrap().unwrap();
        }
        queued.await.unwrap().unwrap();
    }

    #[test]
    fn metrics_render_every_lane() {
        let mut out = String::new();
        write_metrics(&mut out);
        for needle in [
            "broker_storage_reads_in_flight{lane=\"tail\"}",
            "broker_storage_reads_waiting{lane=\"historical\"}",
            "broker_storage_reads_waited_total{lane=\"historical\"}",
            "broker_storage_read_wait_seconds_bucket{lane=\"historical\",le=\"+Inf\"}",
            "broker_storage_read_wait_seconds_count{lane=\"tail\"}",
            "broker_storage_writes_in_flight ",
            "broker_storage_write_queue_seconds_count ",
        ] {
            assert!(out.contains(needle), "missing {needle} in\n{out}");
        }
    }
}
