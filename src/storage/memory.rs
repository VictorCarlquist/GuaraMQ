//! Memory *circuit breaker*: refuses new publishes while the process
//! anonymous resident memory (RSS without file-backed pages) is above a
//! high watermark.
//!
//! Pending queue pointers live in RAM, so a queue without consumers grows
//! until the process is OOM-killed. The guard turns that into a clear,
//! recoverable error: publishes are refused while RSS is above the
//! watermark and accepted again once consumers drain the queues and RSS
//! falls below [`RELEASE_PCT`] of it.
//!
//! The state is process-wide (one broker per process), so every exchange
//! actor reads it without extra wiring.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// Share of the cgroup memory limit used as the automatic watermark.
pub const AUTO_PCT: u64 = 80;
/// The breaker is released when RSS falls below this share of the
/// watermark (hysteresis, so it does not flap at the edge).
pub const RELEASE_PCT: u64 = 90;

static WATERMARK: AtomicU64 = AtomicU64::new(0);
static RSS: AtomicU64 = AtomicU64::new(0);
static TRIPPED: AtomicBool = AtomicBool::new(false);

/// Resolves the configured value into a watermark in bytes.
///
/// `None` means automatic: [`AUTO_PCT`] of the cgroup memory limit, or
/// disabled when the process has no limit. `Some(0)` disables the guard.
pub fn resolve(configured: Option<u64>) -> u64 {
    match configured {
        Some(v) => v,
        None => cgroup_limit().map(|l| l / 100 * AUTO_PCT).unwrap_or(0),
    }
}

/// Sets the watermark (0 disables) and takes a first sample.
pub fn configure(watermark: u64) {
    WATERMARK.store(watermark, Ordering::Relaxed);
    TRIPPED.store(false, Ordering::Relaxed);
    check_now();
}

/// Watermark in bytes (0 = disabled).
pub fn watermark() -> u64 {
    WATERMARK.load(Ordering::Relaxed)
}

/// Last sampled anonymous RSS in bytes.
pub fn rss_bytes() -> u64 {
    RSS.load(Ordering::Relaxed)
}

pub fn is_tripped() -> bool {
    TRIPPED.load(Ordering::Relaxed)
}

/// Samples RSS and updates the breaker state.
pub fn check_now() {
    let limit = watermark();
    if limit > 0 && rss_bytes() >= limit / 100 * RELEASE_PCT {
        // Near or above the watermark: freed memory may stay in the
        // allocator's arenas, so hand it back to the OS first. Otherwise
        // RSS would not reflect what drained queues released, and the
        // breaker would trip (or stay tripped) on memory nobody uses.
        trim_allocator();
    }
    let Some(rss) = read_rss() else { return };
    RSS.store(rss, Ordering::Relaxed);
    if limit == 0 {
        TRIPPED.store(false, Ordering::Relaxed);
        return;
    }
    let was = is_tripped();
    let trip = next_state(was, rss, limit);
    TRIPPED.store(trip, Ordering::Relaxed);
    if trip && !was {
        tracing::error!(
            rss_bytes = rss,
            watermark_bytes = limit,
            "memory circuit breaker TRIPPED: publishes refused until consumers drain the queues"
        );
    } else if !trip && was {
        tracing::warn!(rss_bytes = rss, watermark_bytes = limit, "memory circuit breaker released");
    }
}

/// Trips at the watermark; once tripped, holds until RSS falls below
/// [`RELEASE_PCT`] of it.
fn next_state(tripped: bool, rss: u64, watermark: u64) -> bool {
    if tripped {
        rss >= watermark / 100 * RELEASE_PCT
    } else {
        rss >= watermark
    }
}

/// Samples memory every `every` on a background task.
pub fn spawn_monitor(every: Duration) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(every);
        loop {
            tick.tick().await;
            let _ = tokio::task::spawn_blocking(check_now).await;
        }
    });
}

/// Anonymous resident memory of this process (heap and stacks), from
/// `/proc/self/status`. File-backed pages (the binary, mmap'd segments)
/// are left out: the kernel can drop them at any time, and counting them
/// would trip the breaker on reads alone. Falls back to `VmRSS` on
/// kernels without `RssAnon`.
fn read_rss() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let field = |name: &str| -> Option<u64> {
        let line = status.lines().find(|l| l.starts_with(name))?;
        line.split_whitespace().nth(1)?.parse::<u64>().ok().map(|kib| kib * 1024)
    };
    field("RssAnon:").or_else(|| field("VmRSS:"))
}

/// Memory limit of the cgroup this process runs in: the smallest
/// `memory.max` along its cgroup v2 path, else the v1 limit.
fn cgroup_limit() -> Option<u64> {
    let read = |p: &str| std::fs::read_to_string(p).ok().and_then(|v| parse_limit(&v));
    let mut best: Option<u64> = None;
    if let Ok(cg) = std::fs::read_to_string("/proc/self/cgroup")
        && let Some(path) = cg.lines().find_map(|l| l.strip_prefix("0::"))
    {
        let mut dir = path.trim_end_matches('/').to_string();
        loop {
            if let Some(l) = read(&format!("/sys/fs/cgroup{dir}/memory.max")) {
                best = Some(best.map_or(l, |b| b.min(l)));
            }
            match dir.rfind('/') {
                Some(i) => dir.truncate(i),
                None => break,
            }
        }
    }
    best.or_else(|| read("/sys/fs/cgroup/memory/memory.limit_in_bytes"))
}

/// Parses a cgroup limit file; "max" and the v1 "unlimited" sentinel
/// (close to `i64::MAX`) mean no limit.
fn parse_limit(v: &str) -> Option<u64> {
    let n: u64 = v.trim().parse().ok()?;
    (n < 1 << 60).then_some(n)
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn trim_allocator() {
    // SAFETY: malloc_trim only releases free heap pages; it has no
    // preconditions.
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn trim_allocator() {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cgroup_limit_parsing() {
        assert_eq!(parse_limit("max\n"), None);
        assert_eq!(parse_limit("9223372036854771712\n"), None);
        assert_eq!(parse_limit("536870912\n"), Some(512 << 20));
        assert_eq!(resolve(Some(0)), 0);
        assert_eq!(resolve(Some(123)), 123);
    }

    #[test]
    fn breaker_has_hysteresis() {
        let w = 1000;
        assert!(!next_state(false, 999, w));
        assert!(next_state(false, 1000, w));
        assert!(next_state(true, 950, w), "holds between 90% and 100%");
        assert!(next_state(true, 900, w));
        assert!(!next_state(true, 899, w));
    }

    #[test]
    fn rss_is_readable() {
        assert!(read_rss().is_some_and(|r| r > 0));
    }
}
