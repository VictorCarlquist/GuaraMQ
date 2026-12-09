//! Pluggable storage layer (*Ports & Adapters*), disk monitoring
//! (*circuit breaker*) and on-disk naming utilities.

pub mod cold_compactor;
pub mod memory;
pub mod compression;
pub mod connectors;
pub mod io_lanes;
pub mod payload_serde;
pub mod s3;
pub mod traits;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::Duration;

/// Converts an exchange/queue name into a safe directory name
/// (`[A-Za-z0-9._-]` kept, other bytes as `%XX`).
pub fn fs_name(name: &str) -> String {
    if name.is_empty() {
        return "%default".to_string();
    }
    let mut out = String::with_capacity(name.len());
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || (b == b'.' && !out.is_empty()) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Percentage points below `--disk-circuit-breaker-pct` from which disk
/// usage counts as near the limit (see [`disk_near_limit`]).
pub const DISK_HEADROOM_PCT: u8 = 5;

static DISK_NEAR_LIMIT: AtomicBool = AtomicBool::new(false);

/// Whether the data volume is within [`DISK_HEADROOM_PCT`] of the disk
/// circuit breaker (or past it). Caches that live on that volume, such as
/// the tiered-segment cache, keep only what is in use while this holds.
pub fn disk_near_limit() -> bool {
    DISK_NEAR_LIMIT.load(Ordering::Relaxed)
}

/// Disk *circuit breaker*: blocks new publishes when space or inode usage
/// of the volume reaches `x-disk-circuit-breaker-pct`.
#[derive(Debug)]
pub struct DiskGuard {
    path: PathBuf,
    threshold_pct: u8,
    tripped: AtomicBool,
    last_usage_pct: AtomicU8,
}

impl DiskGuard {
    pub fn new(path: impl Into<PathBuf>, threshold_pct: u8) -> Arc<Self> {
        Arc::new(Self {
            path: path.into(),
            threshold_pct,
            tripped: AtomicBool::new(false),
            last_usage_pct: AtomicU8::new(0),
        })
    }

    /// Disabled guard (tests).
    pub fn disabled() -> Arc<Self> {
        Self::new(PathBuf::new(), 101)
    }

    pub fn is_tripped(&self) -> bool {
        self.tripped.load(Ordering::Relaxed)
    }

    pub fn usage_pct(&self) -> u8 {
        self.last_usage_pct.load(Ordering::Relaxed)
    }

    /// Forces the state (chaos tests / administration).
    pub fn force(&self, tripped: bool) {
        self.tripped.store(tripped, Ordering::Relaxed);
    }

    pub fn check_now(&self) {
        if self.threshold_pct > 100 {
            return;
        }
        if let Some(pct) = usage_pct(&self.path) {
            self.last_usage_pct.store(pct, Ordering::Relaxed);
            let trip = pct >= self.threshold_pct;
            DISK_NEAR_LIMIT.store(
                pct.saturating_add(DISK_HEADROOM_PCT) >= self.threshold_pct,
                Ordering::Relaxed,
            );
            let was = self.tripped.swap(trip, Ordering::Relaxed);
            if trip && !was {
                tracing::error!(
                    usage_pct = pct,
                    threshold = self.threshold_pct,
                    "circuit breaker de disco ACIONADO: publicações bloqueadas"
                );
            } else if !trip && was {
                tracing::warn!(usage_pct = pct, "circuit breaker de disco liberado");
            }
        }
    }

    pub fn spawn_monitor(self: &Arc<Self>, every: Duration) {
        let me = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(every);
            loop {
                tick.tick().await;
                let g = me.clone();
                let _ = tokio::task::spawn_blocking(move || g.check_now()).await;
            }
        });
    }
}

/// Highest percentage between block and inode usage.
fn usage_pct(path: &Path) -> Option<u8> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let c = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c` is a valid C string and `st` is a correctly sized buffer.
    let rc = unsafe { libc::statvfs(c.as_ptr(), &mut st) };
    if rc != 0 {
        return None;
    }
    let pct = |total: u64, free: u64| -> u64 {
        (total.saturating_sub(free) * 100)
            .checked_div(total)
            .unwrap_or(0)
    };
    let blocks = pct(st.f_blocks as u64, st.f_bavail as u64);
    let inodes = pct(st.f_files as u64, st.f_favail as u64);
    Some(blocks.max(inodes).min(100) as u8)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fs_names_are_safe() {
        assert_eq!(fs_name("pedidos.log"), "pedidos.log");
        assert_eq!(fs_name(""), "%default");
        assert_eq!(fs_name("../x"), "%2E.%2Fx");
        assert_eq!(fs_name("a/b c"), "a%2Fb%20c");
        assert_eq!(fs_name(".hidden"), "%2Ehidden");
    }
}

/// Token-bucket I/O throttle for historical readers (`x-replay-io-limit-mbps`),
/// protecting the producers' hot path from replay storms.
#[derive(Debug)]
pub struct IoThrottle {
    bytes_per_sec: u64,
    /// Never held across an await, so both paths can share it.
    state: std::sync::Mutex<(f64, tokio::time::Instant)>,
}

impl IoThrottle {
    /// `mbps = 0` disables throttling.
    pub fn new(mbps: u64) -> Arc<Self> {
        let rate = mbps * 1024 * 1024;
        Arc::new(Self {
            bytes_per_sec: rate,
            state: std::sync::Mutex::new((rate as f64, tokio::time::Instant::now())),
        })
    }

    pub fn unlimited() -> Arc<Self> {
        Self::new(0)
    }

    /// [`IoThrottle::consume`] for blocking code (segment downloads from S3,
    /// which run in `spawn_blocking`): sleeps the calling thread.
    pub fn consume_blocking(&self, bytes: u64) {
        if self.bytes_per_sec == 0 || bytes == 0 {
            return;
        }
        let wait = self.reserve(bytes, &mut self.state.lock().unwrap());
        if wait > 0.0 {
            std::thread::sleep(Duration::from_secs_f64(wait));
        }
    }

    /// Takes `bytes` from the bucket; returns how long to wait, in seconds.
    fn reserve(&self, bytes: u64, st: &mut (f64, tokio::time::Instant)) -> f64 {
        let rate = self.bytes_per_sec as f64;
        let now = tokio::time::Instant::now();
        let elapsed = now.duration_since(st.1).as_secs_f64();
        st.0 = (st.0 + elapsed * rate).min(rate);
        st.1 = now;
        st.0 -= bytes as f64;
        if st.0 < 0.0 { -st.0 / rate } else { 0.0 }
    }

    /// Waits until `bytes` may be consumed.
    pub async fn consume(&self, bytes: u64) {
        if self.bytes_per_sec == 0 || bytes == 0 {
            return;
        }
        let wait = self.reserve(bytes, &mut self.state.lock().unwrap());
        if wait > 0.0 {
            tokio::time::sleep(Duration::from_secs_f64(wait)).await;
        }
    }
}

#[cfg(test)]
mod throttle_tests {
    use super::*;

    #[tokio::test]
    async fn throttle_limits_rate() {
        let t = IoThrottle::new(1); // 1 MB/s, bucket starts full
        let start = tokio::time::Instant::now();
        t.consume(1024 * 1024).await;
        t.consume(512 * 1024).await;
        let el = start.elapsed().as_secs_f64();
        assert!((0.45..1.5).contains(&el), "elapsed {el}");
        let b = IoThrottle::new(1);
        let s1 = std::time::Instant::now();
        tokio::task::spawn_blocking(move || {
            b.consume_blocking(1024 * 1024);
            b.consume_blocking(512 * 1024);
        })
        .await
        .unwrap();
        let el = s1.elapsed().as_secs_f64();
        assert!((0.45..1.5).contains(&el), "blocking elapsed {el}");
        let u = IoThrottle::unlimited();
        let s2 = tokio::time::Instant::now();
        u.consume(u64::MAX / 2).await;
        assert!(s2.elapsed().as_millis() < 50);
    }
}
