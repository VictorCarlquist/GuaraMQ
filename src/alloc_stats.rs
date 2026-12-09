//! Heap allocation counters for benchmarks (`--features alloc-stats`).
//!
//! With the feature on, a counting global allocator wraps the system one and
//! `/metrics` reports `broker_alloc_calls_total` and
//! `broker_alloc_bytes_total`. Divided by the messages published or delivered
//! in a run, they give allocations and bytes per message
//! (`bench/alloc_profile.py`). Off by default: production builds keep the
//! plain system allocator.

#[cfg(feature = "alloc-stats")]
mod counting {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicU64, Ordering};

    pub static CALLS: AtomicU64 = AtomicU64::new(0);
    pub static BYTES: AtomicU64 = AtomicU64::new(0);

    pub struct Counting;

    // SAFETY: forwards every call to the system allocator unchanged.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            CALLS.fetch_add(1, Ordering::Relaxed);
            BYTES.fetch_add(l.size() as u64, Ordering::Relaxed);
            unsafe { System.alloc(l) }
        }
        unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
            CALLS.fetch_add(1, Ordering::Relaxed);
            BYTES.fetch_add(l.size() as u64, Ordering::Relaxed);
            unsafe { System.alloc_zeroed(l) }
        }
        unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
            CALLS.fetch_add(1, Ordering::Relaxed);
            BYTES.fetch_add(new.saturating_sub(l.size()) as u64, Ordering::Relaxed);
            unsafe { System.realloc(p, l, new) }
        }
        unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
            unsafe { System.dealloc(p, l) }
        }
    }

    #[global_allocator]
    static GLOBAL: Counting = Counting;
}

/// Prometheus lines for the counters (nothing without the feature).
pub fn write_metrics(out: &mut String) {
    #[cfg(feature = "alloc-stats")]
    {
        use std::fmt::Write;
        use std::sync::atomic::Ordering;
        for (name, v) in [
            ("broker_alloc_calls_total", counting::CALLS.load(Ordering::Relaxed)),
            ("broker_alloc_bytes_total", counting::BYTES.load(Ordering::Relaxed)),
        ] {
            let _ = writeln!(out, "# TYPE {name} counter\n{name} {v}");
        }
    }
    let _ = out;
}
