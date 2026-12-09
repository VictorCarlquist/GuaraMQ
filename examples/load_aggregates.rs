//! Phase 2 exit-gate load test: N distinct `AggregateId`s on the `fs_log`
//! connector, measuring append throughput, RSS and boot (recovery) time.
//!
//! cargo run --release --example load_aggregates -- 10000000 /path/to/dir

use guaramq::storage::compression::CompressionPolicy;
use guaramq::storage::connectors::fs_log::segment_manager::{ExchangeLog, SegmentConfig};
use guaramq::storage::traits::NewEvent;
use std::time::Instant;

fn rss_mb() -> f64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    s.lines()
        .find(|l| l.starts_with("VmRSS:"))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse::<f64>().ok())
        .map(|kb| kb / 1024.0)
        .unwrap_or(0.0)
}

fn cfg() -> SegmentConfig {
    SegmentConfig {
        segment_max_bytes: 256 * 1024 * 1024,
        max_open_segments: 128,
        max_batch_raw_bytes: 16 * 1024 * 1024,
        sync_appends: true,
        compression: CompressionPolicy::default(),
        tiering: None,
        idempotency_window_ms: 3_600_000,
    }
}

fn main() {
    let n: u64 = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(1_000_000);
    let dir = std::env::args()
        .nth(2)
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("guaramq-load"));
    let boot_only = std::env::args().nth(3).as_deref() == Some("boot");
    let seg_dir = dir.join("exchanges").join("load").join("segments");
    if !boot_only {
        let _ = std::fs::remove_dir_all(&dir);
        let batch = 2000u64;
        {
            let (log, _) = ExchangeLog::open(&seg_dir, cfg()).unwrap();
            let t = Instant::now();
            let mut i = 0;
            while i < n {
                let evs: Vec<NewEvent> = (i..(i + batch).min(n))
                    .map(|k| NewEvent {
                        timestamp_ms: 0,
                        aggregate_id: Some(format!("agg-{k:010}")),
                        version: Some(1),
                        message_id: None,
                        routing_key: "evento.criado".into(),
                        properties: Default::default(),
                        payload: bytes::Bytes::from_static(br#"{"tipo":"criado","valor":1}"#),
                        dead_letter_copy: false,
                    })
                    .collect();
                i += evs.len() as u64;
                log.append(evs).unwrap();
                if i % 1_000_000 == 0 {
                    println!(
                        "{i} aggregates, {:.0} ev/s, RSS {:.1} MB",
                        i as f64 / t.elapsed().as_secs_f64(),
                        rss_mb()
                    );
                }
            }
            let el = t.elapsed().as_secs_f64();
            println!(
                "append: {n} distinct aggregates in {el:.1}s ({:.0} ev/s), RSS {:.1} MB",
                n as f64 / el,
                rss_mb()
            );
        }
    }
    let before = rss_mb();
    let t = Instant::now();
    let (log, rep) = ExchangeLog::open(&seg_dir, cfg()).unwrap();
    println!(
        "boot/recovery: {:.2}s, {} segments, next_offset {}, RSS {:.1} MB (was {:.1} MB)",
        t.elapsed().as_secs_f64(),
        rep.segments,
        rep.next_offset,
        rss_mb(),
        before
    );
    let probe = format!("agg-{:010}", n / 2);
    let t = Instant::now();
    assert_eq!(log.latest_version(&probe).unwrap(), Some(1));
    println!("version lookup (cold, on-disk index): {:?}", t.elapsed());
    let t = Instant::now();
    let evs = log.read_aggregate(&probe, 1, 10).unwrap();
    assert_eq!(evs.len(), 1);
    println!("ReadAggregate: {:?}", t.elapsed());
}
