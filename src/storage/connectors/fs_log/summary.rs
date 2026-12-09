//! Segment summaries (`{base}.sum`): a small, self-validating description of
//! a closed segment, written when the segment is rotated.
//!
//! It lets the broker boot, detect holes and rebuild the aggregate index
//! (versions per `AggregateId`) without reading the segment itself — which
//! may be gigabytes on local disk or tiered to S3. Summaries describe the
//! *records*, not the file bytes, so cold recompression keeps them valid.
//!
//! Layout: `b"GMQS"` | format `u8` | CRC32 of the payload `u32 LE` |
//! payload length `u32 LE` | payload (postcard of [`SegmentSummary`]).
//! Written to a temporary file, fsynced, renamed and the directory fsynced.

use crate::storage::traits::{NewEvent, StorageError, StoredEvent};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 4] = b"GMQS";
const FORMAT: u8 = 1;
const HEADER: usize = 4 + 1 + 4 + 4;

/// Versions an aggregate went through inside one segment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AggregateRange {
    pub aggregate_id: String,
    pub first_version: u64,
    pub last_version: u64,
    pub last_offset: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentSummary {
    pub base_offset: u64,
    /// Last offset of the segment (inclusive).
    pub last_offset: u64,
    pub events: u64,
    pub min_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub dead_letter_copies: u64,
    pub aggregate_less: u64,
    /// Sorted by `aggregate_id`.
    pub aggregates: Vec<AggregateRange>,
}

pub fn path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.sum"))
}

/// Encodes a summary with its header and checksum.
pub fn encode(s: &SegmentSummary) -> Result<Vec<u8>, StorageError> {
    let payload = postcard::to_stdvec(s).map_err(|e| StorageError::Codec(e.to_string()))?;
    let mut out = Vec::with_capacity(HEADER + payload.len());
    out.extend_from_slice(MAGIC);
    out.push(FORMAT);
    out.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&payload);
    Ok(out)
}

/// Decodes and validates (magic, format, length, CRC32).
pub fn decode(bytes: &[u8]) -> Result<SegmentSummary, String> {
    if bytes.len() < HEADER || &bytes[..4] != MAGIC {
        return Err("bad magic".into());
    }
    if bytes[4] != FORMAT {
        return Err(format!("unknown summary format {}", bytes[4]));
    }
    let crc = u32::from_le_bytes(bytes[5..9].try_into().unwrap());
    let len = u32::from_le_bytes(bytes[9..13].try_into().unwrap()) as usize;
    let payload = bytes.get(HEADER..HEADER + len).ok_or("truncated")?;
    if bytes.len() != HEADER + len {
        return Err("trailing bytes".into());
    }
    if crc32fast::hash(payload) != crc {
        return Err("CRC32 mismatch".into());
    }
    postcard::from_bytes(payload).map_err(|e| e.to_string())
}

/// Reads the summary of segment `base`: `Ok(None)` if absent, `Err` if
/// present but unusable (corrupt, or describing another segment).
pub fn read(dir: &Path, base: u64) -> Result<Option<SegmentSummary>, String> {
    let bytes = match fs::read(path(dir, base)) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.to_string()),
    };
    let s = decode(&bytes)?;
    if s.base_offset != base || s.last_offset < s.base_offset {
        return Err(format!(
            "summary describes offsets {}..={}, not segment {base}",
            s.base_offset, s.last_offset
        ));
    }
    Ok(Some(s))
}

/// Crash-safe write: temporary file + fsync + rename + directory fsync.
pub fn write(dir: &Path, s: &SegmentSummary) -> Result<(), StorageError> {
    let bytes = encode(s)?;
    let final_path = path(dir, s.base_offset);
    let tmp = final_path.with_extension("sum.tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, &final_path)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Accumulates the summary of the segment being written (or scanned).
#[derive(Debug, Default, Clone)]
pub struct SummaryBuilder {
    base_offset: u64,
    last_offset: u64,
    events: u64,
    min_ts: u64,
    max_ts: u64,
    dead_letter_copies: u64,
    aggregate_less: u64,
    aggregates: HashMap<String, (u64, u64, u64)>,
}

impl SummaryBuilder {
    pub fn new(base_offset: u64) -> Self {
        Self {
            base_offset,
            min_ts: u64::MAX,
            ..Default::default()
        }
    }

    pub fn is_empty(&self) -> bool {
        self.events == 0
    }

    fn add_parts(
        &mut self,
        offset: u64,
        timestamp_ms: u64,
        aggregate_id: Option<&String>,
        version: Option<u64>,
        dead_letter_copy: bool,
    ) {
        self.events += 1;
        self.last_offset = self.last_offset.max(offset);
        self.min_ts = self.min_ts.min(timestamp_ms);
        self.max_ts = self.max_ts.max(timestamp_ms);
        if dead_letter_copy {
            self.dead_letter_copies += 1;
            return;
        }
        match (aggregate_id, version) {
            (Some(a), Some(v)) => {
                let e = self.aggregates.entry(a.clone()).or_insert((v, v, offset));
                e.0 = e.0.min(v);
                if v >= e.1 {
                    e.1 = v;
                    e.2 = offset;
                }
            }
            _ => self.aggregate_less += 1,
        }
    }

    pub fn add_stored(&mut self, e: &StoredEvent) {
        self.add_parts(
            e.global_offset,
            e.timestamp_ms,
            e.aggregate_id.as_ref(),
            e.version,
            e.dead_letter_copy,
        );
    }

    pub fn add_new(&mut self, offset: u64, e: &NewEvent) {
        self.add_parts(
            offset,
            e.timestamp_ms,
            e.aggregate_id.as_ref(),
            e.version,
            e.dead_letter_copy,
        );
    }

    pub fn finish(&self) -> SegmentSummary {
        let mut aggregates: Vec<AggregateRange> = self
            .aggregates
            .iter()
            .map(|(a, &(first, last, off))| AggregateRange {
                aggregate_id: a.clone(),
                first_version: first,
                last_version: last,
                last_offset: off,
            })
            .collect();
        aggregates.sort_by(|x, y| x.aggregate_id.cmp(&y.aggregate_id));
        SegmentSummary {
            base_offset: self.base_offset,
            last_offset: self.last_offset,
            events: self.events,
            min_timestamp_ms: if self.events == 0 { 0 } else { self.min_ts },
            max_timestamp_ms: self.max_ts,
            dead_letter_copies: self.dead_letter_copies,
            aggregate_less: self.aggregate_less,
            aggregates,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(off: u64, agg: Option<&str>, v: Option<u64>, ts: u64) -> StoredEvent {
        StoredEvent {
            global_offset: off,
            timestamp_ms: ts,
            aggregate_id: agg.map(str::to_string),
            version: v,
            message_id: None,
            routing_key: "k".into(),
            properties: Default::default(),
            payload: bytes::Bytes::new(),
            dead_letter_copy: false,
        }
    }

    #[test]
    fn builder_tracks_ranges_and_roundtrips_with_validation() {
        let mut b = SummaryBuilder::new(10);
        b.add_stored(&stored(10, Some("a"), Some(4), 50));
        b.add_stored(&stored(11, None, None, 40));
        b.add_stored(&stored(12, Some("a"), Some(5), 60));
        b.add_stored(&stored(13, Some("b"), Some(1), 55));
        let mut dl = stored(14, Some("a"), Some(1), 70);
        dl.dead_letter_copy = true;
        b.add_stored(&dl);
        let s = b.finish();
        assert_eq!((s.base_offset, s.last_offset, s.events), (10, 14, 5));
        assert_eq!((s.min_timestamp_ms, s.max_timestamp_ms), (40, 70));
        assert_eq!((s.aggregate_less, s.dead_letter_copies), (1, 1));
        assert_eq!(
            s.aggregates,
            vec![
                AggregateRange {
                    aggregate_id: "a".into(),
                    first_version: 4,
                    last_version: 5,
                    last_offset: 12
                },
                AggregateRange {
                    aggregate_id: "b".into(),
                    first_version: 1,
                    last_version: 1,
                    last_offset: 13
                },
            ]
        );
        let d = tempfile::tempdir().unwrap();
        write(d.path(), &s).unwrap();
        assert_eq!(read(d.path(), 10).unwrap(), Some(s.clone()));
        assert_eq!(read(d.path(), 99).unwrap(), None);
        // Any flipped byte is detected.
        let mut bytes = fs::read(path(d.path(), 10)).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        fs::write(path(d.path(), 10), &bytes).unwrap();
        assert!(read(d.path(), 10).is_err());
        // A summary renamed onto another segment is rejected.
        fs::write(path(d.path(), 20), encode(&s).unwrap()).unwrap();
        assert!(read(d.path(), 20).is_err());
    }
}
