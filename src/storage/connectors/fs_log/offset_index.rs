//! Offset index (`{base_offset}.idx`), never compressed.
//!
//! Fixed 8-byte records (little-endian): `relative_offset: u32` (offset of
//! the batch's first record minus the segment's `base_offset`) and
//! `position: u32` (byte position of the batch in the `.log`). Segments are
//! limited to 4 GiB, which fits in `u32`.

use std::fs::File;
use std::io::{Read, Write};

pub const ENTRY_LEN: usize = 8;

pub fn encode_entry(relative_offset: u32, position: u32) -> [u8; ENTRY_LEN] {
    let mut b = [0u8; ENTRY_LEN];
    b[..4].copy_from_slice(&relative_offset.to_le_bytes());
    b[4..].copy_from_slice(&position.to_le_bytes());
    b
}

pub fn decode_entry(b: &[u8]) -> (u32, u32) {
    (
        u32::from_le_bytes(b[..4].try_into().unwrap()),
        u32::from_le_bytes(b[4..8].try_into().unwrap()),
    )
}

/// Reads the whole index, returning `(absolute_offset, position)`. Partial
/// trailing entries are ignored.
pub fn read_all(file: &mut File, segment_base: u64) -> std::io::Result<Vec<(u64, u64)>> {
    let mut buf = Vec::new();
    file.read_to_end(&mut buf)?;
    Ok(decode_all(&buf, segment_base))
}

/// [`read_all`] over bytes already in memory (an `.idx` fetched from S3).
pub fn decode_all(buf: &[u8], segment_base: u64) -> Vec<(u64, u64)> {
    buf.as_chunks::<ENTRY_LEN>()
        .0
        .iter()
        .map(|c| {
            let (rel, pos) = decode_entry(c);
            (segment_base + rel as u64, pos as u64)
        })
        .collect()
}

/// Rewrites the full index (used by active segment *recovery*).
pub fn write_all(
    file: &mut File,
    segment_base: u64,
    entries: &[(u64, u64)],
) -> std::io::Result<()> {
    file.set_len(0)?;
    let mut buf = Vec::with_capacity(entries.len() * ENTRY_LEN);
    for &(abs, pos) in entries {
        buf.extend_from_slice(&encode_entry((abs - segment_base) as u32, pos as u32));
    }
    file.write_all(&buf)?;
    file.sync_all()
}

/// Binary search: index of the entry for the largest batch whose first offset
/// is `<= offset` (or 0 if `offset` precedes the first batch).
pub fn locate(entries: &[(u64, u64)], offset: u64) -> usize {
    entries.partition_point(|e| e.0 <= offset).saturating_sub(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_are_8_bytes_and_roundtrip() {
        let e = encode_entry(7, 1234);
        assert_eq!(e.len(), 8);
        assert_eq!(decode_entry(&e), (7, 1234));
    }

    #[test]
    fn locate_finds_containing_batch() {
        let idx = vec![(10, 0), (13, 100), (20, 250)];
        assert_eq!(locate(&idx, 5), 0);
        assert_eq!(locate(&idx, 10), 0);
        assert_eq!(locate(&idx, 12), 0);
        assert_eq!(locate(&idx, 13), 1);
        assert_eq!(locate(&idx, 19), 1);
        assert_eq!(locate(&idx, 99), 2);
    }

    #[test]
    fn write_then_read_with_partial_tail() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("x.idx");
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&p)
            .unwrap();
        write_all(&mut f, 100, &[(100, 0), (105, 77)]).unwrap();
        // partial entry (crash in the middle of the write)
        let mut a = std::fs::OpenOptions::new().append(true).open(&p).unwrap();
        a.write_all(&[1, 2, 3]).unwrap();
        let mut r = File::open(&p).unwrap();
        assert_eq!(read_all(&mut r, 100).unwrap(), vec![(100, 0), (105, 77)]);
    }
}
