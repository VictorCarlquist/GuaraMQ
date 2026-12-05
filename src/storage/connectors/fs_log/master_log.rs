//! *Append-only* read/write of the master log in self-describing batches.
//!
//! Each batch starts with a fixed 21-byte header, never compressed
//! (little-endian):
//!
//! ```text
//! | Codec (1) | CRC32 (4) | BaseOffset (8) | RawSize (4) | StoredSize (4) | Payload (StoredSize) |
//! ```
//!
//! The CRC32 covers the `StoredSize` bytes written to disk. The
//! decompressed payload is a sequence of records:
//!
//! ```text
//! | meta_len u32 | meta (postcard) | payload_len u32 | payload |
//! ```

use crate::core::message::MessageProperties;
use crate::storage::compression::{self, CompressionPolicy};
use crate::storage::traits::{NewEvent, StorageError, StoredEvent};
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::os::unix::fs::FileExt;

pub const BATCH_HEADER_LEN: usize = 21;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchHeader {
    pub codec: u8,
    pub crc32: u32,
    pub base_offset: u64,
    pub raw_size: u32,
    pub stored_size: u32,
}

impl BatchHeader {
    pub fn encode(&self) -> [u8; BATCH_HEADER_LEN] {
        let mut b = [0u8; BATCH_HEADER_LEN];
        b[0] = self.codec;
        b[1..5].copy_from_slice(&self.crc32.to_le_bytes());
        b[5..13].copy_from_slice(&self.base_offset.to_le_bytes());
        b[13..17].copy_from_slice(&self.raw_size.to_le_bytes());
        b[17..21].copy_from_slice(&self.stored_size.to_le_bytes());
        b
    }

    pub fn decode(b: &[u8; BATCH_HEADER_LEN]) -> Self {
        Self {
            codec: b[0],
            crc32: u32::from_le_bytes(b[1..5].try_into().unwrap()),
            base_offset: u64::from_le_bytes(b[5..13].try_into().unwrap()),
            raw_size: u32::from_le_bytes(b[13..17].try_into().unwrap()),
            stored_size: u32::from_le_bytes(b[17..21].try_into().unwrap()),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct RecordMeta {
    global_offset: u64,
    timestamp_ms: u64,
    aggregate_id: Option<String>,
    version: Option<u64>,
    message_id: Option<String>,
    routing_key: String,
    properties: MessageProperties,
    dead_letter_copy: bool,
}

/// Serializes a complete batch (header + payload) with offsets starting at
/// `base_offset`.
pub fn encode_batch(
    base_offset: u64,
    events: &[NewEvent],
    max_raw: u32,
    policy: &CompressionPolicy,
) -> Result<Vec<u8>, StorageError> {
    let mut raw = Vec::with_capacity(events.iter().map(|e| e.payload.len() + 128).sum());
    for (i, e) in events.iter().enumerate() {
        let meta = RecordMeta {
            global_offset: base_offset + i as u64,
            timestamp_ms: e.timestamp_ms,
            aggregate_id: e.aggregate_id.clone(),
            version: e.version,
            message_id: e.message_id.clone(),
            routing_key: e.routing_key.clone(),
            properties: e.properties.clone(),
            dead_letter_copy: e.dead_letter_copy,
        };
        let meta = postcard::to_stdvec(&meta).map_err(|e| StorageError::Codec(e.to_string()))?;
        raw.extend_from_slice(&(meta.len() as u32).to_le_bytes());
        raw.extend_from_slice(&meta);
        raw.extend_from_slice(&(e.payload.len() as u32).to_le_bytes());
        raw.extend_from_slice(&e.payload);
    }
    if raw.len() as u64 > max_raw as u64 {
        return Err(StorageError::BatchTooLarge(raw.len() as u64));
    }
    let raw_size = raw.len() as u32;
    let (codec, stored) = compression::encode(raw, policy);
    Ok(frame_batch(base_offset, raw_size, codec, &stored))
}

/// Prepends the 21-byte header (CRC32 over the stored bytes).
pub fn frame_batch(base_offset: u64, raw_size: u32, codec: u8, stored: &[u8]) -> Vec<u8> {
    let header = BatchHeader {
        codec,
        crc32: crc32fast::hash(stored),
        base_offset,
        raw_size,
        stored_size: stored.len() as u32,
    };
    let mut out = Vec::with_capacity(BATCH_HEADER_LEN + stored.len());
    out.extend_from_slice(&header.encode());
    out.extend_from_slice(stored);
    out
}

/// Decodes the records of a batch's decompressed payload.
pub fn decode_records(raw: &[u8], base_offset: u64) -> Result<Vec<StoredEvent>, StorageError> {
    let corrupt = |m: &str| StorageError::CorruptedLog(format!("lote {base_offset}: {m}"));
    let mut out = Vec::new();
    let mut p = 0usize;
    let take_u32 = |p: &mut usize| -> Result<usize, StorageError> {
        let s = raw
            .get(*p..*p + 4)
            .ok_or_else(|| corrupt("registro truncado"))?;
        *p += 4;
        Ok(u32::from_le_bytes(s.try_into().unwrap()) as usize)
    };
    while p < raw.len() {
        let mlen = take_u32(&mut p)?;
        let mbytes = raw
            .get(p..p + mlen)
            .ok_or_else(|| corrupt("meta truncada"))?;
        p += mlen;
        let meta: RecordMeta =
            postcard::from_bytes(mbytes).map_err(|e| corrupt(&format!("meta inválida: {e}")))?;
        let plen = take_u32(&mut p)?;
        let payload = raw
            .get(p..p + plen)
            .ok_or_else(|| corrupt("payload truncado"))?
            .to_vec();
        p += plen;
        out.push(StoredEvent {
            global_offset: meta.global_offset,
            timestamp_ms: meta.timestamp_ms,
            aggregate_id: meta.aggregate_id,
            version: meta.version,
            message_id: meta.message_id,
            routing_key: meta.routing_key,
            properties: meta.properties,
            payload,
            dead_letter_copy: meta.dead_letter_copy,
        });
    }
    Ok(out)
}

/// Result of reading a batch at a position.
#[derive(Debug)]
pub enum BatchRead {
    Ok {
        header: BatchHeader,
        records: Vec<StoredEvent>,
        next_pos: u64,
    },
    /// Exact end of file.
    Eof,
    /// Partial/invalid bytes (power loss, `SIGKILL`, corruption).
    Torn(String),
}

/// Positional reads of segment bytes: a whole local file, or a byte range of
/// a tiered segment fetched from S3 ([`RangeBuf`]).
pub trait ReadAt {
    fn read_exact_at(&self, buf: &mut [u8], pos: u64) -> std::io::Result<()>;
}

impl ReadAt for File {
    fn read_exact_at(&self, buf: &mut [u8], pos: u64) -> std::io::Result<()> {
        FileExt::read_exact_at(self, buf, pos)
    }
}

/// Bytes `[start, start + bytes.len())` of a segment, addressed by their
/// position in the segment.
pub struct RangeBuf {
    pub start: u64,
    pub bytes: Vec<u8>,
}

impl ReadAt for RangeBuf {
    fn read_exact_at(&self, buf: &mut [u8], pos: u64) -> std::io::Result<()> {
        let from = pos
            .checked_sub(self.start)
            .map(|v| v as usize)
            .filter(|&v| v + buf.len() <= self.bytes.len())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "outside the fetched range"))?;
        buf.copy_from_slice(&self.bytes[from..from + buf.len()]);
        Ok(())
    }
}

/// Raw (decompressed) batch read: `(header, raw_payload, next_pos)`.
pub enum RawBatchRead {
    Ok(BatchHeader, Vec<u8>, u64),
    Eof,
    Torn(String),
}

/// Reads and validates the batch starting at `pos`, returning the
/// decompressed payload (used by readers and by the cold compactor).
pub fn read_raw_batch_at<R: ReadAt + ?Sized>(file: &R, pos: u64, file_len: u64, max_raw: u32) -> RawBatchRead {
    if pos == file_len {
        return RawBatchRead::Eof;
    }
    if pos + BATCH_HEADER_LEN as u64 > file_len {
        return RawBatchRead::Torn(format!("incomplete header at {pos}"));
    }
    let mut hb = [0u8; BATCH_HEADER_LEN];
    if let Err(e) = file.read_exact_at(&mut hb, pos) {
        return RawBatchRead::Torn(format!("error reading header at {pos}: {e}"));
    }
    let header = BatchHeader::decode(&hb);
    if header.raw_size > max_raw || header.stored_size > max_raw {
        return RawBatchRead::Torn(format!(
            "RawSize/StoredSize ({}/{}) above the ceiling (teto) {max_raw} at {pos}",
            header.raw_size, header.stored_size
        ));
    }
    let data_pos = pos + BATCH_HEADER_LEN as u64;
    let end = data_pos + header.stored_size as u64;
    if end > file_len {
        return RawBatchRead::Torn(format!("incomplete payload at {pos}"));
    }
    let mut stored = vec![0u8; header.stored_size as usize];
    if let Err(e) = file.read_exact_at(&mut stored, data_pos) {
        return RawBatchRead::Torn(format!("error reading payload at {pos}: {e}"));
    }
    if crc32fast::hash(&stored) != header.crc32 {
        return RawBatchRead::Torn(format!("invalid CRC32 for batch at {pos}"));
    }
    match compression::decode(header.codec, stored, header.raw_size) {
        Ok(r) => RawBatchRead::Ok(header, r, end),
        Err(e) => RawBatchRead::Torn(e.to_string()),
    }
}

/// Reads and validates the batch starting at `pos`. Checks, in order: full
/// header, `RawSize <= max_raw` (before any allocation/decompression),
/// full payload, CRC32 and record decoding.
pub fn read_batch_at<R: ReadAt + ?Sized>(file: &R, pos: u64, file_len: u64, max_raw: u32) -> BatchRead {
    match read_raw_batch_at(file, pos, file_len, max_raw) {
        RawBatchRead::Eof => BatchRead::Eof,
        RawBatchRead::Torn(m) => BatchRead::Torn(m),
        RawBatchRead::Ok(header, raw, next_pos) => match decode_records(&raw, header.base_offset) {
            Ok(records) if !records.is_empty() => BatchRead::Ok {
                header,
                records,
                next_pos,
            },
            Ok(_) => BatchRead::Torn(format!("empty batch at {pos}")),
            Err(e) => BatchRead::Torn(e.to_string()),
        },
    }
}

/// Like [`read_batch_at`], but turns invalid bytes into an error (regular
/// readers never truncate: only the active segment *recovery* does).
pub fn read_batch_strict<R: ReadAt + ?Sized>(
    file: &R,
    pos: u64,
    file_len: u64,
    max_raw: u32,
) -> Result<Option<(BatchHeader, Vec<StoredEvent>, u64)>, StorageError> {
    match read_batch_at(file, pos, file_len, max_raw) {
        BatchRead::Ok {
            header,
            records,
            next_pos,
        } => Ok(Some((header, records, next_pos))),
        BatchRead::Eof => Ok(None),
        BatchRead::Torn(m) => {
            if m.contains("codec desconhecido") {
                Err(StorageError::UnknownCodec(0xff))
            } else {
                Err(StorageError::CorruptedLog(m))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::value::FieldValue;
    use std::io::Write;

    const P: CompressionPolicy = CompressionPolicy {
        hot: compression::Codec::None,
        min_batch_bytes: 4096,
        cold: compression::Codec::None,
        zstd_level: 3,
    };

    fn many(n: u64) -> Vec<NewEvent> {
        (0..n).map(ev).collect()
    }

    #[test]
    fn compressed_batches_roundtrip_and_detect_corruption() {
        use compression::Codec;
        for codec in [Codec::Lz4, Codec::Zstd] {
            let policy = CompressionPolicy { hot: codec, ..P };
            let events = many(200);
            let bytes = encode_batch(1, &events, u32::MAX, &policy).unwrap();
            assert_eq!(
                bytes[0],
                codec.byte(),
                "large repetitive batch must compress"
            );
            let (_t, f) = write_tmp(&bytes);
            match read_batch_at(&f, 0, bytes.len() as u64, u32::MAX) {
                BatchRead::Ok { records, .. } => {
                    assert_eq!(records.len(), 200);
                    assert_eq!(records[199].payload, events[199].payload);
                }
                other => panic!("{other:?}"),
            }
            // Every truncation point and a lying RawSize are detected.
            for cut in (1..bytes.len()).step_by(7) {
                let (_t, f) = write_tmp(&bytes[..cut]);
                assert!(matches!(
                    read_batch_at(&f, 0, cut as u64, u32::MAX),
                    BatchRead::Torn(_)
                ));
            }
            let mut lying = bytes.clone();
            lying[13..17].copy_from_slice(&1000u32.to_le_bytes());
            let (_t, f) = write_tmp(&lying);
            assert!(matches!(
                read_batch_at(&f, 0, lying.len() as u64, u32::MAX),
                BatchRead::Torn(_)
            ));
        }
    }

    #[test]
    fn mixed_codecs_in_one_file() {
        use compression::Codec;
        let mut file = Vec::new();
        let mut base = 1;
        for codec in [
            Codec::None,
            Codec::Lz4,
            Codec::Zstd,
            Codec::None,
            Codec::Lz4,
        ] {
            let policy = CompressionPolicy { hot: codec, ..P };
            let events = many(100);
            file.extend(encode_batch(base, &events, u32::MAX, &policy).unwrap());
            base += 100;
        }
        let (_t, f) = write_tmp(&file);
        let mut pos = 0;
        let mut codecs = vec![];
        let mut next_offset = 1;
        while let BatchRead::Ok {
            header,
            records,
            next_pos,
        } = read_batch_at(&f, pos, file.len() as u64, u32::MAX)
        {
            codecs.push(header.codec);
            assert_eq!(records[0].global_offset, next_offset);
            next_offset += records.len() as u64;
            pos = next_pos;
        }
        assert_eq!(codecs, vec![0, 1, 2, 0, 1]);
        assert_eq!(next_offset, 501);
    }

    #[test]
    fn fuzz_compressed_headers_never_panic() {
        let mut seed: u64 = 0xdead_beef_cafe_f00d;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for codec in [compression::Codec::Lz4, compression::Codec::Zstd] {
            let policy = CompressionPolicy { hot: codec, ..P };
            let base = encode_batch(1, &many(50), u32::MAX, &policy).unwrap();
            for _ in 0..500 {
                let mut b = base.clone();
                for _ in 0..(next() % 4 + 1) {
                    let i = (next() as usize) % b.len();
                    b[i] = next() as u8;
                }
                let (_t, f) = write_tmp(&b);
                let _ = read_batch_at(&f, 0, b.len() as u64, 16 * 1024 * 1024);
            }
        }
    }

    fn ev(i: u64) -> NewEvent {
        let mut props = MessageProperties::default();
        props.headers.insert("regiao".into(), FieldValue::str("br"));
        props.content_type = Some("application/json".into());
        NewEvent {
            timestamp_ms: 1000 + i,
            aggregate_id: Some(format!("pedido-{i}")),
            version: Some(i + 1),
            message_id: Some(format!("m-{i}")),
            routing_key: "pedido.pago".into(),
            properties: props,
            payload: format!("{{\"n\":{i}}}").into_bytes(),
            dead_letter_copy: false,
        }
    }

    fn write_tmp(bytes: &[u8]) -> (tempfile::NamedTempFile, File) {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(bytes).unwrap();
        f.flush().unwrap();
        let r = File::open(f.path()).unwrap();
        (f, r)
    }

    #[test]
    fn header_is_21_bytes_and_roundtrips() {
        let h = BatchHeader {
            codec: 0,
            crc32: 0xdeadbeef,
            base_offset: 42,
            raw_size: 7,
            stored_size: 7,
        };
        let b = h.encode();
        assert_eq!(b.len(), 21);
        assert_eq!(BatchHeader::decode(&b), h);
    }

    #[test]
    fn batch_roundtrip_preserves_all_fields() {
        let events: Vec<_> = (0..3).map(ev).collect();
        let bytes = encode_batch(10, &events, u32::MAX, &P).unwrap();
        let (_t, f) = write_tmp(&bytes);
        match read_batch_at(&f, 0, bytes.len() as u64, u32::MAX) {
            BatchRead::Ok {
                header,
                records,
                next_pos,
            } => {
                assert_eq!(header.base_offset, 10);
                assert_eq!(header.codec, compression::CODEC_NONE);
                assert_eq!(next_pos, bytes.len() as u64);
                assert_eq!(records.len(), 3);
                for (i, r) in records.iter().enumerate() {
                    assert_eq!(r.global_offset, 10 + i as u64);
                    assert_eq!(r.aggregate_id, events[i].aggregate_id);
                    assert_eq!(r.version, events[i].version);
                    assert_eq!(r.message_id, events[i].message_id);
                    assert_eq!(r.routing_key, "pedido.pago");
                    assert_eq!(r.properties, events[i].properties);
                    assert_eq!(r.payload, events[i].payload);
                }
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn every_truncation_point_is_detected_as_torn() {
        let bytes = encode_batch(1, &[ev(1), ev(2)], u32::MAX, &P).unwrap();
        for cut in 1..bytes.len() {
            let (_t, f) = write_tmp(&bytes[..cut]);
            match read_batch_at(&f, 0, cut as u64, u32::MAX) {
                BatchRead::Torn(_) => {}
                other => panic!("corte em {cut}: {other:?}"),
            }
        }
    }

    #[test]
    fn crc_detects_bit_flips_in_payload() {
        let mut bytes = encode_batch(1, &[ev(1)], u32::MAX, &P).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        let (_t, f) = write_tmp(&bytes);
        assert!(matches!(
            read_batch_at(&f, 0, bytes.len() as u64, u32::MAX),
            BatchRead::Torn(m) if m.contains("CRC32")
        ));
    }

    #[test]
    fn raw_size_ceiling_checked_before_allocation() {
        let mut bytes = encode_batch(1, &[ev(1)], u32::MAX, &P).unwrap();
        // Declare a huge RawSize (decompression bomb).
        bytes[13..17].copy_from_slice(&u32::MAX.to_le_bytes());
        let (_t, f) = write_tmp(&bytes);
        assert!(matches!(
            read_batch_at(&f, 0, bytes.len() as u64, 16 * 1024 * 1024),
            BatchRead::Torn(m) if m.contains("teto")
        ));
    }

    #[test]
    fn unknown_codecs_are_rejected() {
        let mut bytes = encode_batch(1, &[ev(1)], u32::MAX, &P).unwrap();
        bytes[0] = 0x7f;
        let (_t, f) = write_tmp(&bytes);
        assert!(matches!(
            read_batch_at(&f, 0, bytes.len() as u64, u32::MAX),
            BatchRead::Torn(m) if m.contains("codec")
        ));
    }

    #[test]
    fn batch_too_large_is_refused_on_write() {
        let mut e = ev(1);
        e.payload = vec![0u8; 2048];
        assert!(matches!(
            encode_batch(1, &[e], 1024, &P),
            Err(StorageError::BatchTooLarge(_))
        ));
    }

    #[test]
    fn fuzz_random_headers_never_panic() {
        // Deterministic fuzzing of malformed headers.
        let mut seed: u64 = 0x9e3779b97f4a7c15;
        for _ in 0..2000 {
            let mut buf = vec![0u8; 64];
            for b in buf.iter_mut() {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                *b = seed as u8;
            }
            let (_t, f) = write_tmp(&buf);
            let _ = read_batch_at(&f, 0, buf.len() as u64, 16 * 1024 * 1024);
        }
    }
}
