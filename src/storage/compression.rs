//! Codecs for `exchange.log` batches (the `Codec` byte of the 21-byte header).
//!
//! Two layers by data temperature:
//! - **Hot path** (active segment): `x-compression-codec` — `none` (`0x00`),
//!   `lz4` (`0x01`, `lz4_flex`) or `zstd` (`0x02`).
//! - **Cold segments** (closed, read-only): `x-cold-compression-codec`,
//!   recompressed in background by the cold compactor (Zstd levels 3–6).
//!
//! The reader always dispatches on each batch's own `Codec` byte, so a single
//! segment may mix `0x00 -> 0x01 -> 0x02 -> 0x00` batches and the codec can be
//! toggled at runtime without rewriting history. All decoders are always
//! compiled in.
//!
//! *Adaptive Bypass*: batches smaller than `x-compression-min-batch-bytes`
//! (default 4096) and incompressible batches (`compressed_len >= raw_len`) are
//! written as `0x00 (None)`.

use super::traits::StorageError;
use serde::{Deserialize, Serialize};

pub const CODEC_NONE: u8 = 0x00;
pub const CODEC_LZ4: u8 = 0x01;
pub const CODEC_ZSTD: u8 = 0x02;

/// Default `RawSize` ceiling accepted before decompressing/allocating (16 MB).
pub const DEFAULT_MAX_BATCH_RAW_BYTES: u32 = 16 * 1024 * 1024;
/// Default Adaptive Bypass threshold.
pub const DEFAULT_MIN_BATCH_BYTES: u32 = 4096;
pub const DEFAULT_ZSTD_LEVEL: i32 = 3;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Codec {
    #[default]
    None,
    Lz4,
    Zstd,
}

impl Codec {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "none" => Some(Self::None),
            "lz4" => Some(Self::Lz4),
            "zstd" => Some(Self::Zstd),
            _ => None,
        }
    }

    pub fn byte(self) -> u8 {
        match self {
            Self::None => CODEC_NONE,
            Self::Lz4 => CODEC_LZ4,
            Self::Zstd => CODEC_ZSTD,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        }
    }
}

/// Per-exchange compression policy (changeable at runtime).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompressionPolicy {
    pub hot: Codec,
    pub min_batch_bytes: u32,
    pub cold: Codec,
    pub zstd_level: i32,
}

impl Default for CompressionPolicy {
    fn default() -> Self {
        Self {
            hot: Codec::None,
            min_batch_bytes: DEFAULT_MIN_BATCH_BYTES,
            cold: Codec::None,
            zstd_level: DEFAULT_ZSTD_LEVEL,
        }
    }
}

fn compress_with(codec: Codec, raw: &[u8], zstd_level: i32) -> Option<Vec<u8>> {
    match codec {
        Codec::None => None,
        Codec::Lz4 => Some(lz4_flex::block::compress(raw)),
        Codec::Zstd => zstd::bulk::compress(raw, zstd_level).ok(),
    }
}

/// Compresses with `codec` unless the result is not smaller (high entropy).
/// Returns `(codec_byte, stored_bytes)`.
pub fn encode_with(codec: Codec, raw: Vec<u8>, zstd_level: i32) -> (u8, Vec<u8>) {
    match compress_with(codec, &raw, zstd_level) {
        Some(c) if c.len() < raw.len() => (codec.byte(), c),
        _ => (CODEC_NONE, raw),
    }
}

/// Encodes a hot-path batch applying the Adaptive Bypass.
pub fn encode(raw: Vec<u8>, policy: &CompressionPolicy) -> (u8, Vec<u8>) {
    if policy.hot == Codec::None || raw.len() < policy.min_batch_bytes as usize {
        return (CODEC_NONE, raw);
    }
    encode_with(policy.hot, raw, policy.zstd_level)
}

/// Decodes a batch based on the batch's own `Codec` byte (ignores the
/// exchange's current configuration). `raw_size` must already have been
/// checked against `x-max-batch-raw-bytes` by the caller.
pub fn decode(codec: u8, stored: Vec<u8>, raw_size: u32) -> Result<Vec<u8>, StorageError> {
    let raw = match codec {
        CODEC_NONE => stored,
        CODEC_LZ4 => lz4_flex::block::decompress(&stored, raw_size as usize)
            .map_err(|e| StorageError::CorruptedLog(format!("lz4: {e}")))?,
        CODEC_ZSTD => zstd::bulk::decompress(&stored, raw_size as usize)
            .map_err(|e| StorageError::CorruptedLog(format!("zstd: {e}")))?,
        other => return Err(StorageError::UnknownCodec(other)),
    };
    if raw.len() != raw_size as usize {
        return Err(StorageError::CorruptedLog(format!(
            "decoded size {} != RawSize {raw_size}",
            raw.len()
        )));
    }
    Ok(raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compressible(n: usize) -> Vec<u8> {
        br#"{"pedido":"pedido-101","valor":150.00,"status":"pago"},"#
            .iter()
            .cycle()
            .take(n)
            .copied()
            .collect()
    }

    fn random(n: usize) -> Vec<u8> {
        let mut s: u64 = 0x1234_5678_9abc_def0;
        (0..n)
            .map(|_| {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                s as u8
            })
            .collect()
    }

    #[test]
    fn roundtrip_all_codecs() {
        let raw = compressible(64 * 1024);
        for codec in [Codec::None, Codec::Lz4, Codec::Zstd] {
            let (b, stored) = encode_with(codec, raw.clone(), 3);
            assert_eq!(b, codec.byte());
            if codec != Codec::None {
                assert!(stored.len() < raw.len() / 2);
            }
            assert_eq!(decode(b, stored, raw.len() as u32).unwrap(), raw);
        }
    }

    #[test]
    fn adaptive_bypass_small_and_high_entropy() {
        let policy = CompressionPolicy {
            hot: Codec::Lz4,
            ..Default::default()
        };
        let (b, _) = encode(compressible(1000), &policy);
        assert_eq!(b, CODEC_NONE, "batches below 4 KB skip the compressor");
        let (b, _) = encode(compressible(10_000), &policy);
        assert_eq!(b, CODEC_LZ4);
        let noise = random(20_000);
        let (b, stored) = encode(noise.clone(), &policy);
        assert_eq!(b, CODEC_NONE, "incompressible data is stored raw");
        assert_eq!(stored, noise);
    }

    #[test]
    fn corrupt_or_lying_payloads_are_errors() {
        let raw = compressible(10_000);
        let (_, stored) = encode_with(Codec::Lz4, raw.clone(), 3);
        assert!(decode(CODEC_LZ4, stored.clone(), 10).is_err());
        assert!(
            decode(
                CODEC_LZ4,
                stored[..stored.len() / 2].to_vec(),
                raw.len() as u32
            )
            .is_err()
        );
        let (_, z) = encode_with(Codec::Zstd, raw.clone(), 3);
        assert!(decode(CODEC_ZSTD, z, 100).is_err());
        assert!(matches!(
            decode(0x7f, vec![1], 1),
            Err(StorageError::UnknownCodec(0x7f))
        ));
    }
}
