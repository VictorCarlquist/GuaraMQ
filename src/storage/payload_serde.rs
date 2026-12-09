//! Serde codec for event payloads (`Bytes` or `Vec<u8>`).
//!
//! Binary formats (postcard) get raw bytes — the same wire layout postcard
//! uses for a byte sequence, so stored data is unchanged. Human-readable
//! formats (the JSON Raft log and Raft RPCs) get base64 instead of an array
//! of numbers: ~2.7x smaller and far cheaper to encode/parse. Decoding
//! accepts base64 strings, byte buffers and the legacy number arrays, so logs
//! written before this codec still replay.

use serde::de::{self, SeqAccess, Visitor};
use serde::{Deserializer, Serializer};
use std::fmt;

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn encode_b64(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = (b[0] as u32) << 16 | (b[1] as u32) << 8 | b[2] as u32;
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 { ALPHABET[(n >> 6) as usize & 63] as char } else { '=' });
        out.push(if chunk.len() > 2 { ALPHABET[n as usize & 63] as char } else { '=' });
    }
    out
}

pub fn decode_b64(s: &str) -> Result<Vec<u8>, String> {
    fn val(c: u8) -> Result<u32, String> {
        Ok(match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return Err(format!("invalid base64 byte {c}")),
        } as u32)
    }
    let bytes = s.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err("base64 length is not a multiple of 4".into());
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for q in bytes.chunks(4) {
        let pad = q.iter().rev().take_while(|&&c| c == b'=').count();
        let mut n = 0u32;
        for &c in &q[..4 - pad] {
            n = n << 6 | val(c)?;
        }
        n <<= 6 * pad as u32;
        out.push((n >> 16) as u8);
        if pad < 2 {
            out.push((n >> 8) as u8);
        }
        if pad < 1 {
            out.push(n as u8);
        }
    }
    Ok(out)
}

pub fn serialize<S: Serializer>(data: &[u8], s: S) -> Result<S::Ok, S::Error> {
    if s.is_human_readable() {
        s.serialize_str(&encode_b64(data))
    } else {
        s.serialize_bytes(data)
    }
}

struct PayloadVisitor;

impl<'de> Visitor<'de> for PayloadVisitor {
    type Value = Vec<u8>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a payload (base64 string, bytes or byte array)")
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Vec<u8>, E> {
        decode_b64(v).map_err(E::custom)
    }

    fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Vec<u8>, E> {
        Ok(v.to_vec())
    }

    fn visit_byte_buf<E: de::Error>(self, v: Vec<u8>) -> Result<Vec<u8>, E> {
        Ok(v)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<u8>, A::Error> {
        let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(b) = seq.next_element::<u8>()? {
            out.push(b);
        }
        Ok(out)
    }
}

pub fn deserialize<'de, D: Deserializer<'de>, T: From<Vec<u8>>>(d: D) -> Result<T, D::Error> {
    let v = if d.is_human_readable() {
        d.deserialize_any(PayloadVisitor)
    } else {
        d.deserialize_bytes(PayloadVisitor)
    }?;
    Ok(T::from(v))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize, PartialEq, Debug)]
    struct E {
        #[serde(with = "super")]
        payload: Vec<u8>,
    }

    #[test]
    fn json_is_base64_and_reads_legacy_arrays_postcard_is_unchanged() {
        for n in 0..10usize {
            let data: Vec<u8> = (0..n as u8).map(|i| i.wrapping_mul(37)).collect();
            assert_eq!(decode_b64(&encode_b64(&data)).unwrap(), data);
        }
        let e = E { payload: b"hello world".to_vec() };
        let json = serde_json::to_string(&e).unwrap();
        assert_eq!(json, r#"{"payload":"aGVsbG8gd29ybGQ="}"#);
        assert_eq!(serde_json::from_str::<E>(&json).unwrap(), e);
        let legacy = r#"{"payload":[104,101,108,108,111,32,119,111,114,108,100]}"#;
        assert_eq!(serde_json::from_str::<E>(legacy).unwrap(), e);
        // postcard: identical to a plain Vec<u8> field.
        #[derive(Serialize)]
        struct Plain {
            payload: Vec<u8>,
        }
        assert_eq!(
            postcard::to_stdvec(&e).unwrap(),
            postcard::to_stdvec(&Plain { payload: e.payload.clone() }).unwrap()
        );
        let back: E = postcard::from_bytes(&postcard::to_stdvec(&e).unwrap()).unwrap();
        assert_eq!(back, e);
        // A `Bytes` field has the very same encodings as a `Vec<u8>` one.
        #[derive(Serialize, Deserialize, PartialEq, Debug)]
        struct B {
            #[serde(with = "super")]
            payload: bytes::Bytes,
        }
        let b = B { payload: bytes::Bytes::from_static(b"hello world") };
        assert_eq!(serde_json::to_string(&b).unwrap(), json);
        assert_eq!(postcard::to_stdvec(&b).unwrap(), postcard::to_stdvec(&e).unwrap());
        assert_eq!(serde_json::from_str::<B>(legacy).unwrap(), b);
        assert_eq!(postcard::from_bytes::<B>(&postcard::to_stdvec(&e).unwrap()).unwrap(), b);
    }
}
