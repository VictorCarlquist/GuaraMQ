//! Encoding of Raft log entries and Raft RPC frames.
//!
//! Binary (postcard) by default; older versions wrote and sent JSON. A
//! binary payload starts with [`BINARY_TAG`] and a format version, and JSON
//! never starts with that byte, so readers accept both: Raft logs written
//! by an older version and RPCs from peers not upgraded yet. Peers find out
//! whether the other side reads binary with [`super::raft_node::RpcRequest::Ping`]
//! (rolling upgrades).
//!
//! Postcard is not self-describing: it encodes enum variant indexes and
//! every field in order, with no names. Changing a type that goes into the
//! Raft log or these frames (`Command`, `NewEvent`, `RpcRequest`, the
//! openraft types...) breaks reading what was written before, unless the
//! change only appends enum variants. Anything else needs a new
//! [`BINARY_VERSION`] that keeps decoding the old one.

use serde::Serialize;
use serde::de::DeserializeOwned;
use std::io;

/// First byte of a binary payload (never the first byte of JSON).
pub const BINARY_TAG: u8 = 0;
/// Version of the binary format after [`BINARY_TAG`].
pub const BINARY_VERSION: u8 = 1;

/// `BINARY_TAG`, `BINARY_VERSION`, then postcard.
pub fn encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    postcard::to_extend(value, vec![BINARY_TAG, BINARY_VERSION]).map_err(io::Error::other)
}

/// JSON, as written and sent before the binary format.
pub fn encode_json<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(io::Error::other)
}

pub fn is_binary(bytes: &[u8]) -> bool {
    bytes.first() == Some(&BINARY_TAG)
}

/// Decodes either format.
pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    match bytes {
        [BINARY_TAG, BINARY_VERSION, rest @ ..] => postcard::from_bytes(rest).map_err(io::Error::other),
        [BINARY_TAG, v, ..] => Err(io::Error::other(format!("unsupported binary format version {v}"))),
        _ => serde_json::from_slice(bytes).map_err(io::Error::other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct Sample {
        n: u64,
        s: String,
    }

    #[test]
    fn decodes_both_formats() {
        let v = Sample { n: 7, s: "x".into() };
        let bin = encode(&v).unwrap();
        assert!(is_binary(&bin));
        assert_eq!(decode::<Sample>(&bin).unwrap(), v);
        let json = encode_json(&v).unwrap();
        assert!(!is_binary(&json));
        assert_eq!(decode::<Sample>(&json).unwrap(), v);
        assert!(decode::<Sample>(&[BINARY_TAG, 9, 1]).is_err());
    }
}
