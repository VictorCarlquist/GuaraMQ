//! Protocol-neutral representation of header values.
//!
//! The core never imports `amq-protocol`: adapters convert each protocol's
//! types into [`FieldValue`] / [`HeaderMap`].

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Header map (ordered for deterministic serialization).
pub type HeaderMap = BTreeMap<String, FieldValue>;

/// Protocol-independent header/argument value.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum FieldValue {
    Void,
    Bool(bool),
    I8(i8),
    U8(u8),
    I16(i16),
    U16(u16),
    I32(i32),
    U32(u32),
    I64(i64),
    F32(f32),
    F64(f64),
    Decimal {
        scale: u8,
        value: u32,
    },
    /// Long string (may contain non-UTF-8 bytes coming from the wire).
    LongStr(Vec<u8>),
    /// Byte array (RabbitMQ `x` type).
    Bytes(Vec<u8>),
    Timestamp(u64),
    Table(HeaderMap),
    Array(Vec<FieldValue>),
}

impl FieldValue {
    pub fn str(s: impl Into<String>) -> Self {
        FieldValue::LongStr(s.into().into_bytes())
    }

    /// Interprets the value as text (strings and UTF-8 byte arrays).
    pub fn as_string(&self) -> Option<String> {
        match self {
            FieldValue::LongStr(b) | FieldValue::Bytes(b) => String::from_utf8(b.clone()).ok(),
            _ => None,
        }
    }

    /// Interprets the value as a non-negative integer (accepts integers of
    /// any width and numeric strings).
    pub fn as_u64(&self) -> Option<u64> {
        match *self {
            FieldValue::I8(v) => u64::try_from(v).ok(),
            FieldValue::U8(v) => Some(v.into()),
            FieldValue::I16(v) => u64::try_from(v).ok(),
            FieldValue::U16(v) => Some(v.into()),
            FieldValue::I32(v) => u64::try_from(v).ok(),
            FieldValue::U32(v) => Some(v.into()),
            FieldValue::I64(v) => u64::try_from(v).ok(),
            FieldValue::Timestamp(v) => Some(v),
            FieldValue::F64(v) if v >= 0.0 && v.fract() == 0.0 => Some(v as u64),
            FieldValue::F32(v) if v >= 0.0 && v.fract() == 0.0 => Some(v as u64),
            FieldValue::LongStr(_) | FieldValue::Bytes(_) => {
                self.as_string().and_then(|s| s.trim().parse().ok())
            }
            _ => None,
        }
    }

    /// Interprets the value as a boolean (accepts bool, 0/1 and "true"/"false").
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            FieldValue::Bool(b) => Some(*b),
            FieldValue::LongStr(_) | FieldValue::Bytes(_) => {
                match self.as_string()?.to_ascii_lowercase().as_str() {
                    "true" | "1" | "yes" => Some(true),
                    "false" | "0" | "no" => Some(false),
                    _ => None,
                }
            }
            _ => self.as_u64().map(|v| v != 0),
        }
    }
}

/// Reads an optional integer argument; error if present but invalid.
pub fn arg_u64(args: &HeaderMap, key: &str) -> Result<Option<u64>, String> {
    match args.get(key) {
        None | Some(FieldValue::Void) => Ok(None),
        Some(v) => v
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("argumento {key} deve ser um inteiro não-negativo")),
    }
}

/// Reads an optional string argument; error if present but invalid.
pub fn arg_string(args: &HeaderMap, key: &str) -> Result<Option<String>, String> {
    match args.get(key) {
        None | Some(FieldValue::Void) => Ok(None),
        Some(v) => v
            .as_string()
            .map(Some)
            .ok_or_else(|| format!("argumento {key} deve ser uma string")),
    }
}

/// Reads an optional boolean argument; error if present but invalid.
pub fn arg_bool(args: &HeaderMap, key: &str) -> Result<Option<bool>, String> {
    match args.get(key) {
        None | Some(FieldValue::Void) => Ok(None),
        Some(v) => v
            .as_bool()
            .map(Some)
            .ok_or_else(|| format!("argumento {key} deve ser booleano")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_coercions() {
        assert_eq!(FieldValue::I32(7).as_u64(), Some(7));
        assert_eq!(FieldValue::I64(-1).as_u64(), None);
        assert_eq!(FieldValue::str("42").as_u64(), Some(42));
        assert_eq!(
            FieldValue::Bytes(b"pedido-1".to_vec()).as_string().unwrap(),
            "pedido-1"
        );
        assert_eq!(FieldValue::Bool(true).as_bool(), Some(true));
        assert_eq!(FieldValue::str("false").as_bool(), Some(false));
    }
}
