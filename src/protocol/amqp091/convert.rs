//! Translation between `amq-protocol` types and the core's neutral model.
//! This is the only place (together with `session.rs`) that knows `amq-protocol`.

use crate::core::error::CoreError;
use crate::core::message::MessageProperties;
use crate::core::value::{FieldValue, HeaderMap};
use amq_protocol::protocol::basic::AMQPProperties;
use amq_protocol::types::{
    AMQPValue, ByteArray, DecimalValue, FieldArray, FieldTable, LongString,
    MAX_SHORT_STRING_LENGTH, ShortString,
};

/// AMQP 0-9-1 reply codes.
pub mod constants {
    pub const NO_ROUTE: u16 = 312;
    pub const ACCESS_REFUSED: u16 = 403;
    pub const NOT_FOUND: u16 = 404;
    pub const RESOURCE_LOCKED: u16 = 405;
    pub const PRECONDITION_FAILED: u16 = 406;
    pub const FRAME_ERROR: u16 = 501;
    pub const COMMAND_INVALID: u16 = 503;
    pub const CHANNEL_ERROR: u16 = 504;
    pub const UNEXPECTED_FRAME: u16 = 505;
    pub const NOT_ALLOWED: u16 = 530;
    pub const NOT_IMPLEMENTED: u16 = 540;
    pub const INTERNAL_ERROR: u16 = 541;
}

/// Panic-free `ShortString`: truncates at a char boundary (255 bytes) and
/// strips NULs, which the generator rejects.
pub fn ss(s: &str) -> ShortString {
    let cleaned: String;
    let mut s = if s.contains('\0') {
        cleaned = s.replace('\0', "");
        cleaned.as_str()
    } else {
        s
    };
    if s.len() > MAX_SHORT_STRING_LENGTH {
        let mut end = MAX_SHORT_STRING_LENGTH;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        s = &s[..end];
    }
    ShortString::from(s.to_string())
}

pub fn from_value(v: &AMQPValue) -> FieldValue {
    match v {
        AMQPValue::Boolean(b) => FieldValue::Bool(*b),
        AMQPValue::ShortShortInt(v) => FieldValue::I8(*v),
        AMQPValue::ShortShortUInt(v) => FieldValue::U8(*v),
        AMQPValue::ShortInt(v) => FieldValue::I16(*v),
        AMQPValue::ShortUInt(v) => FieldValue::U16(*v),
        AMQPValue::LongInt(v) => FieldValue::I32(*v),
        AMQPValue::LongUInt(v) => FieldValue::U32(*v),
        AMQPValue::LongLongInt(v) => FieldValue::I64(*v),
        AMQPValue::Float(v) => FieldValue::F32(*v),
        AMQPValue::Double(v) => FieldValue::F64(*v),
        AMQPValue::DecimalValue(d) => FieldValue::Decimal {
            scale: d.scale,
            value: d.value,
        },
        AMQPValue::ShortString(s) => FieldValue::LongStr(s.as_str().as_bytes().to_vec()),
        AMQPValue::LongString(s) => FieldValue::LongStr(s.as_bytes().to_vec()),
        AMQPValue::FieldArray(a) => {
            FieldValue::Array(a.as_slice().iter().map(from_value).collect())
        }
        AMQPValue::Timestamp(t) => FieldValue::Timestamp(*t),
        AMQPValue::FieldTable(t) => FieldValue::Table(from_table(t)),
        AMQPValue::ByteArray(b) => FieldValue::Bytes(b.as_slice().to_vec()),
        AMQPValue::Void => FieldValue::Void,
    }
}

pub fn to_value(v: &FieldValue) -> AMQPValue {
    match v {
        FieldValue::Void => AMQPValue::Void,
        FieldValue::Bool(b) => AMQPValue::Boolean(*b),
        FieldValue::I8(v) => AMQPValue::ShortShortInt(*v),
        FieldValue::U8(v) => AMQPValue::ShortShortUInt(*v),
        FieldValue::I16(v) => AMQPValue::ShortInt(*v),
        FieldValue::U16(v) => AMQPValue::ShortUInt(*v),
        FieldValue::I32(v) => AMQPValue::LongInt(*v),
        FieldValue::U32(v) => AMQPValue::LongUInt(*v),
        FieldValue::I64(v) => AMQPValue::LongLongInt(*v),
        FieldValue::F32(v) => AMQPValue::Float(*v),
        FieldValue::F64(v) => AMQPValue::Double(*v),
        FieldValue::Decimal { scale, value } => AMQPValue::DecimalValue(DecimalValue {
            scale: *scale,
            value: *value,
        }),
        FieldValue::LongStr(b) => AMQPValue::LongString(LongString::from(b.clone())),
        FieldValue::Bytes(b) => AMQPValue::ByteArray(ByteArray::from(b.clone())),
        FieldValue::Timestamp(t) => AMQPValue::Timestamp(*t),
        FieldValue::Table(t) => AMQPValue::FieldTable(to_table(t)),
        FieldValue::Array(a) => {
            AMQPValue::FieldArray(FieldArray::from(a.iter().map(to_value).collect::<Vec<_>>()))
        }
    }
}

pub fn from_table(t: &FieldTable) -> HeaderMap {
    t.inner()
        .iter()
        .map(|(k, v)| (k.as_str().to_string(), from_value(v)))
        .collect()
}

pub fn to_table(h: &HeaderMap) -> FieldTable {
    let mut t = FieldTable::default();
    for (k, v) in h {
        t.insert(ss(k), to_value(v));
    }
    t
}

fn opt_str(v: &Option<ShortString>) -> Option<String> {
    v.as_ref().map(|s| s.as_str().to_string())
}

pub fn props_from_amqp(p: &AMQPProperties) -> MessageProperties {
    MessageProperties {
        content_type: opt_str(p.content_type()),
        content_encoding: opt_str(p.content_encoding()),
        headers: p.headers().as_ref().map(from_table).unwrap_or_default(),
        delivery_mode: *p.delivery_mode(),
        priority: *p.priority(),
        correlation_id: opt_str(p.correlation_id()),
        reply_to: opt_str(p.reply_to()),
        expiration: opt_str(p.expiration()),
        message_id: opt_str(p.message_id()),
        timestamp: *p.timestamp(),
        kind: opt_str(p.kind()),
        user_id: opt_str(p.user_id()),
        app_id: opt_str(p.app_id()),
        cluster_id: opt_str(p.cluster_id()),
    }
}

pub fn props_to_amqp(m: &MessageProperties) -> AMQPProperties {
    let mut p = AMQPProperties::default();
    if let Some(v) = &m.content_type {
        p = p.with_content_type(ss(v));
    }
    if let Some(v) = &m.content_encoding {
        p = p.with_content_encoding(ss(v));
    }
    if !m.headers.is_empty() {
        p = p.with_headers(to_table(&m.headers));
    }
    if let Some(v) = m.delivery_mode {
        p = p.with_delivery_mode(v);
    }
    if let Some(v) = m.priority {
        p = p.with_priority(v);
    }
    if let Some(v) = &m.correlation_id {
        p = p.with_correlation_id(ss(v));
    }
    if let Some(v) = &m.reply_to {
        p = p.with_reply_to(ss(v));
    }
    if let Some(v) = &m.expiration {
        p = p.with_expiration(ss(v));
    }
    if let Some(v) = &m.message_id {
        p = p.with_message_id(ss(v));
    }
    if let Some(v) = m.timestamp {
        p = p.with_timestamp(v);
    }
    if let Some(v) = &m.kind {
        p = p.with_type(ss(v));
    }
    if let Some(v) = &m.user_id {
        p = p.with_user_id(ss(v));
    }
    if let Some(v) = &m.app_id {
        p = p.with_app_id(ss(v));
    }
    if let Some(v) = &m.cluster_id {
        p = p.with_cluster_id(ss(v));
    }
    p
}

/// AMQP 0-9-1 reply code for each domain error.
pub fn reply_code(e: &CoreError) -> u16 {
    match e {
        CoreError::NotFound(_) => constants::NOT_FOUND,
        CoreError::AccessRefused(_) => constants::ACCESS_REFUSED,
        CoreError::ResourceLocked(_) => constants::RESOURCE_LOCKED,
        CoreError::NotImplemented(_) => constants::NOT_IMPLEMENTED,
        CoreError::Internal(_) | CoreError::NotLeader(_) => constants::INTERNAL_ERROR,
        CoreError::PreconditionFailed(_)
        | CoreError::VersionConflict { .. }
        | CoreError::MissingAggregateId(_)
        | CoreError::DiskFull
        | CoreError::MemoryHigh
        | CoreError::NoAckNotAllowed => constants::PRECONDITION_FAILED,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_roundtrip() {
        let mut h = HeaderMap::new();
        h.insert("s".into(), FieldValue::str("texto"));
        h.insert("i".into(), FieldValue::I64(-5));
        h.insert("b".into(), FieldValue::Bool(true));
        h.insert("x".into(), FieldValue::Bytes(vec![0, 1, 2]));
        h.insert(
            "t".into(),
            FieldValue::Table([("k".to_string(), FieldValue::I32(1))].into()),
        );
        h.insert(
            "a".into(),
            FieldValue::Array(vec![FieldValue::U8(1), FieldValue::Void]),
        );
        assert_eq!(from_table(&to_table(&h)), h);
    }

    #[test]
    fn short_strings_never_panic() {
        let long = "é".repeat(300);
        assert!(ss(&long).as_str().len() <= 255);
        assert_eq!(ss("a\0b").as_str(), "ab");
    }

    #[test]
    fn props_roundtrip() {
        let mut m = MessageProperties {
            content_type: Some("application/json".into()),
            message_id: Some("m1".into()),
            delivery_mode: Some(2),
            timestamp: Some(123),
            ..Default::default()
        };
        m.headers.insert("regiao".into(), FieldValue::str("br"));
        assert_eq!(props_from_amqp(&props_to_amqp(&m)), m);
    }
}
