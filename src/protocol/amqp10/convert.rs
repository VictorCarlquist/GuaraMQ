//! Translation between AMQP 1.0 types (`fe2o3-amqp-types` / `serde_amqp`)
//! and the core's neutral model.
//!
//! Native property mapping (section 4.3 of the specification):
//! `group_id` <-> `AggregateId`, `group_sequence` <-> `expected_version`
//! (publish) / event version (delivery), `message_id` <-> `x-message-id`,
//! `subject` <-> routing key, `application_properties` <-> business headers.

use crate::core::message::MessageProperties;
use crate::core::value::{FieldValue, HeaderMap};
use fe2o3_amqp_types::messaging::{MessageId, Properties};
use fe2o3_amqp_types::primitives::{OrderedMap, SimpleValue, Symbol, Timestamp, Value};

pub fn message_id_string(id: &MessageId) -> String {
    match id {
        MessageId::String(s) => s.clone(),
        MessageId::Ulong(n) => n.to_string(),
        MessageId::Uuid(u) => {
            let b: &[u8] = u.as_ref();
            b.iter().map(|x| format!("{x:02x}")).collect()
        }
        MessageId::Binary(b) => String::from_utf8_lossy(b).into_owned(),
    }
}

pub fn simple_to_field(v: &SimpleValue) -> FieldValue {
    match v {
        SimpleValue::Null => FieldValue::Void,
        SimpleValue::Bool(b) => FieldValue::Bool(*b),
        SimpleValue::Ubyte(n) => FieldValue::U8(*n),
        SimpleValue::Ushort(n) => FieldValue::U16(*n),
        SimpleValue::Uint(n) => FieldValue::U32(*n),
        SimpleValue::Ulong(n) => FieldValue::I64(*n as i64),
        SimpleValue::Byte(n) => FieldValue::I8(*n),
        SimpleValue::Short(n) => FieldValue::I16(*n),
        SimpleValue::Int(n) => FieldValue::I32(*n),
        SimpleValue::Long(n) => FieldValue::I64(*n),
        SimpleValue::Float(f) => FieldValue::F32(f.into_inner()),
        SimpleValue::Double(f) => FieldValue::F64(f.into_inner()),
        SimpleValue::Char(c) => FieldValue::str(c.to_string()),
        SimpleValue::Timestamp(t) => FieldValue::Timestamp((t.milliseconds() / 1000).max(0) as u64),
        SimpleValue::Uuid(u) => {
            let b: &[u8] = u.as_ref();
            FieldValue::Bytes(b.to_vec())
        }
        SimpleValue::Binary(b) => FieldValue::Bytes(b.to_vec()),
        SimpleValue::String(s) => FieldValue::str(s),
        SimpleValue::Symbol(s) => FieldValue::str(&s.0),
        other => FieldValue::str(format!("{other:?}")),
    }
}

pub fn field_to_simple(v: &FieldValue) -> SimpleValue {
    match v {
        FieldValue::Void => SimpleValue::Null,
        FieldValue::Bool(b) => SimpleValue::Bool(*b),
        FieldValue::I8(n) => SimpleValue::Byte(*n),
        FieldValue::U8(n) => SimpleValue::Ubyte(*n),
        FieldValue::I16(n) => SimpleValue::Short(*n),
        FieldValue::U16(n) => SimpleValue::Ushort(*n),
        FieldValue::I32(n) => SimpleValue::Int(*n),
        FieldValue::U32(n) => SimpleValue::Uint(*n),
        FieldValue::I64(n) => SimpleValue::Long(*n),
        FieldValue::F32(f) => SimpleValue::Float((*f).into()),
        FieldValue::F64(f) => SimpleValue::Double((*f).into()),
        FieldValue::Timestamp(t) => {
            SimpleValue::Timestamp(Timestamp::from_milliseconds(*t as i64 * 1000))
        }
        FieldValue::LongStr(_) => SimpleValue::String(v.as_string().unwrap_or_default()),
        FieldValue::Bytes(b) => SimpleValue::Binary(b.clone().into()),
        // application-properties only carry simple values.
        other => SimpleValue::String(format!("{other:?}")),
    }
}

/// Generic AMQP value (management bodies) -> neutral value.
pub fn value_to_field(v: &Value) -> FieldValue {
    match v {
        Value::Null => FieldValue::Void,
        Value::Bool(b) => FieldValue::Bool(*b),
        Value::Ubyte(n) => FieldValue::U8(*n),
        Value::Ushort(n) => FieldValue::U16(*n),
        Value::Uint(n) => FieldValue::U32(*n),
        Value::Ulong(n) => FieldValue::I64(*n as i64),
        Value::Byte(n) => FieldValue::I8(*n),
        Value::Short(n) => FieldValue::I16(*n),
        Value::Int(n) => FieldValue::I32(*n),
        Value::Long(n) => FieldValue::I64(*n),
        Value::Float(f) => FieldValue::F32(f.into_inner()),
        Value::Double(f) => FieldValue::F64(f.into_inner()),
        Value::String(s) => FieldValue::str(s),
        Value::Symbol(s) => FieldValue::str(&s.0),
        Value::Binary(b) => FieldValue::Bytes(b.to_vec()),
        Value::Timestamp(t) => FieldValue::Timestamp((t.milliseconds() / 1000).max(0) as u64),
        Value::Map(m) => FieldValue::Table(
            m.iter()
                .map(|(k, v)| (value_key(k), value_to_field(v)))
                .collect(),
        ),
        Value::List(l) => FieldValue::Array(l.iter().map(value_to_field).collect()),
        Value::Array(a) => FieldValue::Array(a.0.iter().map(value_to_field).collect()),
        other => FieldValue::str(format!("{other:?}")),
    }
}

fn value_key(k: &Value) -> String {
    match k {
        Value::String(s) => s.clone(),
        Value::Symbol(s) => s.0.clone(),
        other => format!("{other:?}"),
    }
}

pub fn field_to_value(v: &FieldValue) -> Value {
    match v {
        FieldValue::Table(t) => Value::Map(
            t.iter()
                .map(|(k, v)| (Value::String(k.clone()), field_to_value(v)))
                .collect::<OrderedMap<_, _>>(),
        ),
        FieldValue::Array(a) => Value::List(a.iter().map(field_to_value).collect()),
        other => match field_to_simple(other) {
            SimpleValue::Null => Value::Null,
            SimpleValue::Bool(b) => Value::Bool(b),
            SimpleValue::Byte(n) => Value::Byte(n),
            SimpleValue::Ubyte(n) => Value::Ubyte(n),
            SimpleValue::Short(n) => Value::Short(n),
            SimpleValue::Ushort(n) => Value::Ushort(n),
            SimpleValue::Int(n) => Value::Int(n),
            SimpleValue::Uint(n) => Value::Uint(n),
            SimpleValue::Long(n) => Value::Long(n),
            SimpleValue::Ulong(n) => Value::Ulong(n),
            SimpleValue::Float(f) => Value::Float(f),
            SimpleValue::Double(f) => Value::Double(f),
            SimpleValue::Timestamp(t) => Value::Timestamp(t),
            SimpleValue::Binary(b) => Value::Binary(b),
            SimpleValue::String(s) => Value::String(s),
            other => Value::String(format!("{other:?}")),
        },
    }
}

pub fn app_props_to_headers(m: &OrderedMap<String, SimpleValue>) -> HeaderMap {
    m.iter()
        .map(|(k, v)| (k.clone(), simple_to_field(v)))
        .collect()
}

pub fn headers_to_app_props(h: &HeaderMap) -> OrderedMap<String, SimpleValue> {
    h.iter()
        .map(|(k, v)| (k.clone(), field_to_simple(v)))
        .collect()
}

/// AMQP 1.0 `properties` section -> neutral properties (headers filled by the caller).
pub fn props_from_amqp10(p: Option<&Properties>) -> MessageProperties {
    let Some(p) = p else {
        return MessageProperties::default();
    };
    MessageProperties {
        content_type: p.content_type.as_ref().map(|s| s.0.clone()),
        content_encoding: p.content_encoding.as_ref().map(|s| s.0.clone()),
        message_id: p.message_id.as_ref().map(message_id_string),
        correlation_id: p.correlation_id.as_ref().map(message_id_string),
        reply_to: p.reply_to.clone(),
        timestamp: p
            .creation_time
            .as_ref()
            .map(|t| (t.milliseconds() / 1000).max(0) as u64),
        user_id: p
            .user_id
            .as_ref()
            .map(|b| String::from_utf8_lossy(b).into_owned()),
        ..Default::default()
    }
}

pub fn sym(s: &str) -> Symbol {
    Symbol::from(s)
}
