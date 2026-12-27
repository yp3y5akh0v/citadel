//! Decode SQL documents without giving any object member a reserved meaning.
//!
//! With arbitrary precision, serde_json delivers some numbers as a one-entry
//! synthetic map. Its default Value visitor classifies the first key by name.
//! That can turn a real object into a number, even in a unique index.

use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};
use std::fmt;

pub(super) struct Document(pub(super) Value);

impl<'de> Deserialize<'de> for Document {
    fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        input.deserialize_any(DocumentVisitor).map(Self)
    }
}

struct DocumentVisitor;

impl<'de> Visitor<'de> for DocumentVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(Value::Number(value.into()))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Value, E> {
        Ok(Value::Number(value.into()))
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Value, E> {
        Number::from_f64(value)
            .map(Value::Number)
            .ok_or_else(|| E::custom("non-finite number in JSON"))
    }

    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(Document(value)) = seq.next_element()? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut object = Map::new();
        match map.next_key_seed(FirstKey)? {
            None => return Ok(Value::Object(object)),
            Some(Key::Member(name)) => {
                object.insert(name, map.next_value::<Document>()?.0);
            }
            Some(Key::Number) => {
                let raw = map.next_value::<String>()?;
                return raw.parse().map(Value::Number).map_err(de::Error::custom);
            }
        }
        while let Some((name, Document(value))) = map.next_entry()? {
            object.insert(name, value);
        }
        Ok(Value::Object(object))
    }
}

enum Key {
    Member(String),
    Number,
}

/// Ask for a newtype so a genuine JSON key goes through the string decoder.
/// serde_json's synthetic number field emits a borrowed tag directly instead.
/// The spelling of a key, escaped or otherwise, plays no role in this choice.
struct FirstKey;

impl<'de> de::DeserializeSeed<'de> for FirstKey {
    type Value = Key;

    fn deserialize<D: Deserializer<'de>>(self, input: D) -> Result<Key, D::Error> {
        input.deserialize_newtype_struct("FirstKey", self)
    }
}

impl<'de> Visitor<'de> for FirstKey {
    type Value = Key;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object key or a number tag")
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(self, key: D) -> Result<Key, D::Error> {
        String::deserialize(key).map(Key::Member)
    }

    fn visit_borrowed_str<E>(self, _tag: &'de str) -> Result<Key, E> {
        Ok(Key::Number)
    }
}
