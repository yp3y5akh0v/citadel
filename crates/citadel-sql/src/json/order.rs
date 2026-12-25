//! The order of JSON documents, and the scalars they hold.

use std::cmp::Ordering;

use super::{read_header, text_to_jsonb, JsonbType};
use crate::types::{DataType, Value};

/// A stored document or a part of one. The variants stand in the order of JSON values.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Node<'a> {
    Null,
    Text(&'a [u8]),
    Number(Value),
    Boolean(bool),
    Array(Nodes<'a>),
    Object(Nodes<'a>),
    /// Bytes that hold no document.
    Broken(&'a [u8]),
}

impl<'a> Node<'a> {
    /// The node at the start of `bytes`, and the bytes after it.
    fn read(bytes: &'a [u8]) -> (Self, &'a [u8]) {
        let Ok((kind, start, length)) = read_header(bytes) else {
            return (Self::Broken(bytes), &[]);
        };
        let (payload, rest) = bytes[start..].split_at(length);
        let number = payload.first_chunk().copied().unwrap_or_default();
        let node = match kind {
            JsonbType::Null => Self::Null,
            JsonbType::True => Self::Boolean(true),
            JsonbType::False => Self::Boolean(false),
            JsonbType::Integer => Self::Number(Value::Integer(i64::from_le_bytes(number))),
            JsonbType::Real => Self::Number(Value::Real(f64::from_le_bytes(number))),
            JsonbType::String => Self::Text(payload),
            JsonbType::Array => Self::Array(Nodes(payload)),
            JsonbType::Object => Self::Object(Nodes(payload)),
        };
        (node, rest)
    }
}

/// The elements of an array, or the keys and values of an object in turn.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Nodes<'a>(&'a [u8]);

impl<'a> Iterator for Nodes<'a> {
    type Item = Node<'a>;

    fn next(&mut self) -> Option<Node<'a>> {
        if self.0.is_empty() {
            return None;
        }
        let (node, rest) = Node::read(self.0);
        self.0 = rest;
        Some(node)
    }
}

impl Ord for Nodes<'_> {
    /// The one with more nodes is the greater; else the first difference decides.
    fn cmp(&self, other: &Self) -> Ordering {
        let by_count = self.count().cmp(&other.count());
        by_count.then_with(|| Iterator::cmp(*self, *other))
    }
}

impl PartialOrd for Nodes<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// The order of two stored documents: null, texts, numbers by value, false, true, arrays,
/// objects. `1` stands right before `1.0`, so that only equal bytes are equal.
pub(crate) fn compare_documents(left: &[u8], right: &[u8]) -> Ordering {
    let by_content = Node::read(left).0.cmp(&Node::read(right).0);
    by_content.then_with(|| left.cmp(right))
}

/// The order of the documents that two texts spell. Text that spells none stands after them.
pub(crate) fn compare_texts(left: &str, right: &str) -> Ordering {
    if left == right {
        return Ordering::Equal;
    }
    match (text_to_jsonb(left), text_to_jsonb(right)) {
        (Ok(left), Ok(right)) => left.sql_cmp(&right),
        (Ok(_), Err(_)) => Ordering::Less,
        (Err(_), Ok(_)) => Ordering::Greater,
        (Err(_), Err(_)) => left.cmp(right),
    }
}

/// The number, text or boolean that a JSON value holds, as a SQL value, or NULL for a JSON null.
pub(crate) fn scalar(json: &Value) -> Option<Value> {
    let Value::Jsonb(document) = json.clone().coerce_into(DataType::Jsonb)? else {
        return None;
    };
    match Node::read(&document).0 {
        Node::Number(number) => Some(number),
        Node::Boolean(boolean) => Some(Value::Boolean(boolean)),
        Node::Text(text) => {
            let text = std::str::from_utf8(text).ok()?;
            Some(Value::Text(text.into()))
        }
        Node::Null => Some(Value::Null),
        Node::Array(_) | Node::Object(_) | Node::Broken(_) => None,
    }
}
