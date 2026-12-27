//! Order-preserving key encoding and row encoding for non-PK column storage.

use crate::error::{Result, SqlError};
use crate::types::KeyEncoding;
use crate::types::{integer_real_cmp, real_cmp, Collation, CompactString, DataType, Value};

/// Type tags for order-preserving key encoding.
pub(crate) const TAG_NULL: u8 = 0x00;
const TAG_BLOB: u8 = 0x01;
const TAG_TEXT: u8 = 0x02;
const TAG_BOOLEAN: u8 = 0x03;
const TAG_INTEGER: u8 = 0x04;
const TAG_REAL: u8 = 0x05;
const TAG_TIME: u8 = 0x06;
const TAG_DATE: u8 = 0x07;
const TAG_TIMESTAMP: u8 = 0x08;
const TAG_INTERVAL: u8 = 0x09;
const TAG_JSON: u8 = 0x0A;
const TAG_JSONB: u8 = 0x0B;
const TAG_TSVECTOR: u8 = 0x0C;
const TAG_TSQUERY: u8 = 0x0D;
const TAG_ARRAY: u8 = 0x0E;
const TAG_VECTOR: u8 = 0x0F;

/// Encode a single value into an order-preserving byte sequence.
pub fn encode_key_value(value: &Value) -> Vec<u8> {
    let mut buf = Vec::with_capacity(16);
    encode_key_value_into(value, &mut buf);
    buf
}

/// Encode a composite key (multiple values concatenated).
pub fn encode_composite_key(values: &[Value]) -> Vec<u8> {
    let mut buf = Vec::new();
    encode_composite_key_into(values, &mut buf);
    buf
}

pub fn encode_composite_key_into(values: &[Value], buf: &mut Vec<u8>) {
    buf.clear();
    for v in values {
        encode_key_value_into(v, buf);
    }
}

pub fn encode_composite_key_from_indices(indices: &[u16], row: &[Value], buf: &mut Vec<u8>) {
    buf.clear();
    for &i in indices {
        encode_key_value_into(&row[i as usize], buf);
    }
}

#[inline]
pub fn encode_int_key_into(val: i64, buf: &mut Vec<u8>) {
    buf.clear();
    encode_signed_varint(TAG_INTEGER, val, buf);
}

/// The encoder for a stored index component. The physical row key always
/// uses the original value, including its JSON spelling or array type tags.
#[inline]
pub(crate) fn encode_index_key_component(value: &Value, format: KeyEncoding, buf: &mut Vec<u8>) {
    match format {
        KeyEncoding::BINARY => encode_key_value_into(value, buf),
        KeyEncoding::Collated(coll) => encode_key_value_collated_into(value, coll, buf),
        KeyEncoding::ByValue => match value {
            Value::Array(_) => encode_key_value_into(&value.array_key(), buf),
            Value::Json(_) | Value::Jsonb(_) => {
                let start = buf.len();
                buf.push(TAG_JSON);
                if crate::json::write_document_key(value, buf).is_some() {
                    // JSON escapes control characters, so the payload cannot
                    // contain a raw zero byte that needs escaping.
                    buf.push(0);
                } else {
                    buf.truncate(start);
                    encode_key_value_into(value, buf);
                }
            }
            _ => encode_key_value_into(value, buf),
        },
    }
}

pub(crate) fn encode_key_value_collated_into(value: &Value, coll: Collation, buf: &mut Vec<u8>) {
    match value {
        Value::Text(text) => encode_bytes_into(TAG_TEXT, coll.fold_text(text).as_bytes(), buf),
        Value::Interval { .. } => encode_key_value_into(&coll.fold(value.clone()), buf),
        _ => encode_key_value_into(value, buf),
    }
}

pub(crate) fn encode_key_value_into(value: &Value, buf: &mut Vec<u8>) {
    match value {
        Value::Null => buf.push(TAG_NULL),
        Value::Boolean(b) => {
            buf.push(TAG_BOOLEAN);
            buf.push(if *b { 0x01 } else { 0x00 });
        }
        Value::Integer(i) => encode_integer_into(*i, buf),
        Value::Real(r) => encode_real_into(*r, buf),
        Value::Text(s) => encode_bytes_into(TAG_TEXT, s.as_bytes(), buf),
        Value::Blob(b) => encode_bytes_into(TAG_BLOB, b, buf),
        Value::Time(t) => encode_signed_varint(TAG_TIME, *t, buf),
        Value::Date(d) => encode_signed_varint(TAG_DATE, i64::from(*d), buf),
        Value::Timestamp(t) => encode_signed_varint(TAG_TIMESTAMP, *t, buf),
        Value::Interval {
            months,
            days,
            micros,
        } => {
            // 17 bytes: tag + (i32,i32,i64) BE with sign-flipped high byte per field.
            buf.push(TAG_INTERVAL);
            let mut mb = months.to_be_bytes();
            mb[0] ^= 0x80;
            buf.extend_from_slice(&mb);
            let mut db = days.to_be_bytes();
            db[0] ^= 0x80;
            buf.extend_from_slice(&db);
            let mut ub = micros.to_be_bytes();
            ub[0] ^= 0x80;
            buf.extend_from_slice(&ub);
        }
        Value::Json(s) => encode_bytes_into(TAG_JSON, s.as_bytes(), buf),
        Value::Jsonb(b) => encode_bytes_into(TAG_JSONB, b, buf),
        Value::TsVector(b) => encode_bytes_into(TAG_TSVECTOR, b, buf),
        Value::TsQuery(b) => encode_bytes_into(TAG_TSQUERY, b, buf),
        Value::Array(a) => encode_array_into(a, buf),
        Value::Vector(v) => encode_vector_into(v, buf),
    }
}

/// Encode a text prefix with its tag and escaped zeroes, without the terminator.
pub(crate) fn text_key_start(text: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(text.len() + 2);
    encode_bytes_into(TAG_TEXT, text.as_bytes(), &mut key);
    key.pop();
    key
}

/// A collation other than BINARY reorders text; interval keys hold fields rather than
/// length, JSON keys hold documents as they are stored, array keys may hold either, and
/// vector keys hold little-endian floats.
pub(crate) fn keys_sort_in_sql_order(data_type: DataType, collation: Collation) -> bool {
    collation == Collation::Binary
        && !matches!(
            data_type,
            DataType::Interval
                | DataType::Json
                | DataType::Jsonb
                | DataType::Array
                | DataType::Vector { .. }
        )
}

/// Whether `key` begins with exactly the components `prefix` holds. The key of a byte
/// string that goes on past a zero byte begins with the whole key of the shorter string
/// and continues with 0xFF, which begins no component; such a key sorts after every key
/// that holds the shorter string.
pub(crate) fn key_holds_components(key: &[u8], prefix: &[u8]) -> bool {
    key.starts_with(prefix) && key.get(prefix.len()) != Some(&0xFF)
}

/// The least key that sorts after every key that holds the components of `prefix`: such a
/// key ends there or goes on with a component, whose first byte is a tag below 0xFF.
pub(crate) fn components_end(prefix: &[u8]) -> Vec<u8> {
    [prefix, &[0xFF]].concat()
}

fn encode_vector_into(v: &[f32], buf: &mut Vec<u8>) {
    buf.push(TAG_VECTOR);
    let mut inner = Vec::with_capacity(2 + v.len() * 4);
    inner.extend_from_slice(&(v.len() as u16).to_le_bytes());
    for &x in v {
        inner.extend_from_slice(&x.to_le_bytes());
    }
    encode_bytes_into_no_tag(&inner, buf);
}

fn encode_array_into(elems: &[Value], buf: &mut Vec<u8>) {
    buf.push(TAG_ARRAY);
    let mut inner = Vec::new();
    for v in elems {
        encode_key_value_into(v, &mut inner);
    }
    encode_bytes_into_no_tag(&inner, buf);
}

fn encode_bytes_into_no_tag(data: &[u8], buf: &mut Vec<u8>) {
    for &b in data {
        if b == 0x00 {
            buf.push(0x00);
            buf.push(0xFF);
        } else {
            buf.push(b);
        }
    }
    buf.push(0x00);
}

fn encode_integer_into(val: i64, buf: &mut Vec<u8>) {
    encode_signed_varint(TAG_INTEGER, val, buf);
}

/// Order-preserving variable-width codec for signed i64 with a caller-supplied tag byte.
/// Layout: [tag] [marker] [data bytes].
/// marker = 0x80 for zero; 0x80+n for positive (n bytes follow);
/// 0x80-n for negative (n one's-complemented bytes follow).
/// Byte-wise lex compare matches signed integer order.
pub(crate) fn encode_signed_varint(tag: u8, val: i64, buf: &mut Vec<u8>) {
    buf.push(tag);
    if val == 0 {
        buf.push(0x80);
        return;
    }
    if val > 0 {
        let bytes = val.to_be_bytes();
        let start = bytes.iter().position(|&b| b != 0).unwrap();
        let byte_count = (8 - start) as u8;
        buf.push(0x80 + byte_count);
        buf.extend_from_slice(&bytes[start..]);
    } else {
        let abs_val = if val == i64::MIN {
            u64::MAX / 2 + 1
        } else {
            (-val) as u64
        };
        let bytes = abs_val.to_be_bytes();
        let start = bytes.iter().position(|&b| b != 0).unwrap();
        let byte_count = (8 - start) as u8;
        buf.push(0x80 - byte_count);
        for &b in &bytes[start..] {
            buf.push(!b);
        }
    }
}

fn encode_real_into(val: f64, buf: &mut Vec<u8>) {
    buf.push(TAG_REAL);
    let bits = val.to_bits();
    let encoded = if val.is_sign_negative() {
        !bits
    } else {
        bits ^ (1u64 << 63)
    };
    buf.extend_from_slice(&encoded.to_be_bytes());
}

fn encode_bytes_into(tag: u8, data: &[u8], buf: &mut Vec<u8>) {
    buf.push(tag);
    for &b in data {
        if b == 0x00 {
            buf.push(0x00);
            buf.push(0xFF);
        } else {
            buf.push(b);
        }
    }
    buf.push(0x00);
}

/// Decode a single key value, returning the value and the number of bytes consumed.
pub fn decode_key_value(data: &[u8]) -> Result<(Value, usize)> {
    if data.is_empty() {
        return Err(SqlError::InvalidValue("empty key data".into()));
    }
    match data[0] {
        TAG_NULL => Ok((Value::Null, 1)),
        TAG_BOOLEAN => {
            if data.len() < 2 {
                return Err(SqlError::InvalidValue("truncated boolean".into()));
            }
            Ok((Value::Boolean(data[1] != 0), 2))
        }
        TAG_INTEGER => decode_integer(&data[1..]).map(|(v, n)| (v, n + 1)),
        TAG_REAL => decode_real(&data[1..]).map(|(v, n)| (v, n + 1)),
        TAG_TIME => decode_signed_varint(&data[1..]).map(|(v, n)| (Value::Time(v), n + 1)),
        TAG_DATE => decode_signed_varint(&data[1..]).map(|(v, n)| {
            let d = v.clamp(i32::MIN as i64, i32::MAX as i64) as i32;
            (Value::Date(d), n + 1)
        }),
        TAG_TIMESTAMP => {
            decode_signed_varint(&data[1..]).map(|(v, n)| (Value::Timestamp(v), n + 1))
        }
        TAG_INTERVAL => {
            if data.len() < 1 + 16 {
                return Err(SqlError::InvalidValue("truncated interval".into()));
            }
            let mut mb: [u8; 4] = data[1..5].try_into().unwrap();
            mb[0] ^= 0x80;
            let mut db: [u8; 4] = data[5..9].try_into().unwrap();
            db[0] ^= 0x80;
            let mut ub: [u8; 8] = data[9..17].try_into().unwrap();
            ub[0] ^= 0x80;
            Ok((
                Value::Interval {
                    months: i32::from_be_bytes(mb),
                    days: i32::from_be_bytes(db),
                    micros: i64::from_be_bytes(ub),
                },
                17,
            ))
        }
        TAG_TEXT => {
            let (bytes, n) = decode_null_escaped(&data[1..])?;
            let s = String::from_utf8(bytes)
                .map_err(|_| SqlError::InvalidValue("invalid UTF-8 in key".into()))?;
            Ok((Value::Text(CompactString::from(s)), n + 1))
        }
        TAG_BLOB => {
            let (bytes, n) = decode_null_escaped(&data[1..])?;
            Ok((Value::Blob(bytes), n + 1))
        }
        TAG_JSON => {
            let (bytes, n) = decode_null_escaped(&data[1..])?;
            let s = String::from_utf8(bytes)
                .map_err(|_| SqlError::InvalidValue("invalid UTF-8 in JSON key".into()))?;
            Ok((Value::Json(CompactString::from(s)), n + 1))
        }
        TAG_JSONB => {
            let (bytes, n) = decode_null_escaped(&data[1..])?;
            Ok((Value::Jsonb(std::sync::Arc::from(bytes)), n + 1))
        }
        TAG_TSVECTOR => {
            let (bytes, n) = decode_null_escaped(&data[1..])?;
            Ok((Value::TsVector(std::sync::Arc::from(bytes)), n + 1))
        }
        TAG_TSQUERY => {
            let (bytes, n) = decode_null_escaped(&data[1..])?;
            Ok((Value::TsQuery(std::sync::Arc::from(bytes)), n + 1))
        }
        TAG_ARRAY => {
            let (inner, n) = decode_null_escaped(&data[1..])?;
            let mut elems = Vec::new();
            let mut pos = 0;
            while pos < inner.len() {
                let (v, vlen) = decode_key_value(&inner[pos..])?;
                elems.push(v);
                pos += vlen;
            }
            Ok((Value::Array(std::sync::Arc::new(elems)), n + 1))
        }
        TAG_VECTOR => {
            let (inner, n) = decode_null_escaped(&data[1..])?;
            if inner.len() < 2 {
                return Err(SqlError::InvalidValue("truncated vector key".into()));
            }
            let dim = u16::from_le_bytes([inner[0], inner[1]]) as usize;
            if inner.len() != 2 + dim * 4 {
                return Err(SqlError::InvalidValue("truncated vector key".into()));
            }
            let elems: Vec<f32> = inner[2..]
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| f32::from_le_bytes(*c))
                .collect();
            Ok((Value::Vector(std::sync::Arc::from(elems)), n + 1))
        }
        tag => Err(SqlError::InvalidValue(format!("unknown key tag: {tag:#x}"))),
    }
}

/// Decode a composite key into multiple values.
pub fn decode_composite_key(data: &[u8], count: usize) -> Result<Vec<Value>> {
    let mut values = Vec::with_capacity(count);
    let mut pos = 0;
    for _ in 0..count {
        let (v, n) = decode_key_value(&data[pos..])?;
        values.push(v);
        pos += n;
    }
    Ok(values)
}

/// Decode the value a composite key holds at `position`.
pub(crate) fn decode_key_component(data: &[u8], position: usize) -> Result<Value> {
    let mut rest = data;
    for _ in 0..position {
        rest = &rest[skip_key_value(rest)?..];
    }
    Ok(decode_key_value(rest)?.0)
}

fn decode_integer(data: &[u8]) -> Result<(Value, usize)> {
    let (v, n) = decode_signed_varint(data)?;
    Ok((Value::Integer(v), n))
}

/// Decode the variable-width codec emitted by `encode_signed_varint` (tag byte already consumed).
pub(crate) fn decode_signed_varint(data: &[u8]) -> Result<(i64, usize)> {
    if data.is_empty() {
        return Err(SqlError::InvalidValue("truncated integer".into()));
    }
    let marker = data[0];
    if !(0x78..=0x88).contains(&marker) {
        return Err(SqlError::InvalidValue("invalid integer width".into()));
    }
    if marker == 0x80 {
        return Ok((0, 1));
    }
    if marker > 0x80 {
        let byte_count = (marker - 0x80) as usize;
        if data.len() < 1 + byte_count {
            return Err(SqlError::InvalidValue("truncated positive integer".into()));
        }
        let val = read_key_magnitude(&data[1..1 + byte_count]) as i64;
        if val < 0 {
            return Err(SqlError::InvalidValue(
                "positive integer out of range".into(),
            ));
        }
        Ok((val, 1 + byte_count))
    } else {
        let byte_count = (0x80 - marker) as usize;
        if data.len() < 1 + byte_count {
            return Err(SqlError::InvalidValue("truncated negative integer".into()));
        }
        // Complement only the declared payload bits; narrower encodings have
        // implicit zero high bytes, including noncanonical negative zero.
        let width_mask = u64::MAX >> ((8 - byte_count) * 8);
        let abs_val = read_key_magnitude(&data[1..1 + byte_count]) ^ width_mask;
        if abs_val > 1u64 << 63 {
            return Err(SqlError::InvalidValue(
                "negative integer out of range".into(),
            ));
        }
        let val = (-(abs_val as i128)) as i64;
        Ok((val, 1 + byte_count))
    }
}

/// Decode a checked one-to-eight-byte key magnitude without a variable-size copy.
#[inline]
fn read_key_magnitude(body: &[u8]) -> u64 {
    match body {
        [a] => u64::from(*a),
        [a, b] => u64::from(u16::from_be_bytes([*a, *b])),
        [a, b, c] => u64::from(u32::from_be_bytes([0, *a, *b, *c])),
        [a, b, c, d] => u64::from(u32::from_be_bytes([*a, *b, *c, *d])),
        [a, b, c, d, e] => u64::from_be_bytes([0, 0, 0, *a, *b, *c, *d, *e]),
        [a, b, c, d, e, f] => u64::from_be_bytes([0, 0, *a, *b, *c, *d, *e, *f]),
        [a, b, c, d, e, f, g] => u64::from_be_bytes([0, *a, *b, *c, *d, *e, *f, *g]),
        [a, b, c, d, e, f, g, h] => u64::from_be_bytes([*a, *b, *c, *d, *e, *f, *g, *h]),
        _ => unreachable!("signed key marker determines a magnitude width of 1..=8"),
    }
}

fn decode_real(data: &[u8]) -> Result<(Value, usize)> {
    if data.len() < 8 {
        return Err(SqlError::InvalidValue("truncated real".into()));
    }
    let encoded = u64::from_be_bytes(data[..8].try_into().unwrap());
    let bits = if encoded & (1u64 << 63) != 0 {
        // Was positive: undo sign bit flip
        encoded ^ (1u64 << 63)
    } else {
        // Was negative: undo full inversion
        !encoded
    };
    let val = f64::from_bits(bits);
    Ok((Value::Real(val), 8))
}

/// Decode null-escaped bytes. Returns (decoded bytes, bytes consumed including terminator).
/// Byte length of one encoded key component, decoding nothing.
pub(crate) fn skip_key_value(data: &[u8]) -> Result<usize> {
    if data.is_empty() {
        return Err(SqlError::InvalidValue("empty key data".into()));
    }
    match data[0] {
        TAG_NULL => Ok(1),
        TAG_BOOLEAN => {
            if data.len() < 2 {
                return Err(SqlError::InvalidValue("truncated boolean".into()));
            }
            Ok(2)
        }
        TAG_INTEGER => decode_integer(&data[1..]).map(|(_, n)| n + 1),
        TAG_REAL => decode_real(&data[1..]).map(|(_, n)| n + 1),
        TAG_TIME | TAG_DATE | TAG_TIMESTAMP => decode_signed_varint(&data[1..]).map(|(_, n)| n + 1),
        TAG_INTERVAL => {
            if data.len() < 17 {
                return Err(SqlError::InvalidValue("truncated interval".into()));
            }
            Ok(17)
        }
        TAG_BLOB | TAG_TEXT | TAG_JSON | TAG_JSONB | TAG_TSVECTOR | TAG_TSQUERY | TAG_ARRAY
        | TAG_VECTOR => skip_null_escaped(&data[1..]).map(|n| n + 1),
        tag => Err(SqlError::InvalidValue(format!("unknown key tag: {tag:#x}"))),
    }
}

fn skip_null_escaped(data: &[u8]) -> Result<usize> {
    let mut i = 0;
    while i < data.len() {
        if data[i] == 0x00 {
            if i + 1 < data.len() && data[i + 1] == 0xFF {
                i += 2;
            } else {
                return Ok(i + 1);
            }
        } else {
            i += 1;
        }
    }
    Err(SqlError::InvalidValue(
        "unterminated null-escaped string".into(),
    ))
}

fn decode_null_escaped(data: &[u8]) -> Result<(Vec<u8>, usize)> {
    let mut result = Vec::new();
    let mut i = 0;
    while i < data.len() {
        if data[i] == 0x00 {
            if i + 1 < data.len() && data[i + 1] == 0xFF {
                result.push(0x00);
                i += 2;
            } else {
                return Ok((result, i + 1)); // terminator consumed
            }
        } else {
            result.push(data[i]);
            i += 1;
        }
    }
    Err(SqlError::InvalidValue(
        "unterminated null-escaped string".into(),
    ))
}

fn encode_cell_v2(v: &Value, buf: &mut Vec<u8>) {
    match v {
        Value::Integer(val) => {
            buf.push(DataType::Integer.type_tag());
            buf.extend_from_slice(&val.to_le_bytes());
        }
        Value::Real(r) => {
            buf.push(DataType::Real.type_tag());
            buf.extend_from_slice(&r.to_le_bytes());
        }
        Value::Boolean(b) => {
            buf.push(DataType::Boolean.type_tag());
            buf.push(if *b { 1 } else { 0 });
        }
        Value::Text(s) => {
            let bytes = s.as_bytes();
            buf.push(DataType::Text.type_tag());
            buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(bytes);
        }
        Value::Blob(data) => {
            buf.push(DataType::Blob.type_tag());
            buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
            buf.extend_from_slice(data);
        }
        Value::Time(t) => {
            buf.push(DataType::Time.type_tag());
            buf.extend_from_slice(&t.to_le_bytes());
        }
        Value::Date(d) => {
            buf.push(DataType::Date.type_tag());
            buf.extend_from_slice(&d.to_le_bytes());
        }
        Value::Timestamp(t) => {
            buf.push(DataType::Timestamp.type_tag());
            buf.extend_from_slice(&t.to_le_bytes());
        }
        Value::Interval {
            months,
            days,
            micros,
        } => {
            buf.push(DataType::Interval.type_tag());
            buf.extend_from_slice(&months.to_le_bytes());
            buf.extend_from_slice(&days.to_le_bytes());
            buf.extend_from_slice(&micros.to_le_bytes());
        }
        Value::Json(s) => {
            let bytes = s.as_bytes();
            buf.push(DataType::Json.type_tag());
            buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(bytes);
        }
        Value::Jsonb(b) => {
            buf.push(DataType::Jsonb.type_tag());
            buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
            buf.extend_from_slice(b);
        }
        Value::TsVector(b) => {
            buf.push(DataType::TsVector.type_tag());
            buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
            buf.extend_from_slice(b);
        }
        Value::TsQuery(b) => {
            buf.push(DataType::TsQuery.type_tag());
            buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
            buf.extend_from_slice(b);
        }
        Value::Array(a) => {
            buf.push(DataType::Array.type_tag());
            let len = encoded_array_v2_size(a);
            buf.extend_from_slice(&(len as u32).to_le_bytes());
            let start = buf.len();
            buf.resize(start + len, 0);
            write_array_v2_into_slice(a, &mut buf[start..start + len]);
        }
        Value::Vector(v) => {
            buf.push(
                DataType::Vector {
                    dim: v.len() as u16,
                }
                .type_tag(),
            );
            let len = 2 + v.len() * 4;
            buf.extend_from_slice(&(len as u32).to_le_bytes());
            buf.extend_from_slice(&(v.len() as u16).to_le_bytes());
            for &x in v.iter() {
                buf.extend_from_slice(&x.to_le_bytes());
            }
        }
        Value::Null => unreachable!(),
    }
}

/// Maximum number of physical columns carried by either row header version.
pub(crate) const MAX_ROW_COLUMNS: usize = COL_COUNT_MASK as usize;

pub(crate) fn validate_row_column_count(count: usize) -> Result<()> {
    if count > MAX_ROW_COLUMNS {
        return Err(SqlError::InvalidValue(format!(
            "encoded row exceeds {MAX_ROW_COLUMNS} physical columns"
        )));
    }
    Ok(())
}

/// Encode a row. Panics if more than 32767 physical columns are supplied.
pub fn encode_row(values: &[Value]) -> Vec<u8> {
    let mut buf = Vec::new();
    encode_row_into(values, &mut buf);
    buf
}

/// Encode a row, retaining the buffer allocation.
///
/// Panics before changing `buf` if more than 32767 physical columns are supplied.
pub fn encode_row_into(values: &[Value], buf: &mut Vec<u8>) {
    validate_row_column_count(values.len()).expect("unrepresentable encoded row");
    buf.clear();
    let col_count = values.len();
    let bitmap_bytes = col_count.div_ceil(8);

    let header = (col_count as u16) | V2_FLAG;
    buf.extend_from_slice(&header.to_le_bytes());

    let bitmap_start = buf.len();
    buf.resize(buf.len() + bitmap_bytes, 0);

    for (i, v) in values.iter().enumerate() {
        if v.is_null() {
            buf[bitmap_start + i / 8] |= 1 << (i % 8);
            continue;
        }
        encode_cell_v2(v, buf);
    }
}

/// A physical slot: NULL, a runtime-filled integer hole, or a frozen constant.
pub enum TemplateSlot {
    Null,
    IntHole,
    Const(Value),
}

pub struct RowTemplate {
    pub template: Vec<u8>,
    /// `(slot, byte offset)` of each integer hole the runtime fills.
    pub slot_offsets: Vec<(usize, usize)>,
}

/// Build a template with exactly one slot description per physical column.
/// Panics if the count exceeds 32767 or `slots.len()` differs from the count.
pub fn build_row_template(phys_count: usize, slots: &[TemplateSlot]) -> RowTemplate {
    validate_row_column_count(phys_count).expect("unrepresentable encoded row template");
    assert_eq!(slots.len(), phys_count, "row template slot count differs");
    let bitmap_bytes = phys_count.div_ceil(8);
    let mut template = Vec::with_capacity(2 + bitmap_bytes + phys_count * 9);
    let header = (phys_count as u16) | V2_FLAG;
    template.extend_from_slice(&header.to_le_bytes());
    let bitmap_start = template.len();
    template.resize(bitmap_start + bitmap_bytes, 0);
    let mut slot_offsets = Vec::new();
    let set_null = |template: &mut [u8], slot: usize| {
        template[bitmap_start + slot / 8] |= 1 << (slot % 8);
    };
    for (slot, kind) in slots.iter().enumerate() {
        match kind {
            TemplateSlot::Null => set_null(&mut template, slot),
            TemplateSlot::IntHole => {
                template.push(DataType::Integer.type_tag());
                let value_offset = template.len();
                template.extend_from_slice(&[0u8; 8]);
                slot_offsets.push((slot, value_offset));
            }
            TemplateSlot::Const(v) if v.is_null() => set_null(&mut template, slot),
            TemplateSlot::Const(v) => encode_cell_v2(v, &mut template),
        }
    }
    RowTemplate {
        template,
        slot_offsets,
    }
}

#[inline]
pub fn encode_row_with_template(
    tmpl: &RowTemplate,
    values: &[Value],
    buf: &mut Vec<u8>,
) -> Result<()> {
    validate_row_column_count(values.len())?;
    // NULL in an int hole removes its cell: take the generic encoder.
    if tmpl
        .slot_offsets
        .iter()
        .any(|&(slot, _)| values[slot].is_null())
    {
        encode_row_into(values, buf);
        return Ok(());
    }
    buf.clear();
    buf.extend_from_slice(&tmpl.template);
    for &(slot, off) in &tmpl.slot_offsets {
        match &values[slot] {
            Value::Integer(v) => buf[off..off + 8].copy_from_slice(&v.to_le_bytes()),
            other => {
                return Err(SqlError::TypeMismatch {
                    expected: "Integer".into(),
                    got: other.data_type().to_string(),
                });
            }
        }
    }
    Ok(())
}

fn decode_value(type_tag: u8, data: &[u8]) -> Result<Value> {
    match DataType::from_tag(type_tag) {
        Some(DataType::Integer) => Ok(Value::Integer(i64::from_le_bytes(*checked_bytes::<8>(
            data,
        )?))),
        Some(DataType::Real) => Ok(Value::Real(f64::from_le_bytes(*checked_bytes::<8>(data)?))),
        Some(DataType::Boolean) => Ok(Value::Boolean(checked_bytes::<1>(data)?[0] != 0)),
        Some(DataType::Text) => {
            let s = std::str::from_utf8(data)
                .map_err(|_| SqlError::InvalidValue("invalid UTF-8 in column".into()))?;
            Ok(Value::Text(CompactString::from(s)))
        }
        Some(DataType::Blob) => Ok(Value::Blob(data.to_vec())),
        Some(DataType::Time) => Ok(Value::Time(i64::from_le_bytes(*checked_bytes::<8>(data)?))),
        Some(DataType::Date) => Ok(Value::Date(i32::from_le_bytes(*checked_bytes::<4>(data)?))),
        Some(DataType::Timestamp) => Ok(Value::Timestamp(i64::from_le_bytes(*checked_bytes::<8>(
            data,
        )?))),
        Some(DataType::Interval) => {
            let data = checked_bytes::<16>(data)?;
            let months = i32::from_le_bytes(data[0..4].try_into().unwrap());
            let days = i32::from_le_bytes(data[4..8].try_into().unwrap());
            let micros = i64::from_le_bytes(data[8..16].try_into().unwrap());
            Ok(Value::Interval {
                months,
                days,
                micros,
            })
        }
        Some(DataType::Json) => {
            let s = std::str::from_utf8(data)
                .map_err(|_| SqlError::InvalidValue("invalid UTF-8 in JSON column".into()))?;
            Ok(Value::Json(CompactString::from(s)))
        }
        Some(DataType::Jsonb) => Ok(Value::Jsonb(std::sync::Arc::from(data))),
        Some(DataType::TsVector) => Ok(Value::TsVector(std::sync::Arc::from(data))),
        Some(DataType::TsQuery) => Ok(Value::TsQuery(std::sync::Arc::from(data))),
        Some(DataType::Array) => decode_array_v2(data),
        Some(DataType::Vector { .. }) => decode_vector(data),
        _ => Err(SqlError::InvalidValue(format!(
            "unknown column type tag: {type_tag}"
        ))),
    }
}

fn decode_vector(data: &[u8]) -> Result<Value> {
    if data.len() < 2 {
        return Err(SqlError::InvalidValue("truncated vector".into()));
    }
    let dim = u16::from_le_bytes([data[0], data[1]]) as usize;
    if data.len() < 2 + dim * 4 {
        return Err(SqlError::InvalidValue("truncated vector payload".into()));
    }
    let mut v = Vec::with_capacity(dim);
    for i in 0..dim {
        let off = 2 + i * 4;
        v.push(f32::from_le_bytes(data[off..off + 4].try_into().unwrap()));
    }
    Ok(Value::Vector(std::sync::Arc::from(v.into_boxed_slice())))
}

fn encoded_array_v2_size(elems: &[Value]) -> usize {
    let mut total = 4;
    for elem in elems {
        if elem.is_null() {
            total += 1;
            continue;
        }
        total += 1 + 1;
        let tag = elem.data_type().type_tag();
        match fixed_width_size(tag) {
            Some(n) => total += n,
            None => total += 4 + variable_cell_payload_size(elem),
        }
    }
    total
}

fn variable_cell_payload_size(v: &Value) -> usize {
    match v {
        Value::Text(s) => s.len(),
        Value::Blob(b) => b.len(),
        Value::Json(s) => s.len(),
        Value::Jsonb(b) => b.len(),
        Value::TsVector(b) => b.len(),
        Value::TsQuery(b) => b.len(),
        Value::Array(a) => encoded_array_v2_size(a),
        Value::Vector(v) => 2 + v.len() * 4,
        _ => unreachable!("variable_cell_payload_size called on fixed-width value"),
    }
}

fn value_encoded_size_v2(v: &Value) -> Option<usize> {
    if v.is_null() {
        return None;
    }
    Some(match fixed_width_size(v.data_type().type_tag()) {
        Some(n) => n,
        None => variable_cell_payload_size(v),
    })
}

fn write_value_payload_v2(v: &Value, out: &mut [u8]) {
    match v {
        Value::Integer(i) => out[..8].copy_from_slice(&i.to_le_bytes()),
        Value::Real(r) => out[..8].copy_from_slice(&r.to_le_bytes()),
        Value::Boolean(b) => out[0] = if *b { 1 } else { 0 },
        Value::Text(s) => out[..s.len()].copy_from_slice(s.as_bytes()),
        Value::Blob(b) => out[..b.len()].copy_from_slice(b),
        Value::Time(t) => out[..8].copy_from_slice(&t.to_le_bytes()),
        Value::Date(d) => out[..4].copy_from_slice(&d.to_le_bytes()),
        Value::Timestamp(t) => out[..8].copy_from_slice(&t.to_le_bytes()),
        Value::Interval {
            months,
            days,
            micros,
        } => {
            out[..4].copy_from_slice(&months.to_le_bytes());
            out[4..8].copy_from_slice(&days.to_le_bytes());
            out[8..16].copy_from_slice(&micros.to_le_bytes());
        }
        Value::Json(s) => out[..s.len()].copy_from_slice(s.as_bytes()),
        Value::Jsonb(b) => out[..b.len()].copy_from_slice(b),
        Value::TsVector(b) => out[..b.len()].copy_from_slice(b),
        Value::TsQuery(b) => out[..b.len()].copy_from_slice(b),
        Value::Array(a) => write_array_v2_into_slice(a, out),
        Value::Vector(v) => {
            out[..2].copy_from_slice(&(v.len() as u16).to_le_bytes());
            let mut pos = 2;
            for &x in v.iter() {
                out[pos..pos + 4].copy_from_slice(&x.to_le_bytes());
                pos += 4;
            }
        }
        Value::Null => unreachable!(),
    }
}

fn write_array_v2_into_slice(elems: &[Value], out: &mut [u8]) {
    out[..4].copy_from_slice(&(elems.len() as u32).to_le_bytes());
    let mut pos = 4;
    for elem in elems {
        if elem.is_null() {
            out[pos] = 0xFF;
            pos += 1;
            continue;
        }
        out[pos] = 0x00;
        pos += 1;
        let tag = elem.data_type().type_tag();
        out[pos] = tag;
        pos += 1;
        match fixed_width_size(tag) {
            Some(n) => {
                write_value_payload_v2(elem, &mut out[pos..pos + n]);
                pos += n;
            }
            None => {
                let payload_len = variable_cell_payload_size(elem);
                out[pos..pos + 4].copy_from_slice(&(payload_len as u32).to_le_bytes());
                pos += 4;
                write_value_payload_v2(elem, &mut out[pos..pos + payload_len]);
                pos += payload_len;
            }
        }
    }
}

fn array_element_count(data: &[u8]) -> Result<usize> {
    if data.len() < 4 {
        return Err(SqlError::InvalidValue("truncated array length".into()));
    }
    let count = u32::from_le_bytes(data[0..4].try_into().unwrap()) as usize;
    // Every element consumes at least its one-byte NULL/present marker.
    // Reject impossible advertised counts before reserving element storage.
    if count > data.len() - 4 {
        return Err(SqlError::InvalidValue("truncated array elements".into()));
    }
    Ok(count)
}

fn decode_array_v2(data: &[u8]) -> Result<Value> {
    let count = array_element_count(data)?;
    let mut pos = 4;
    let mut elems = Vec::with_capacity(count);
    for _ in 0..count {
        if pos >= data.len() {
            return Err(SqlError::InvalidValue("truncated array elements".into()));
        }
        if data[pos] == 0xFF {
            elems.push(Value::Null);
            pos += 1;
            continue;
        }
        if data[pos] != 0x00 {
            return Err(SqlError::InvalidValue(
                "invalid array element marker".into(),
            ));
        }
        pos += 1;
        if pos >= data.len() {
            return Err(SqlError::InvalidValue("truncated array element".into()));
        }
        let type_tag = data[pos];
        pos += 1;
        let (val, advance) = match fixed_width_size(type_tag) {
            Some(n) => {
                if pos + n > data.len() {
                    return Err(SqlError::InvalidValue(
                        "truncated fixed-width array element".into(),
                    ));
                }
                let v = decode_value(type_tag, &data[pos..pos + n])?;
                (v, n)
            }
            None => {
                if pos + 4 > data.len() {
                    return Err(SqlError::InvalidValue(
                        "truncated array element length".into(),
                    ));
                }
                let len = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                if len > data.len() - pos {
                    return Err(SqlError::InvalidValue(
                        "truncated variable-width array element".into(),
                    ));
                }
                let v = decode_value(type_tag, &data[pos..pos + len])?;
                (v, len)
            }
        };
        pos += advance;
        elems.push(val);
    }
    Ok(Value::Array(std::sync::Arc::new(elems)))
}

/// V1 cells: `[tag:u8][len:u32][data]`. V2 cells drop `len` for fixed-width types.
/// High bit of `col_count:u16` flags V2.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum RowVersion {
    V1,
    V2,
}

pub(crate) const V2_FLAG: u16 = 0x8000;
pub(crate) const COL_COUNT_MASK: u16 = 0x7FFF;

#[inline]
pub(crate) fn fixed_width_size(type_tag: u8) -> Option<usize> {
    match DataType::from_tag(type_tag)? {
        DataType::Integer | DataType::Real | DataType::Time | DataType::Timestamp => Some(8),
        DataType::Date => Some(4),
        DataType::Boolean => Some(1),
        DataType::Interval => Some(16),
        DataType::Text
        | DataType::Blob
        | DataType::Json
        | DataType::Jsonb
        | DataType::TsVector
        | DataType::TsQuery
        | DataType::Array
        | DataType::Vector { .. }
        | DataType::Null => None,
    }
}

fn checked_bytes<const N: usize>(data: &[u8]) -> Result<&[u8; N]> {
    let Ok(bytes) = data.try_into() else {
        return Err(SqlError::InvalidValue(
            "invalid fixed-width column length".into(),
        ));
    };
    Ok(bytes)
}

/// Resolve a cell's `(data_len, body_pos)` from its tag. Variable-width cells carry a
/// u32 length prefix; V2 fixed-width cells omit it.
#[inline]
fn cell_extent(
    data: &[u8],
    type_tag: u8,
    after_tag: usize,
    version: RowVersion,
) -> Result<(usize, usize)> {
    let fixed = match version {
        RowVersion::V2 => fixed_width_size(type_tag),
        RowVersion::V1 => None,
    };
    if let Some(n) = fixed {
        return Ok((n, after_tag));
    }
    let bytes = data
        .get(after_tag..)
        .and_then(|rest| rest.get(..4))
        .ok_or_else(|| SqlError::InvalidValue("truncated column data".into()))?;
    let len = u32::from_le_bytes(bytes.try_into().unwrap()) as usize;
    Ok((len, after_tag + 4))
}

#[inline]
fn read_cell(data: &[u8], pos: usize, version: RowVersion) -> Result<(u8, &[u8], usize)> {
    if pos >= data.len() {
        return Err(SqlError::InvalidValue("truncated column data".into()));
    }
    let type_tag = data[pos];
    let (data_len, body_pos) = cell_extent(data, type_tag, pos + 1, version)?;
    let body = data
        .get(body_pos..)
        .and_then(|rest| rest.get(..data_len))
        .ok_or_else(|| SqlError::InvalidValue("truncated column value".into()))?;
    Ok((type_tag, body, body_pos + data_len))
}

#[inline]
fn skip_cell(data: &[u8], pos: usize, version: RowVersion) -> Result<usize> {
    read_cell(data, pos, version).map(|(_, _, next)| next)
}

fn copy_cell_to_v2(
    data: &[u8],
    pos: usize,
    version: RowVersion,
    out: &mut Vec<u8>,
) -> Result<usize> {
    let (tag, body, next) = read_cell(data, pos, version)?;
    out.push(tag);
    if fixed_width_size(tag).is_none() {
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    }
    out.extend_from_slice(body);
    Ok(next)
}

#[inline]
fn parse_row_header(data: &[u8]) -> Result<(RowVersion, usize, &[u8], usize)> {
    if data.len() < 2 {
        return Err(SqlError::InvalidValue("row data too short".into()));
    }
    let raw = u16::from_le_bytes([data[0], data[1]]);
    let version = if raw & V2_FLAG != 0 {
        RowVersion::V2
    } else {
        RowVersion::V1
    };
    let col_count = (raw & COL_COUNT_MASK) as usize;
    let bitmap_bytes = col_count.div_ceil(8);
    let pos = 2;
    if data.len() < pos + bitmap_bytes {
        return Err(SqlError::InvalidValue("truncated null bitmap".into()));
    }
    Ok((
        version,
        col_count,
        &data[pos..pos + bitmap_bytes],
        pos + bitmap_bytes,
    ))
}

pub fn decode_row(data: &[u8]) -> Result<Vec<Value>> {
    let (version, col_count, bitmap, mut pos) = parse_row_header(data)?;

    let mut values = Vec::with_capacity(col_count);
    for i in 0..col_count {
        if bitmap[i / 8] & (1 << (i % 8)) != 0 {
            values.push(Value::Null);
            continue;
        }
        let (type_tag, body, next) = read_cell(data, pos, version)?;
        values.push(decode_value(type_tag, body)?);
        pos = next;
    }

    Ok(values)
}

/// Push non-PK cells onto `out` in physical order. `Ok(false)` if stored count != `expected`.
/// Sound only when physical order == logical order (no dropped slots).
pub(crate) fn decode_row_push(data: &[u8], expected: usize, out: &mut Vec<Value>) -> Result<bool> {
    let (version, col_count, bitmap, mut pos) = parse_row_header(data)?;
    if col_count != expected {
        return Ok(false);
    }
    for col in 0..col_count {
        if bitmap[col / 8] & (1 << (col % 8)) != 0 {
            out.push(Value::Null);
        } else {
            let (type_tag, body, next) = read_cell(data, pos, version)?;
            out.push(decode_value(type_tag, body)?);
            pos = next;
        }
    }
    Ok(true)
}

/// Whether a stored row can be copied without coercing or filling any cells.
/// Uses borrowed decoding for scalar cells; compound values take the ordinary
/// decoder so their dimensions and nested representation are checked there.
pub(crate) fn row_matches_layout(data: &[u8], layout: &[(DataType, bool)]) -> Result<bool> {
    let (version, col_count, bitmap, mut pos) = parse_row_header(data)?;
    if col_count != layout.len() {
        return Ok(false);
    }
    for (index, &(data_type, nullable)) in layout.iter().enumerate() {
        if bitmap[index / 8] & (1 << (index % 8)) != 0 {
            if !nullable {
                return Ok(false);
            }
            continue;
        }
        let (tag, body, next) = read_cell(data, pos, version)?;
        if tag != data_type.type_tag()
            || matches!(data_type, DataType::Array | DataType::Vector { .. })
        {
            return Ok(false);
        }
        decode_value_raw(tag, body)?;
        pos = next;
    }
    Ok(true)
}

/// Returns the number of non-PK columns stored in a row value blob.
#[inline]
pub fn row_non_pk_count(data: &[u8]) -> usize {
    (u16::from_le_bytes([data[0], data[1]]) & COL_COUNT_MASK) as usize
}

pub fn decode_row_into(data: &[u8], out: &mut [Value], col_mapping: &[usize]) -> Result<()> {
    let (version, col_count, bitmap, mut pos) = parse_row_header(data)?;

    for i in 0..col_count {
        if bitmap[i / 8] & (1 << (i % 8)) != 0 {
            continue;
        }
        let (type_tag, body, next) = read_cell(data, pos, version)?;
        if i < col_mapping.len() && col_mapping[i] != usize::MAX {
            out[col_mapping[i]] = decode_value(type_tag, body)?;
        }
        pos = next;
    }

    Ok(())
}

pub fn decode_pk_into(
    key: &[u8],
    count: usize,
    out: &mut [Value],
    pk_mapping: &[usize],
) -> Result<()> {
    let mut pos = 0;
    for i in 0..count {
        let (v, n) = decode_key_value(&key[pos..])?;
        if i < pk_mapping.len() {
            out[pk_mapping[i]] = v;
        }
        pos += n;
    }
    Ok(())
}

pub fn decode_columns(data: &[u8], targets: &[usize]) -> Result<Vec<Value>> {
    if targets.is_empty() {
        return Ok(Vec::new());
    }
    let (version, col_count, bitmap, mut pos) = parse_row_header(data)?;

    let mut results = Vec::with_capacity(targets.len());
    let mut ti = 0;

    for col in 0..col_count {
        if ti >= targets.len() {
            break;
        }
        let is_null = bitmap[col / 8] & (1 << (col % 8)) != 0;

        if col == targets[ti] {
            if is_null {
                results.push(Value::Null);
            } else {
                let (type_tag, body, next) = read_cell(data, pos, version)?;
                results.push(decode_value(type_tag, body)?);
                pos = next;
            }
            ti += 1;
        } else if !is_null {
            pos = skip_cell(data, pos, version)?;
        }
    }

    while ti < targets.len() {
        results.push(Value::Null);
        ti += 1;
    }

    Ok(results)
}

pub fn decode_columns_into(
    data: &[u8],
    targets: &[usize],
    schema_cols: &[usize],
    row: &mut [Value],
) -> Result<()> {
    if targets.is_empty() {
        return Ok(());
    }
    let (version, col_count, bitmap, mut pos) = parse_row_header(data)?;

    let mut ti = 0;
    for col in 0..col_count {
        if ti >= targets.len() {
            break;
        }
        let is_null = bitmap[col / 8] & (1 << (col % 8)) != 0;

        if col == targets[ti] {
            if is_null {
                row[schema_cols[ti]] = Value::Null;
            } else {
                let (type_tag, body, next) = read_cell(data, pos, version)?;
                row[schema_cols[ti]] = decode_value(type_tag, body)?;
                pos = next;
            }
            ti += 1;
        } else if !is_null {
            pos = skip_cell(data, pos, version)?;
        }
    }

    Ok(())
}

struct OffsetTarget {
    cell_pos: usize,
    tag: u8,
    fixed_width: Option<usize>,
    out_pos: usize,
}

/// Reads projected non-PK columns from a V2 row by static byte offset. Built only when
/// every column before the last target is fixed-width, so offsets are constant.
pub(crate) struct ProjectedOffsetPlan {
    expected_header: u16,
    body_start: usize,
    nonnull_mask: Vec<u8>,
    targets: Vec<OffsetTarget>,
}

impl ProjectedOffsetPlan {
    /// `targets` = `(physical_index, out_position)`. `None` if a variable-width column
    /// precedes the last target.
    pub(crate) fn build(phys_tags: &[u8], targets: &[(usize, usize)]) -> Option<Self> {
        if targets.is_empty() {
            return None;
        }
        let max_t = targets.iter().map(|&(p, _)| p).max()?;
        let mut offsets = Vec::with_capacity(max_t + 1);
        let mut acc = 0usize;
        for (i, &tag) in phys_tags.iter().enumerate().take(max_t + 1) {
            offsets.push(acc);
            if i < max_t {
                acc += 1 + fixed_width_size(tag)?;
            }
        }
        let mut out_targets = Vec::with_capacity(targets.len());
        for &(p, out_pos) in targets {
            let tag = phys_tags[p];
            out_targets.push(OffsetTarget {
                cell_pos: offsets[p],
                tag,
                fixed_width: fixed_width_size(tag),
                out_pos,
            });
        }
        let phys_count = phys_tags.len();
        let bitmap_bytes = phys_count.div_ceil(8);
        let mut nonnull_mask = vec![0u8; bitmap_bytes];
        for bit in 0..=max_t {
            nonnull_mask[bit / 8] |= 1 << (bit % 8);
        }
        Some(Self {
            expected_header: V2_FLAG | (phys_count as u16),
            body_start: 2 + bitmap_bytes,
            nonnull_mask,
            targets: out_targets,
        })
    }

    /// True when `data` matches the plan's V2 header and has no NULL in the static prefix.
    #[inline]
    fn layout_ok(&self, data: &[u8]) -> bool {
        if data.len() < self.body_start
            || u16::from_le_bytes([data[0], data[1]]) != self.expected_header
        {
            return false;
        }
        self.nonnull_mask
            .iter()
            .enumerate()
            .all(|(i, &m)| data[2 + i] & m == 0)
    }

    /// Decode one target by static offset. `Ok(None)` = tag/bounds mismatch (fall back).
    #[inline]
    fn read_target(&self, data: &[u8], t: &OffsetTarget) -> Result<Option<Value>> {
        let pos = self.body_start + t.cell_pos;
        if data.get(pos) != Some(&t.tag) {
            return Ok(None);
        }
        let after_tag = pos + 1;
        let (len, body_pos) = match t.fixed_width {
            Some(n) => (n, after_tag),
            None => match data.get(after_tag..).and_then(|rest| rest.get(..4)) {
                Some(lb) => (
                    u32::from_le_bytes(lb.try_into().unwrap()) as usize,
                    after_tag + 4,
                ),
                None => return Ok(None),
            },
        };
        match data.get(body_pos..).and_then(|rest| rest.get(..len)) {
            Some(body) => Ok(Some(decode_value(t.tag, body)?)),
            None => Ok(None),
        }
    }

    /// Decode planned columns by index into `row`. `Ok(false)` = layout mismatch (fall back).
    pub(crate) fn decode_into(&self, data: &[u8], row: &mut [Value]) -> Result<bool> {
        if !self.layout_ok(data) {
            return Ok(false);
        }
        for t in &self.targets {
            match self.read_target(data, t)? {
                Some(v) => row[t.out_pos] = v,
                None => return Ok(false),
            }
        }
        Ok(true)
    }

    /// Push planned columns onto `out` (monotonic projection only). `Ok(false)` = layout
    /// mismatch; the caller must remove any partially pushed values.
    pub(crate) fn decode_push(&self, data: &[u8], out: &mut Vec<Value>) -> Result<bool> {
        if !self.layout_ok(data) {
            return Ok(false);
        }
        for t in &self.targets {
            match self.read_target(data, t)? {
                Some(v) => out.push(v),
                None => return Ok(false),
            }
        }
        Ok(true)
    }
}

#[derive(Debug, Clone, Copy)]
pub enum RawColumn<'a> {
    Null,
    Integer(i64),
    Real(f64),
    Boolean(bool),
    Text(&'a str),
    Blob(&'a [u8]),
    Time(i64),
    Date(i32),
    Timestamp(i64),
    Interval { months: i32, days: i32, micros: i64 },
    Json(&'a str),
    Jsonb(&'a [u8]),
    TsVector(&'a [u8]),
    TsQuery(&'a [u8]),
    Array(&'a [u8]),
    Vector(&'a [u8]),
}

impl<'a> RawColumn<'a> {
    /// Materialize a borrowed value, rejecting malformed composite payloads.
    pub fn to_value(self) -> Result<Value> {
        Ok(match self {
            RawColumn::Null => Value::Null,
            RawColumn::Integer(i) => Value::Integer(i),
            RawColumn::Real(r) => Value::Real(r),
            RawColumn::Boolean(b) => Value::Boolean(b),
            RawColumn::Text(s) => Value::Text(CompactString::from(s)),
            RawColumn::Blob(b) => Value::Blob(b.to_vec()),
            RawColumn::Time(t) => Value::Time(t),
            RawColumn::Date(d) => Value::Date(d),
            RawColumn::Timestamp(t) => Value::Timestamp(t),
            RawColumn::Interval {
                months,
                days,
                micros,
            } => Value::Interval {
                months,
                days,
                micros,
            },
            RawColumn::Json(s) => Value::Json(CompactString::from(s)),
            RawColumn::Jsonb(b) => Value::Jsonb(std::sync::Arc::from(b)),
            RawColumn::TsVector(b) => Value::TsVector(std::sync::Arc::from(b)),
            RawColumn::TsQuery(b) => Value::TsQuery(std::sync::Arc::from(b)),
            RawColumn::Array(bytes) => return decode_array_v2(bytes),
            RawColumn::Vector(bytes) => return decode_vector(bytes),
        })
    }

    pub fn cmp_value(&self, other: &Value) -> Result<Option<std::cmp::Ordering>> {
        use std::cmp::Ordering;
        Ok(match (self, other) {
            (RawColumn::Array(bytes), other) => {
                let value = decode_array_v2(bytes)?;
                matches!(other, Value::Array(_)).then(|| value.sql_cmp(other))
            }
            (RawColumn::Vector(bytes), other) => {
                let value = decode_vector(bytes)?;
                matches!(other, Value::Vector(_)).then(|| value.cmp(other))
            }
            (RawColumn::Null, Value::Null) => Some(Ordering::Equal),
            (RawColumn::Null, _) | (_, Value::Null) => None,
            (RawColumn::Integer(a), Value::Integer(b)) => Some(a.cmp(b)),
            (RawColumn::Integer(a), Value::Real(b)) => Some(integer_real_cmp(*a, *b)),
            (RawColumn::Real(a), Value::Real(b)) => Some(real_cmp(*a, *b)),
            (RawColumn::Real(a), Value::Integer(b)) => Some(integer_real_cmp(*b, *a).reverse()),
            (RawColumn::Text(a), Value::Text(b)) => Some((*a).cmp(b.as_str())),
            (RawColumn::Blob(a), Value::Blob(b)) => Some((*a).cmp(b.as_slice())),
            (RawColumn::Boolean(a), Value::Boolean(b)) => Some(a.cmp(b)),
            (RawColumn::Time(a), Value::Time(b)) => Some(a.cmp(b)),
            (RawColumn::Date(a), Value::Date(b)) => Some(a.cmp(b)),
            (RawColumn::Timestamp(a), Value::Timestamp(b)) => Some(a.cmp(b)),
            (
                RawColumn::Interval {
                    months: am,
                    days: ad,
                    micros: au,
                },
                Value::Interval {
                    months: bm,
                    days: bd,
                    micros: bu,
                },
            ) => Some(crate::datetime::pg_normalized_interval_cmp(
                (*am, *ad, *au),
                (*bm, *bd, *bu),
            )),
            (RawColumn::Json(a), Value::Json(b)) => Some(crate::json::compare_texts(a, b)),
            (RawColumn::Jsonb(a), Value::Jsonb(b)) => Some(crate::json::compare_documents(a, b)),
            (RawColumn::TsVector(a), Value::TsVector(b)) => Some((*a).cmp(b.as_ref())),
            (RawColumn::TsQuery(a), Value::TsQuery(b)) => Some((*a).cmp(b.as_ref())),
            _ => None,
        })
    }

    pub fn eq_value(&self, other: &Value) -> Result<bool> {
        Ok(match (self, other) {
            (RawColumn::Array(bytes), other) => {
                let value = decode_array_v2(bytes)?;
                matches!(other, Value::Array(_)) && value.sql_cmp(other).is_eq()
            }
            (RawColumn::Vector(bytes), other) => decode_vector(bytes)? == *other,
            (RawColumn::Null, Value::Null) => true,
            (RawColumn::Integer(a), Value::Integer(b)) => a == b,
            (RawColumn::Real(a), Value::Real(b)) => a == b,
            (RawColumn::Integer(a), Value::Real(b)) | (RawColumn::Real(b), Value::Integer(a)) => {
                integer_real_cmp(*a, *b).is_eq()
            }
            (RawColumn::Text(a), Value::Text(b)) => *a == b.as_str(),
            (RawColumn::Blob(a), Value::Blob(b)) => *a == b.as_slice(),
            (RawColumn::Boolean(a), Value::Boolean(b)) => a == b,
            (RawColumn::Time(a), Value::Time(b)) => a == b,
            (RawColumn::Date(a), Value::Date(b)) => a == b,
            (RawColumn::Timestamp(a), Value::Timestamp(b)) => a == b,
            (
                RawColumn::Interval {
                    months: am,
                    days: ad,
                    micros: au,
                },
                Value::Interval {
                    months: bm,
                    days: bd,
                    micros: bu,
                },
            ) => crate::datetime::pg_normalized_interval_cmp((*am, *ad, *au), (*bm, *bd, *bu))
                .is_eq(),
            (RawColumn::Json(a), Value::Json(b)) => crate::json::compare_texts(a, b).is_eq(),
            (RawColumn::Jsonb(a), Value::Jsonb(b)) => *a == b.as_ref(),
            (RawColumn::TsVector(a), Value::TsVector(b)) => *a == b.as_ref(),
            (RawColumn::TsQuery(a), Value::TsQuery(b)) => *a == b.as_ref(),
            _ => false,
        })
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            RawColumn::Integer(i) => Some(*i as f64),
            RawColumn::Real(r) => Some(*r),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            RawColumn::Integer(i) => Some(*i),
            RawColumn::Time(t) => Some(*t),
            RawColumn::Date(d) => Some(*d as i64),
            RawColumn::Timestamp(t) => Some(*t),
            _ => None,
        }
    }
}

fn decode_value_raw(type_tag: u8, data: &[u8]) -> Result<RawColumn<'_>> {
    match DataType::from_tag(type_tag) {
        Some(DataType::Integer) => Ok(RawColumn::Integer(i64::from_le_bytes(*checked_bytes::<8>(
            data,
        )?))),
        Some(DataType::Real) => Ok(RawColumn::Real(f64::from_le_bytes(*checked_bytes::<8>(
            data,
        )?))),
        Some(DataType::Boolean) => Ok(RawColumn::Boolean(checked_bytes::<1>(data)?[0] != 0)),
        Some(DataType::Text) => {
            let s = std::str::from_utf8(data)
                .map_err(|_| SqlError::InvalidValue("invalid UTF-8 in column".into()))?;
            Ok(RawColumn::Text(s))
        }
        Some(DataType::Blob) => Ok(RawColumn::Blob(data)),
        Some(DataType::Time) => Ok(RawColumn::Time(i64::from_le_bytes(*checked_bytes::<8>(
            data,
        )?))),
        Some(DataType::Date) => Ok(RawColumn::Date(i32::from_le_bytes(*checked_bytes::<4>(
            data,
        )?))),
        Some(DataType::Timestamp) => Ok(RawColumn::Timestamp(i64::from_le_bytes(
            *checked_bytes::<8>(data)?,
        ))),
        Some(DataType::Interval) => {
            let data = checked_bytes::<16>(data)?;
            let months = i32::from_le_bytes(data[0..4].try_into().unwrap());
            let days = i32::from_le_bytes(data[4..8].try_into().unwrap());
            let micros = i64::from_le_bytes(data[8..16].try_into().unwrap());
            Ok(RawColumn::Interval {
                months,
                days,
                micros,
            })
        }
        Some(DataType::Json) => {
            let s = std::str::from_utf8(data)
                .map_err(|_| SqlError::InvalidValue("invalid UTF-8 in JSON column".into()))?;
            Ok(RawColumn::Json(s))
        }
        Some(DataType::Jsonb) => Ok(RawColumn::Jsonb(data)),
        Some(DataType::TsVector) => Ok(RawColumn::TsVector(data)),
        Some(DataType::TsQuery) => Ok(RawColumn::TsQuery(data)),
        Some(DataType::Array) => Ok(RawColumn::Array(data)),
        Some(DataType::Vector { .. }) => Ok(RawColumn::Vector(data)),
        _ => Err(SqlError::InvalidValue(format!(
            "unknown column type tag: {type_tag}"
        ))),
    }
}

/// Patch a column in place when its payload size and cell framing stay unchanged.
/// `Ok(false)` requires rebuilding the row with `patch_row_column`.
pub fn patch_column_in_place(data: &mut [u8], target: usize, new_val: &Value) -> Result<bool> {
    let (version, col_count, bitmap, mut pos) = parse_row_header(data)?;
    if target >= col_count || new_val.is_null() {
        return Ok(false);
    }
    let was_null = bitmap[target / 8] & (1 << (target % 8)) != 0;
    if was_null {
        return Ok(false);
    }
    for col in 0..target {
        let is_null = bitmap[col / 8] & (1 << (col % 8)) != 0;
        if !is_null {
            pos = skip_cell(data, pos, version)?;
        }
    }
    patch_cell_in_place(data, pos, version, new_val)
}

/// Patch a single column in encoded row, writing result into `out`. Copies others unchanged.
pub fn patch_row_column(
    data: &[u8],
    target: usize,
    new_val: &Value,
    out: &mut Vec<u8>,
) -> Result<()> {
    let (version, col_count, bitmap, header_end) = parse_row_header(data)?;
    if target >= MAX_ROW_COLUMNS {
        return Err(SqlError::InvalidValue(format!(
            "encoded row column index must be less than {MAX_ROW_COLUMNS}"
        )));
    }

    let new_col_count = if target >= col_count {
        target + 1
    } else {
        col_count
    };
    let new_bitmap_bytes = new_col_count.div_ceil(8);
    let bitmap_bytes = col_count.div_ceil(8);
    out.clear();

    let header = (new_col_count as u16) | V2_FLAG;
    out.extend_from_slice(&header.to_le_bytes());
    let bitmap_start = out.len();
    out.extend_from_slice(&data[2..2 + bitmap_bytes]);
    for _ in bitmap_bytes..new_bitmap_bytes {
        out.push(0xFF);
    }
    let used_bits = col_count % 8;
    if new_col_count > col_count && used_bits != 0 {
        // Newly exposed slots in the old final bitmap byte are missing NULLs,
        // just like slots in the newly appended 0xFF bytes.
        out[bitmap_start + bitmap_bytes - 1] |= u8::MAX << used_bits;
    }
    if new_val.is_null() {
        out[bitmap_start + target / 8] |= 1 << (target % 8);
    } else {
        out[bitmap_start + target / 8] &= !(1 << (target % 8));
    }

    let mut pos = header_end;
    for col in 0..new_col_count {
        let was_null = if col < col_count {
            bitmap[col / 8] & (1 << (col % 8)) != 0
        } else {
            true
        };

        if col == target {
            if !was_null {
                pos = skip_cell(data, pos, version)?;
            }
            if !new_val.is_null() {
                encode_cell_v2(new_val, out);
            }
        } else if !was_null {
            pos = copy_cell_to_v2(data, pos, version, out)?;
        }
    }
    Ok(())
}

pub fn decode_column_raw(data: &[u8], target: usize) -> Result<RawColumn<'_>> {
    Ok(decode_stored_column_raw(data, target)?.unwrap_or(RawColumn::Null))
}

/// Reusable column locations for one row. Reset after replacing the row or
/// changing its framing; successful in-place patches preserve these locations.
#[derive(Default)]
pub(crate) struct RowLayout {
    header: Option<(RowVersion, usize)>,
    cells: Vec<CellLocation>,
    next_offset: usize,
}

#[derive(Clone, Copy)]
struct CellLocation {
    tag_offset: usize,
    body_start: usize,
    end: usize,
}

impl CellLocation {
    const NULL: Self = Self {
        tag_offset: usize::MAX,
        body_start: 0,
        end: 0,
    };
}

impl RowLayout {
    pub(crate) fn reset(&mut self) {
        self.header = None;
        self.cells.clear();
    }

    fn locate(&mut self, data: &[u8], target: usize) -> Result<CellLocation> {
        let (version, count) = match self.header {
            Some(header) => header,
            None => {
                let (version, count, _, start) = parse_row_header(data)?;
                self.next_offset = start;
                self.header = Some((version, count));
                (version, count)
            }
        };
        if target >= count {
            return Ok(CellLocation::NULL);
        }
        for column in self.cells.len()..=target {
            let location = if data[2 + column / 8] & (1 << (column % 8)) != 0 {
                CellLocation::NULL
            } else {
                let (_, body, end) = read_cell(data, self.next_offset, version)?;
                let location = CellLocation {
                    tag_offset: self.next_offset,
                    body_start: end - body.len(),
                    end,
                };
                self.next_offset = end;
                location
            };
            self.cells.push(location);
        }
        Ok(self.cells[target])
    }

    pub(crate) fn column<'a>(&mut self, data: &'a [u8], target: usize) -> Result<RawColumn<'a>> {
        let location = self.locate(data, target)?;
        if location.tag_offset == usize::MAX {
            return Ok(RawColumn::Null);
        }
        decode_value_raw(
            data[location.tag_offset],
            &data[location.body_start..location.end],
        )
    }

    pub(crate) fn column_value(&mut self, data: &[u8], target: usize) -> Result<Value> {
        let location = self.locate(data, target)?;
        if location.tag_offset == usize::MAX {
            return Ok(Value::Null);
        }
        decode_value(
            data[location.tag_offset],
            &data[location.body_start..location.end],
        )
    }

    pub(crate) fn patch(&mut self, data: &mut [u8], target: usize, value: &Value) -> Result<bool> {
        if value.is_null() {
            return Ok(false);
        }
        let location = self.locate(data, target)?;
        if location.tag_offset == usize::MAX {
            return Ok(false);
        }
        let (version, _) = self.header.unwrap();
        Ok(patch_cell_payload(data, location, version, value))
    }
}

/// `None` identifies a missing physical column; a stored NULL is `Some(Null)`.
#[inline]
pub(crate) fn decode_stored_column_raw(
    data: &[u8],
    target: usize,
) -> Result<Option<RawColumn<'_>>> {
    Ok(read_column_with_offset(data, target)?.map(|(raw, _)| raw))
}

/// Like `decode_column_raw` but also returns the byte offset (usize::MAX if NULL).
pub fn decode_column_with_offset(data: &[u8], target: usize) -> Result<(RawColumn<'_>, usize)> {
    Ok(read_column_with_offset(data, target)?.unwrap_or((RawColumn::Null, usize::MAX)))
}

#[inline]
fn read_column_with_offset(data: &[u8], target: usize) -> Result<Option<(RawColumn<'_>, usize)>> {
    let (version, col_count, bitmap, mut pos) = parse_row_header(data)?;
    if target >= col_count {
        return Ok(None);
    }

    for col in 0..target {
        if bitmap[col / 8] & (1 << (col % 8)) == 0 {
            pos = skip_cell(data, pos, version)?;
        }
    }
    if bitmap[target / 8] & (1 << (target % 8)) != 0 {
        return Ok(Some((RawColumn::Null, usize::MAX)));
    }

    let (type_tag, body, _) = read_cell(data, pos, version)?;
    Ok(Some((decode_value_raw(type_tag, body)?, pos)))
}

/// A stored row read column by column. Asking for columns in rising order, or for the same
/// one again, walks the row once; a row no column is asked of is not read at all.
pub(crate) struct StoredRow<'a> {
    data: &'a [u8],
    walk: Option<CellWalk<'a>>,
}

impl<'a> StoredRow<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Self { data, walk: None }
    }

    /// The row's column `target`; `None` when the row was stored before the column existed.
    pub(crate) fn column(&mut self, target: usize) -> Result<Option<RawColumn<'a>>> {
        let walk = match &mut self.walk {
            Some(walk) => walk,
            None => self.walk.insert(CellWalk::begin(self.data)?),
        };
        walk.column(self.data, target)
    }
}

/// A walk of a stored row's cells, in column order.
struct CellWalk<'a> {
    version: RowVersion,
    /// How many columns the row holds.
    count: usize,
    first_offset: usize,
    /// The column whose cell starts at `next_offset`.
    next_column: usize,
    next_offset: usize,
    /// The column read last, and its value.
    last: Option<(usize, RawColumn<'a>)>,
}

impl<'a> CellWalk<'a> {
    /// A walk of the row in `data`, standing at its first cell.
    fn begin(data: &[u8]) -> Result<Self> {
        let (version, count, _, first_offset) = parse_row_header(data)?;
        Ok(Self {
            version,
            count,
            first_offset,
            next_column: 0,
            next_offset: first_offset,
            last: None,
        })
    }

    /// Column `target` of the row in `data`, the row this walk began on.
    fn column(&mut self, data: &'a [u8], target: usize) -> Result<Option<RawColumn<'a>>> {
        if target >= self.count {
            return Ok(None);
        }
        if let Some((_, raw)) = self.last.filter(|(column, _)| *column == target) {
            return Ok(Some(raw));
        }
        if target < self.next_column {
            self.next_column = 0;
            self.next_offset = self.first_offset;
        }
        while self.next_column < target {
            if !stores_null(data, self.next_column) {
                self.next_offset = skip_cell(data, self.next_offset, self.version)?;
            }
            self.next_column += 1;
        }
        let raw = if stores_null(data, target) {
            RawColumn::Null
        } else {
            let (type_tag, body, next_offset) = read_cell(data, self.next_offset, self.version)?;
            self.next_offset = next_offset;
            decode_value_raw(type_tag, body)?
        };
        self.next_column = target + 1;
        self.last = Some((target, raw));
        Ok(Some(raw))
    }
}

/// Whether the stored row in `data` marks `column` NULL in its bitmap.
fn stores_null(data: &[u8], column: usize) -> bool {
    data[2 + column / 8] & (1 << (column % 8)) != 0
}

/// Patch at a known byte offset. Returns `Ok(false)` for a NULL offset or a
/// change in payload size or cell framing.
pub fn patch_at_offset(data: &mut [u8], offset: usize, new_val: &Value) -> Result<bool> {
    if offset == usize::MAX || new_val.is_null() {
        return Ok(false);
    }
    if data.len() < 2 || offset >= data.len() {
        return Err(SqlError::InvalidValue("truncated column data".into()));
    }
    let version = if u16::from_le_bytes([data[0], data[1]]) & V2_FLAG != 0 {
        RowVersion::V2
    } else {
        RowVersion::V1
    };
    patch_cell_in_place(data, offset, version, new_val)
}

fn patch_cell_in_place(
    data: &mut [u8],
    offset: usize,
    version: RowVersion,
    new_val: &Value,
) -> Result<bool> {
    if offset >= data.len() {
        return Err(SqlError::InvalidValue("truncated column data".into()));
    }
    let type_tag = data[offset];
    let (old_data_len, val_start) = match version {
        RowVersion::V2 => match fixed_width_size(type_tag) {
            Some(n) => (n, offset + 1),
            None => {
                if offset + 5 > data.len() {
                    return Err(SqlError::InvalidValue("truncated column data".into()));
                }
                let len =
                    u32::from_le_bytes(data[offset + 1..offset + 5].try_into().unwrap()) as usize;
                (len, offset + 5)
            }
        },
        RowVersion::V1 => {
            if offset + 5 > data.len() {
                return Err(SqlError::InvalidValue("truncated column data".into()));
            }
            let len = u32::from_le_bytes(data[offset + 1..offset + 5].try_into().unwrap()) as usize;
            (len, offset + 5)
        }
    };
    if old_data_len > data.len() - val_start {
        return Err(SqlError::InvalidValue("truncated column data".into()));
    }
    Ok(patch_cell_payload(
        data,
        CellLocation {
            tag_offset: offset,
            body_start: val_start,
            end: val_start + old_data_len,
        },
        version,
        new_val,
    ))
}

/// Patch a cell whose bounds have already been checked for this row framing.
/// Only equal-size, equal-framing writes preserve the supplied location.
#[inline]
fn patch_cell_payload(
    data: &mut [u8],
    location: CellLocation,
    version: RowVersion,
    new_val: &Value,
) -> bool {
    let new_data_len = match value_encoded_size_v2(new_val) {
        Some(n) => n,
        None => return false,
    };
    let new_type_tag = new_val.data_type().type_tag();
    // V2 variable-width cells have a length field that fixed-width cells omit.
    // Equal payload sizes alone cannot make a change between them in-place.
    // Read the current tag: an earlier in-place patch may have changed it.
    if new_data_len != location.end - location.body_start
        || (version == RowVersion::V2
            && fixed_width_size(data[location.tag_offset]).is_some()
                != fixed_width_size(new_type_tag).is_some())
    {
        return false;
    }
    data[location.tag_offset] = new_type_tag;
    write_value_payload_v2(new_val, &mut data[location.body_start..location.end]);
    true
}

pub fn decode_pk_integer(key: &[u8]) -> Result<i64> {
    if key.is_empty() || key[0] != TAG_INTEGER {
        return Err(SqlError::InvalidValue("not an integer key".into()));
    }
    let (val, _) = decode_signed_varint(&key[1..])?;
    Ok(val)
}

#[cfg(test)]
#[path = "encoding_tests.rs"]
mod tests;
