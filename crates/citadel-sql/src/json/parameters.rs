//! Validate caller-supplied document values before binding them to a plan.
//! JSONB comparison and unique indexes rely on canonical bytes. Walk the
//! payload in place, before a statement can store or interpret those bytes.

use super::{
    header_byte, read_header, run_json_work, size_class, validate_text_with_cancel, CancelToken,
    JsonWork, JsonbType, Result, SqlError, Value,
};

// Match the document parser's limit. In particular, a forged binary value
// cannot take the recursive JSON consumers beyond the text input's limit.
const MAX_DEPTH: usize = 127;

pub(crate) fn validate_parameters(params: &[Value], cancel: Option<&CancelToken>) -> Result<()> {
    run_json_work(cancel, |work| validate_values(params, 0, work))
}

fn validate_values(values: &[Value], depth: usize, work: &mut JsonWork<'_>) -> Result<()> {
    for value in values {
        work.tick()?;
        match value {
            Value::Json(text) => validate_text_with_cancel(text, work.cancel)?,
            Value::Jsonb(bytes) => {
                let mut input = bytes.as_ref();
                document(&mut input, 0, work)?;
                if !input.is_empty() {
                    return Err(SqlError::InvalidValue("trailing bytes in JSONB".into()));
                }
            }
            Value::Array(items) => {
                if depth >= MAX_DEPTH {
                    return Err(SqlError::InvalidValue(
                        "array parameter nested too deeply".into(),
                    ));
                }
                validate_values(items, depth + 1, work)?;
            }
            _ => {}
        }
    }
    Ok(())
}

fn take<'a>(input: &mut &'a [u8]) -> Result<(JsonbType, &'a [u8])> {
    let bytes = *input;
    let (ty, start, len) = read_header(bytes)?;
    let class = match ty {
        JsonbType::String | JsonbType::Array | JsonbType::Object => size_class(len),
        _ => 0,
    };
    if bytes[0] != header_byte(ty, class) {
        return Err(SqlError::InvalidValue("noncanonical JSONB header".into()));
    }
    let (payload, rest) = bytes[start..].split_at(len);
    *input = rest;
    Ok((ty, payload))
}

fn string(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| SqlError::InvalidValue("invalid UTF-8 in JSONB".into()))
}

fn document(input: &mut &[u8], depth: usize, work: &mut JsonWork<'_>) -> Result<()> {
    work.tick()?;
    let (ty, mut payload) = take(input)?;
    match ty {
        JsonbType::Null | JsonbType::True | JsonbType::False | JsonbType::Integer => {}
        JsonbType::Real => {
            // read_header already checked that this payload has eight bytes.
            if !f64::from_le_bytes(payload.try_into().unwrap()).is_finite() {
                return Err(SqlError::InvalidValue("non-finite number in JSONB".into()));
            }
        }
        JsonbType::String => {
            string(payload)?;
        }
        JsonbType::Array | JsonbType::Object => {
            if depth >= MAX_DEPTH {
                return Err(SqlError::InvalidValue("JSONB nested too deeply".into()));
            }
            let mut previous = None;
            while !payload.is_empty() {
                if ty == JsonbType::Object {
                    let (kind, bytes) = take(&mut payload)?;
                    if kind != JsonbType::String {
                        return Err(SqlError::InvalidValue("JSONB object key not string".into()));
                    }
                    let key = string(bytes)?;
                    if previous.is_some_and(|last| last >= key) {
                        return Err(SqlError::InvalidValue(
                            "JSONB object keys must be strictly increasing".into(),
                        ));
                    }
                    previous = Some(key);
                }
                document(&mut payload, depth + 1, work)?;
            }
        }
    }
    Ok(())
}
