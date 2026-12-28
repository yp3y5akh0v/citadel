//! Estimated retained value storage shared by result and subquery caches.

use super::Value;

#[inline]
pub(crate) fn charge(remaining: &mut usize, bytes: usize) -> bool {
    if bytes > *remaining {
        false
    } else {
        *remaining -= bytes;
        true
    }
}

/// Charge a value's heap storage, stopping once the cache budget is exhausted. The
/// explicit stack avoids recursive sizing, and charging array slots before pushing
/// children bounds the walk.
pub(crate) fn value_fits(root: &Value, remaining: &mut usize) -> bool {
    // Scalar roots need no worklist allocation; only nested arrays add work.
    let mut first = Some(root);
    let mut pending = Vec::new();
    while let Some(value) = first.take().or_else(|| pending.pop()) {
        let bytes = match value {
            Value::Text(s) | Value::Json(s) => {
                // CompactString stores up to 24 bytes inline.
                if s.len() > 24 {
                    s.len()
                } else {
                    0
                }
            }
            Value::Blob(b) => b.len(),
            Value::Jsonb(b) | Value::TsVector(b) | Value::TsQuery(b) => b.len(),
            Value::Array(values) => {
                let Some(bytes) = values.len().checked_mul(32) else {
                    return false;
                };
                if !charge(remaining, bytes) {
                    return false;
                }
                pending.extend(values.iter());
                continue;
            }
            Value::Vector(values) => {
                let Some(bytes) = values.len().checked_mul(4) else {
                    return false;
                };
                bytes
            }
            Value::Null
            | Value::Integer(_)
            | Value::Real(_)
            | Value::Boolean(_)
            | Value::Time(_)
            | Value::Date(_)
            | Value::Timestamp(_)
            | Value::Interval { .. } => 0,
        };
        if !charge(remaining, bytes) {
            return false;
        }
    }
    true
}
