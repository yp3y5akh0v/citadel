//! Estimated retained value storage shared by result and subquery caches.

use std::mem::size_of_val;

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

/// Cloned result rows and parameter lists store one slot per value.
/// Their nested arrays are shared, so reserved space stays live.
pub(crate) fn values_fit(values: &[Value], remaining: &mut usize) -> bool {
    charge(remaining, size_of_val(values)) && values.iter().all(|v| value_fits(v, remaining))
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
            Value::Text(s) | Value::Json(s) if s.is_heap_allocated() => s.capacity(),
            Value::Blob(b) => b.capacity(),
            Value::Jsonb(b) | Value::TsVector(b) | Value::TsQuery(b) => b.len(),
            Value::Array(values) => {
                // The Arc keeps the Vec itself and its entire backing allocation.
                if !charge(remaining, size_of_val(values.as_ref()))
                    || !charge(remaining, values.capacity() * size_of::<Value>())
                {
                    return false;
                }
                pending.extend(values.iter());
                continue;
            }
            Value::Vector(values) => size_of_val(values.as_ref()),
            Value::Text(_)
            | Value::Json(_)
            | Value::Null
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
