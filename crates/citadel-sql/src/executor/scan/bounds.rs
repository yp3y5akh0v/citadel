//! Physical key intervals for one column after a fixed equality prefix.

use super::ReadOrder;
use crate::encoding::{components_end, encode_key_value, TAG_NULL, TAG_REAL};
use crate::parser::BinOp;
use crate::types::Value;

/// One half-open interval of stored keys. Only the bounds are encoded.
/// A reader can stop at the exclusive end without decoding another row.
pub(in crate::executor) struct KeyRange {
    pub(in crate::executor) first: Vec<u8>,
    pub(in crate::executor) end: Option<Vec<u8>>,
}

impl KeyRange {
    /// Intersect the bounds in physical key order under a fixed prefix.
    /// The keys that hold a bound's own value end at `components_end`, so `>` starts there
    /// and `<=` ends there. Under no prefix only an upper bound ends the range.
    pub(super) fn new(prefix: &[u8], range_conds: &[(BinOp, Value)]) -> Self {
        let mut first = prefix.to_vec();
        let mut end = (!prefix.is_empty()).then(|| components_end(prefix));
        for (op, bound) in range_conds {
            let key = [prefix, encode_key_value(bound).as_slice()].concat();
            match op {
                BinOp::GtEq => first = first.max(key),
                BinOp::Gt => first = first.max(components_end(&key)),
                BinOp::Lt => end = end.into_iter().chain([key]).min(),
                BinOp::LtEq => end = end.into_iter().chain([components_end(&key)]).min(),
                _ => {}
            }
        }
        Self { first, end }
    }

    /// An upper bound alone still excludes NULL. A scan of the entire
    /// equality prefix, with no bound on the next column, includes it.
    pub(super) fn for_index(prefix: &[u8], range_conds: &[(BinOp, Value)]) -> Self {
        let mut range = Self::new(prefix, range_conds);
        if !range_conds.is_empty() && range.first.len() == prefix.len() {
            range.first.push(TAG_NULL);
            range.first = components_end(&range.first);
        }
        range
    }

    /// Whether the range goes on to `key`, a key at or after `first`.
    #[cfg(test)]
    pub(super) fn reaches(&self, key: &[u8]) -> bool {
        self.end.as_deref().is_none_or(|end| key < end)
    }
}

/// Most predicates need one seek. REAL keys place negative NaNs below
/// negative infinity and positive NaNs above positive infinity. Both signs
/// tie with any number for ordered SQL comparisons (see `Value::cmp`).
pub(in crate::executor) enum KeyRanges {
    Single(KeyRange),
    Disjoint(Box<[KeyRange]>),
}

impl KeyRanges {
    /// The caller supplies distinct component prefixes in key order.
    pub(super) fn prefixes(keys: Vec<Vec<u8>>) -> Self {
        Self::Disjoint(
            keys.into_iter()
                .map(|first| KeyRange {
                    end: Some(components_end(&first)),
                    first,
                })
                .collect(),
        )
    }

    pub(in crate::executor) fn new(prefix: &[u8], bounds: &[(BinOp, Value)]) -> Self {
        if !matches!(bounds.first(), Some((_, Value::Real(_)))) {
            return Self::Single(KeyRange::for_index(prefix, bounds));
        }
        // The planner typed every bound for the same column. The contiguous
        // numeric interval cannot extend beyond either infinity.
        let mut middle = KeyRange::new(prefix, bounds);
        let key = |x| [prefix, &encode_key_value(&Value::Real(x))].concat();
        let low = key(f64::NEG_INFINITY);
        let high = components_end(&key(f64::INFINITY));
        if bounds
            .iter()
            .any(|(op, _)| matches!(op, BinOp::Gt | BinOp::Lt))
        {
            // One strict comparison rejects every NaN.
            middle.first = middle.first.max(low);
            middle.end = middle.end.into_iter().chain([high]).min();
            return Self::Single(middle);
        }
        // Every comparison is inclusive. The two NaN intervals survive
        // even if the numeric bounds contradict one another.
        middle.first = middle.first.max(low.clone());
        middle.end = middle.end.into_iter().chain([high.clone()]).min();
        Self::Disjoint(Box::new([
            KeyRange {
                first: [prefix, &[TAG_REAL]].concat(),
                end: Some(low),
            },
            middle,
            KeyRange {
                first: high,
                end: Some([prefix, &[TAG_REAL + 1]].concat()),
            },
        ]))
    }

    pub(in crate::executor) fn iter(&self, order: ReadOrder) -> impl Iterator<Item = &KeyRange> {
        let ranges = match self {
            Self::Single(range) => std::slice::from_ref(range),
            Self::Disjoint(ranges) => ranges.as_ref(),
        };
        let mut ranges = ranges.iter();
        std::iter::from_fn(move || match order {
            ReadOrder::Forward => ranges.next(),
            ReadOrder::Backward => ranges.next_back(),
        })
        .filter(|range| range.end.as_ref().is_none_or(|end| range.first < *end))
    }
}
