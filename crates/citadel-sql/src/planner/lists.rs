//! Short IN lists on the first free column of a composite or secondary key.
//! Use an inclusive interval when the other predicates permit pruning.
//! With the original filter in hand the reader can skip the gaps as well.

use super::{
    index_range_column, lookup_keys, plain_key_column, resolve_column_name, BinOp, Expr, ScanPlan,
    TableSchema, Value,
};
use crate::encoding::encode_key_value_into;
use crate::eval::Listed;

/// Bound both the number of random seeks and the copies of the fixed prefix.
/// A longer list uses the same scan and evaluator as a nonconstant list.
const MAX_LIST_SEEKS: usize = 256;

pub(super) fn probe_values(
    schema: &TableSchema,
    terms: &[&Expr],
    index: usize,
    column: usize,
    values: Vec<Value>,
) -> Option<Vec<Value>> {
    let has_null = index + 1 < terms.len() && values.iter().any(Value::is_null);
    if !super::can_prune(schema, terms, index, column, has_null) {
        return None;
    }
    lookup_keys(schema.columns[column].data_type, values)
}

pub(super) fn column_keys(
    schema: &TableSchema,
    terms: &[&Expr],
    index: usize,
) -> Option<(usize, Vec<Value>)> {
    let expr = terms[index];
    let listed = Listed::of(expr).filter(|listed| !listed.negated)?;
    let column = schema.column_index(resolve_column_name(listed.operand)?)?;
    let def = &schema.columns[column];
    if !plain_key_column(def) {
        return None;
    }
    let keys = probe_values(schema, terms, index, column, listed.values(MAX_LIST_SEEKS)?)?;
    Some((column, keys))
}

/// Match the same column and both endpoints before replacing a range. A
/// second constraint on that column leaves its intersection to the normal
/// range reader. Never descend through OR or NOT.
pub(crate) fn list_probe_keys(
    schema: &TableSchema,
    plan: &ScanPlan,
    condition: Option<&Expr>,
) -> Option<Vec<Vec<u8>>> {
    let condition = condition?;
    let (column, prefix, bounds) = match plan {
        ScanPlan::PkPrefixScan {
            prefix,
            prefix_values,
            range_conds,
        } => (
            schema.primary_key_columns.get(prefix_values.len())?,
            prefix,
            range_conds,
        ),
        ScanPlan::IndexScan {
            prefix,
            range_conds,
            ..
        } => (index_range_column(schema, plan)?, prefix, range_conds),
        _ => return None,
    };
    let [(BinOp::GtEq, low), (BinOp::LtEq, high)] = bounds.as_slice() else {
        return None;
    };
    if prefix.len() > citadel_core::MAX_KEY_SIZE {
        return None;
    }
    let terms = super::flatten_and(condition);
    (0..terms.len()).find_map(|index| {
        let (col, values) = column_keys(schema, &terms, index)?;
        if col != usize::from(*column) || values.first() != Some(low) || values.last() != Some(high)
        {
            return None;
        }
        Some(
            values
                .iter()
                .map(|value| {
                    let mut key = prefix.clone();
                    encode_key_value_into(value, &mut key);
                    key
                })
                .collect(),
        )
    })
}
