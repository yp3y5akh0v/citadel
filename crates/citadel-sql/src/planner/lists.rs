//! Short IN lists on the first free column of a composite or secondary key.
//! An ordinary inclusive interval is always a safe plan for this predicate.
//! With the original filter in hand the reader can skip the gaps as well.

use super::{
    in_list_keys, index_range_column, plain_key_column, resolve_column_name, BinOp, Expr, ScanPlan,
    SimplePredicate, TableSchema, Value,
};
use crate::encoding::encode_key_value_into;

/// Bound both the number of random seeks and the copies of the fixed prefix.
/// A longer list uses the same scan and evaluator as a nonconstant list.
const MAX_LIST_SEEKS: usize = 256;

fn listed(expr: &Expr, schema: &TableSchema) -> Option<(usize, Vec<Value>)> {
    let Expr::InList {
        expr,
        list,
        negated: false,
    } = expr
    else {
        return None;
    };
    if list.len() > MAX_LIST_SEEKS {
        return None;
    }
    let column = schema.column_index(resolve_column_name(expr)?)?;
    let def = &schema.columns[column];
    if !plain_key_column(def) {
        return None;
    }
    let keys = in_list_keys(def.data_type, list)?;
    (!keys.is_empty()).then_some((column, keys))
}

pub(super) fn bounds(expr: &Expr, schema: &TableSchema) -> Option<[SimplePredicate; 2]> {
    let (col_idx, mut values) = listed(expr, schema)?;
    let high = values.pop()?;
    let low = values.into_iter().next().unwrap_or_else(|| high.clone());
    Some([
        SimplePredicate {
            col_idx,
            op: BinOp::GtEq,
            value: low,
        },
        SimplePredicate {
            col_idx,
            op: BinOp::LtEq,
            value: high,
        },
    ])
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
    super::flatten_and(condition).into_iter().find_map(|term| {
        let (col, values) = listed(term, schema)?;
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
