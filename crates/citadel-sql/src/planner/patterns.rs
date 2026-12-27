//! Use the literal prefix of a LIKE pattern to bound a text index scan.

use super::{
    flatten_and, index_range_column, resolve_column_name, BinOp, Collation, DataType, Expr,
    ScanPlan, SimplePredicate, TableSchema, Value,
};
use crate::eval::LikePattern;

/// Include all ASCII case variants of the literal prefix.
pub(super) fn bounds(
    schema: &TableSchema,
    terms: &[&Expr],
    index: usize,
) -> Option<[SimplePredicate; 2]> {
    prefix_range(schema, terms, index).map(|(_, bounds)| bounds)
}

fn prefix_range(
    schema: &TableSchema,
    terms: &[&Expr],
    index: usize,
) -> Option<(String, [SimplePredicate; 2])> {
    let Expr::Like {
        expr: operand,
        pattern,
        escape,
        negated: false,
    } = terms[index]
    else {
        return None;
    };
    let column = schema.column_index(resolve_column_name(operand)?)?;
    let definition = &schema.columns[column];
    // Trimming trailing spaces can move a key outside the computed range.
    if definition.data_type != DataType::Text || definition.collation == Collation::Rtrim {
        return None;
    }
    let prefix = LikePattern::of_constants(pattern, escape.as_deref())?.prefix()?;
    if !super::can_prune(schema, terms, index, column, false) {
        return None;
    }
    // Binary keys sort uppercase first. NOCASE keys already store lowercase.
    let first = match schema.columns[column].collation {
        Collation::NoCase => prefix.to_ascii_lowercase(),
        _ => prefix.to_ascii_uppercase(),
    };
    let end = successor(&prefix.to_ascii_lowercase())?;
    let bounds = [
        SimplePredicate::new(schema, column, BinOp::GtEq, Value::Text(first.into())),
        SimplePredicate::new(schema, column, BinOp::Lt, Value::Text(end.into())),
    ];
    Some((prefix, bounds))
}

/// A binary index can skip gaps between case variants only for the column
/// and both endpoints that supplied the scan bounds.
pub(crate) fn text_within_bounds(
    schema: &TableSchema,
    plan: &ScanPlan,
    condition: &Expr,
) -> Option<String> {
    let (column, interval) = match plan {
        ScanPlan::IndexScan { range_conds, .. } => (index_range_column(schema, plan)?, range_conds),
        ScanPlan::PkRangeScan { range_conds, .. } => {
            (schema.primary_key_columns.first()?, range_conds)
        }
        _ => return None,
    };
    let column = usize::from(*column);
    let [(BinOp::GtEq, low), (BinOp::Lt, high)] = interval.as_slice() else {
        return None;
    };
    if schema.columns[column].collation != Collation::Binary {
        return None;
    }
    let terms = flatten_and(condition);
    (0..terms.len()).find_map(|index| {
        let (prefix, [first, end]) = prefix_range(schema, &terms, index)?;
        let given = first.col_idx == column && first.value == *low && end.value == *high;
        given.then_some(prefix)
    })
}

/// The first text after all that begin with `prefix`, `None` if there is none.
fn successor(prefix: &str) -> Option<String> {
    let mut kept = prefix.chars();
    while let Some(last) = kept.next_back() {
        if let Some(next) = (last..=char::MAX).nth(1) {
            return Some(format!("{}{next}", kept.as_str()));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_successor_is_the_first_text_after_a_prefix() {
        for (prefix, expected) in [
            ("abc", Some("abd")),
            ("az", Some("a{")),
            ("a\u{d7ff}", Some("a\u{e000}")),
            ("a\u{10ffff}", Some("b")),
            ("\u{10ffff}", None),
            ("", None),
        ] {
            assert_eq!(successor(prefix).as_deref(), expected, "{prefix:?}");
        }
    }
}
