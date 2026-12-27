//! When a probe may skip a row without suppressing an evaluation error.
use super::{
    extract_simple_predicate, resolve_column_name, resolve_literal, truth, BinOp, ColumnDef,
    DataType, Expr, Listed, SimplePredicate, TableSchema, Value,
};

/// A missing cell with a literal of its declared type needs no conversion.
/// Virtual columns and computed defaults may still fail while being read.
pub(super) fn can_skip_column(column: &ColumnDef) -> bool {
    !column.is_virtual()
        && match &column.default_expr {
            None => true,
            Some(Expr::Literal(value)) => {
                value.data_type() == column.data_type || (value.is_null() && column.nullable)
            }
            _ => false,
        }
}

/// Rows an equality probe must retain to preserve short-circuit evaluation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProbeRows {
    Matches,
    MatchesOrNull,
}

/// A probe skips earlier tests on every row it discards. A NULL result
/// would also run later tests, even though the row cannot pass.
pub(crate) fn probe_rows(
    schema: &TableSchema,
    terms: &[&Expr],
    index: usize,
    column: usize,
    nullable_rhs: bool,
) -> Option<ProbeRows> {
    let def = &schema.columns[column];
    let safe = |expr: &&Expr| infallible_filter(schema, expr);
    if !can_skip_column(def) || !terms[..index].iter().all(safe) {
        return None;
    }
    if (!def.nullable && !nullable_rhs) || terms[index + 1..].iter().all(safe) {
        Some(ProbeRows::Matches)
    } else if nullable_rhs {
        // Even a non-null value outside this list can give UNKNOWN.
        None
    } else {
        Some(ProbeRows::MatchesOrNull)
    }
}

pub(super) fn can_prune(
    schema: &TableSchema,
    terms: &[&Expr],
    index: usize,
    column: usize,
    nullable_rhs: bool,
) -> bool {
    probe_rows(schema, terms, index, column, nullable_rhs) == Some(ProbeRows::Matches)
}

/// Division and remainder by a fixed integer are total except at zero
/// and at MIN / -1 (MIN % -1 also overflows with checked arithmetic).
fn infallible_integer(schema: &TableSchema, expr: &Expr) -> bool {
    match expr {
        Expr::Literal(Value::Integer(_)) => true,
        Expr::BinaryOp {
            left,
            op: BinOp::Div | BinOp::Mod,
            right,
        } if matches!(right.as_ref(), Expr::Literal(Value::Integer(n)) if *n != 0 && *n != -1) => {
            infallible_integer(schema, left)
        }
        _ => resolve_column_name(expr)
            .and_then(|name| schema.column_index(name))
            .is_some_and(|index| {
                let column = &schema.columns[index];
                column.data_type == DataType::Integer && can_skip_column(column)
            }),
    }
}

fn infallible_operand(schema: &TableSchema, expr: &Expr) -> bool {
    if let Some(name) = resolve_column_name(expr) {
        return schema
            .column_index(name)
            .is_some_and(|i| can_skip_column(&schema.columns[i]));
    }
    infallible_integer(schema, expr) || resolve_literal(expr).is_some()
}

pub(crate) fn infallible_filter(schema: &TableSchema, expr: &Expr) -> bool {
    let operand = match expr {
        Expr::BinaryOp {
            op: BinOp::And | BinOp::Or,
            left,
            right,
        } => {
            return infallible_filter(schema, left) && infallible_filter(schema, right);
        }
        Expr::BinaryOp { left, op, right } if op.is_comparison() => {
            return infallible_operand(schema, left) && infallible_operand(schema, right);
        }
        Expr::IsNull(operand) | Expr::IsNotNull(operand) => operand.as_ref(),
        Expr::Between {
            expr, low, high, ..
        } if resolve_literal(low).is_some() && resolve_literal(high).is_some() => expr.as_ref(),
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } if crate::eval::LikePattern::of_constants(pattern, escape.as_deref()).is_some() => {
            expr.as_ref()
        }
        _ => match Listed::of(expr) {
            Some(list) if list.values(usize::MAX).is_some() => list.operand,
            _ => return resolve_literal(expr).is_some_and(|value| truth(&value).is_ok()),
        },
    };
    resolve_column_name(operand)
        .and_then(|name| schema.column_index(name))
        .is_some_and(|index| {
            let column = &schema.columns[index];
            can_skip_column(column)
                && (!matches!(expr, Expr::Like { .. }) || column.data_type == DataType::Text)
        })
}

/// An equality or range can seek past an earlier error. It can also
/// discard a NULL before an error on its right. Find that boundary once,
/// reusing the comparisons already resolved by the planner.
pub(super) fn restrict_probes(
    schema: &TableSchema,
    predicates: &[&Expr],
    simple: &mut [Option<SimplePredicate>],
) {
    if predicates.len() < 2 {
        return;
    }
    let first = predicates
        .iter()
        .zip(simple.iter())
        .position(|(expr, test)| match test {
            Some(test) => !can_skip_column(&schema.columns[test.col_idx]),
            None => !infallible_filter(schema, expr),
        });
    if let Some(first) = first {
        simple[first..].fill_with(|| None);
        for test in &mut simple[..first] {
            if test
                .as_ref()
                .is_some_and(|test| schema.columns[test.col_idx].nullable || test.value.is_null())
            {
                *test = None;
            }
        }
    }
}

/// A partial index omits both FALSE and NULL. Only FALSE prevents a later
/// operand of AND from running. With a fallible suffix, require a two-valued
/// predicate or a preceding guard that has already excluded NULL.
pub(super) fn partial_guard(schema: &TableSchema, terms: &[&Expr], position: usize) -> bool {
    let safe = |term: &&Expr| infallible_filter(schema, term);
    let before = &terms[..position];
    if !before.iter().all(safe) {
        return false;
    }
    let predicate = terms[position];
    if terms[position + 1..].iter().all(safe)
        || matches!(predicate, Expr::IsNull(_) | Expr::IsNotNull(_))
    {
        return true;
    }
    let Some(test) = extract_simple_predicate(predicate, schema) else {
        return false;
    };
    let column = &schema.columns[test.col_idx];
    if !can_skip_column(column)
        || test.value.is_null()
        || column.data_type != test.value.data_type()
    {
        return false;
    }
    if !column.nullable {
        return true;
    }
    before.iter().any(|term| {
        let Expr::IsNotNull(operand) = term else {
            return false;
        };
        resolve_column_name(operand).and_then(|name| schema.column_index(name))
            == Some(test.col_idx)
    })
}
