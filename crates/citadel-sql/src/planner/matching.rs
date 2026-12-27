//! Equality for a stored scalar index expression and a predicate on its table.

use crate::parser::{Expr, QuantifiedRhs};

/// Name resolution has already established the single input table. Ignore
/// qualifiers and spelling, but keep operand order. Swapping operands can
/// change both the inherited collation and which expressions are evaluated.
pub(super) fn same_expression(a: &Expr, b: &Expr) -> bool {
    use Expr::*;
    match (a, b) {
        (Literal(x), Literal(y)) => x.bit_eq(y),
        (
            Column(x) | QualifiedColumn { column: x, .. },
            Column(y) | QualifiedColumn { column: y, .. },
        ) => x.eq_ignore_ascii_case(y),
        (
            BinaryOp { op, left, right },
            BinaryOp {
                op: other,
                left: x,
                right: y,
            },
        ) => op == other && same_expression(left, x) && same_expression(right, y),
        (
            UnaryOp { op, expr },
            UnaryOp {
                op: other,
                expr: rhs,
            },
        ) => op == other && same_expression(expr, rhs),
        (
            Cast { expr, data_type },
            Cast {
                expr: rhs,
                data_type: other,
            },
        ) => data_type == other && same_expression(expr, rhs),
        (
            Collate { expr, collation },
            Collate {
                expr: rhs,
                collation: other,
            },
        ) => collation == other && same_expression(expr, rhs),
        (IsNull(x), IsNull(y)) | (IsNotNull(x), IsNotNull(y)) => same_expression(x, y),
        (
            Function {
                name,
                args,
                distinct: false,
                filter: None,
            },
            Function {
                name: other,
                args: rhs,
                distinct: false,
                filter: None,
            },
        ) => name.eq_ignore_ascii_case(other) && same_list(args, rhs),
        (Coalesce(x), Coalesce(y)) | (ArrayLiteral(x), ArrayLiteral(y)) => same_list(x, y),
        (
            InList {
                expr,
                list,
                negated,
            },
            InList {
                expr: rhs,
                list: other,
                negated: negate,
            },
        ) => negated == negate && same_expression(expr, rhs) && same_list(list, other),
        (
            Between {
                expr,
                low,
                high,
                negated,
            },
            Between {
                expr: rhs,
                low: x,
                high: y,
                negated: negate,
            },
        ) => {
            negated == negate
                && same_expression(expr, rhs)
                && same_expression(low, x)
                && same_expression(high, y)
        }
        (
            IsDistinctFrom {
                left,
                right,
                negated,
            },
            IsDistinctFrom {
                left: x,
                right: y,
                negated: negate,
            },
        ) => negated == negate && same_expression(left, x) && same_expression(right, y),
        (
            Like {
                expr,
                pattern,
                escape,
                negated,
            },
            Like {
                expr: rhs,
                pattern: other,
                escape: esc,
                negated: negate,
            },
        ) => {
            negated == negate
                && same_expression(expr, rhs)
                && same_expression(pattern, other)
                && same_option(escape.as_deref(), esc.as_deref())
        }
        (
            Case {
                operand,
                conditions,
                else_result,
            },
            Case {
                operand: rhs,
                conditions: branches,
                else_result: other,
            },
        ) => {
            same_option(operand.as_deref(), rhs.as_deref())
                && conditions.len() == branches.len()
                && conditions
                    .iter()
                    .zip(branches)
                    .all(|((test, value), (t, v))| {
                        same_expression(test, t) && same_expression(value, v)
                    })
                && same_option(else_result.as_deref(), other.as_deref())
        }
        (
            Quantified {
                left,
                op,
                quantifier,
                right: QuantifiedRhs::Array(values),
            },
            Quantified {
                left: rhs,
                op: other,
                quantifier: quant,
                right: QuantifiedRhs::Array(items),
            },
        ) => {
            op == other
                && quantifier == quant
                && same_expression(left, rhs)
                && same_expression(values, items)
        }
        // Parameters, subqueries, runtime bindings and windows are not stored index keys.
        _ => false,
    }
}

fn same_list(left: &[Expr], right: &[Expr]) -> bool {
    left.len() == right.len() && left.iter().zip(right).all(|(a, b)| same_expression(a, b))
}

fn same_option(left: Option<&Expr>, right: Option<&Expr>) -> bool {
    match (left, right) {
        (Some(x), Some(y)) => same_expression(x, y),
        (None, None) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::same_expression;
    use crate::parser::parse_sql_expr;

    #[test]
    fn index_matching_keeps_operators_types_and_argument_order() {
        for (source, other) in [
            ("x + y", "y + x"),
            ("x < y", "x > y"),
            ("-x", "x"),
            ("x IS NULL", "x IS NOT NULL"),
            ("x COLLATE NOCASE", "x COLLATE BINARY"),
            ("CAST(x AS REAL)", "CAST(x AS INTEGER)"),
            ("1", "1.0"),
            ("x IN (1,2)", "x IN (1,3)"),
            ("x IN (1,2)", "x NOT IN (1,2)"),
            ("x = ANY(ARRAY[1,2])", "x = ALL(ARRAY[1,2])"),
            ("x BETWEEN 1 AND 2", "x BETWEEN 1 AND 3"),
            ("x IS DISTINCT FROM y", "x IS NOT DISTINCT FROM y"),
            ("x LIKE 'b%'", "x LIKE 'b%' ESCAPE '!'"),
            ("CASE WHEN x THEN 1 END", "CASE WHEN x THEN 1 ELSE 2 END"),
            ("COALESCE(x,y)", "COALESCE(y,x)"),
            ("LOWER(x)", "UPPER(x)"),
        ] {
            let a = parse_sql_expr(source).unwrap();
            let b = parse_sql_expr(other).unwrap();
            assert!(same_expression(&a, &a), "{source}");
            assert!(same_expression(&b, &b), "{other}");
            assert!(!same_expression(&a, &b), "{source} versus {other}");
        }
        let a = parse_sql_expr("LOWER(items.name)").unwrap();
        let b = parse_sql_expr("lower(Name)").unwrap();
        assert!(same_expression(&a, &b));
    }
}
