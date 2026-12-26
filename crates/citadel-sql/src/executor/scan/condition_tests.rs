use super::super::tests::{columns, i, schema};
use super::super::ScanReader;
use super::*;
use crate::encoding::{decode_columns, decode_stored_column_raw, encode_composite_key, encode_row};
use crate::error::SqlError;
use crate::eval::{eval_binary_op_public, eval_expr, holds, with_scoped_params, ColumnMap};
use crate::parser::{parse_sql_expr, GeneratedKind};

/// A condition that is a test of one stored column.
struct ColumnCondition<'a> {
    condition: Condition<'a>,
    schema: &'a TableSchema,
}

impl ColumnCondition<'_> {
    fn passes(&self, key: &[u8], value: &[u8]) -> Result<bool> {
        let mut row = RowRead::new(self.schema, key, value, None);
        let direct = self.condition.passes(&mut row)?;
        let mut cursor = RowRead::new(self.schema, key, value, None);
        assert_eq!(
            direct,
            self.condition.evaluate_tree(&mut cursor)? == Some(true)
        );
        Ok(direct)
    }
}

fn column_condition<'a>(expr: &'a Expr, schema: &'a TableSchema) -> Option<ColumnCondition<'a>> {
    let condition = Condition::new(expr, schema, None).unwrap();
    matches!(condition, Condition::Column(..)).then_some(ColumnCondition { condition, schema })
}

/// A table with a column of each kind that conditions tell apart. Rows can lack the last two.
fn table() -> TableSchema {
    let mut columns = columns(&[
        ("id", DataType::Integer),
        ("n", DataType::Integer),
        ("r", DataType::Real),
        ("s", DataType::Text),
        ("c", DataType::Text),
        ("b", DataType::Boolean),
        ("j", DataType::Jsonb),
        ("d", DataType::Integer),
        ("e", DataType::Text),
    ]);
    columns[4].collation = Collation::NoCase;
    columns[7].default_expr = Some(Expr::Literal(i(5)));
    schema("t", columns, vec![0])
}

/// Rows of that table, without their ids.
fn rows() -> Vec<Vec<Value>> {
    let text = |text: &str| Value::Text(text.into());
    let json = |text: &str| crate::json::text_to_jsonb(text).unwrap();
    let full = |n, r, s: &str, b, j: &str, d| {
        vec![
            i(n),
            Value::Real(r),
            text(s),
            text(s),
            Value::Boolean(b),
            json(j),
            i(d),
            text("e"),
        ]
    };
    vec![
        full(0, 0.0, "a", true, "{\"k\": 1}", 0),
        full(5, 0.5, "A", false, "[1]", 5),
        full(-3, f64::NAN, "ab", true, "{\"k\": 1, \"l\": 2}", 7),
        full(5, 2.0, "", false, "5", -1)[..6].to_vec(),
        full(7, -1.0, "7", true, "{}", 0)[..7].to_vec(),
        vec![Value::Null; 8],
        vec![Value::Null; 6],
    ]
}

const PARTS: &[&str] = &[
    "n = 5",
    "id <> 2",
    "5 > n",
    "r <= 0.5",
    "r = 2",
    "s = 'a'",
    "c = 'a'",
    "c <> 'AB'",
    "s = 7",
    "n BETWEEN 0 AND 5",
    "c NOT BETWEEN 'A' AND 'a'",
    "n IN (5, -3)",
    "c IN ('AB', '7')",
    "s NOT IN ('a', 'x', NULL)",
    "e IS NULL",
    "s IS NOT NULL",
    "d = 5",
    "d + 1 > 5",
    "b",
    "n",
    "r",
    "j @> '{\"k\": 1}'",
    "n = NULL",
    "TRUE",
    "NULL",
    "LENGTH(s) = 1",
    "n = d",
    "s LIKE 'a%'",
];

/// Checks a condition on every row against the evaluator.
fn assert_matches_evaluation(sql: &str) {
    let table = table();
    let expr = parse_sql_expr(sql).unwrap();
    let condition = Condition::new(&expr, &table, None).unwrap();
    for (id, stored) in (1..).zip(rows()) {
        let (key, value) = (encode_composite_key(&[i(id)]), encode_row(&stored));
        let decoded = decode_full_row_with_cancel(&table, &key, &value, None).unwrap();
        let ctx = EvalCtx::new(table.column_map(), &decoded);
        let expected = eval_expr(&expr, &ctx).and_then(|value| holds(&value));
        let passes = condition.passes(&mut RowRead::new(&table, &key, &value, None));
        assert_eq!(passes.unwrap(), expected.unwrap(), "{sql}: {decoded:?}");
    }
}

#[test]
fn a_condition_passes_the_rows_for_which_it_evaluates_to_true() {
    for part in PARTS {
        assert_matches_evaluation(part);
        assert_matches_evaluation(&format!("NOT ({part})"));
        for other in PARTS {
            for sql in [
                format!("({part}) AND ({other})"),
                format!("({part}) OR ({other})"),
                format!("NOT (({part}) AND ({other}))"),
                format!("NOT (({part}) OR NOT ({other}))"),
                format!("({part}) AND (({other}) OR n > 5) AND id < 6"),
            ] {
                assert_matches_evaluation(&sql);
            }
        }
    }
}

/// How a condition tests a row: `c` on a stored column, `x` by an expression on decoded ones.
fn shape(condition: &Condition<'_>) -> String {
    let parts = |parts: &[Condition<'_>]| parts.iter().map(shape).collect::<Vec<_>>().join(" ");
    match condition {
        Condition::Constant(value) => format!("{value:?}"),
        Condition::All(conditions) => format!("all({})", parts(conditions)),
        Condition::Any(conditions) => format!("any({})", parts(conditions)),
        Condition::Column(..) => "c".into(),
        Condition::Expression(_) => "x".into(),
    }
}

#[test]
fn conditions_keep_operand_order_and_group_adjacent_expressions() {
    let table = table();
    for (sql, expected, can_fail) in [
        ("n = 5", "c", false),
        ("LENGTH(s) = 1", "x", true),
        ("n = 5 AND s = 'a' AND b", "all(c c c)", false),
        ("n = 5 OR (s = 'a' AND b)", "any(c all(c c))", false),
        ("NOT (n = 5 AND s = 'a')", "any(c c)", false),
        ("NOT (n = 5 OR LENGTH(s) = 1)", "all(c x)", true),
        ("LENGTH(s) = 1 AND n = 5", "all(x c)", true),
        ("LENGTH(s) = 1 AND n = d AND n = 5", "all(x c)", true),
        ("LENGTH(s) = 1 AND n = d", "x", true),
        ("LENGTH(s) = 1 AND n + 1 = 5 AND n = d", "all(x c x)", true),
        ("n + 1 = 5 AND s = 'a'", "all(c c)", true),
        ("1 = 1 AND n = 5", "all(Some(true) c)", false),
        ("n = 5 AND 1 = 0", "all(c Some(false))", false),
        ("1 / 0 = 1 AND n = 5", "all(x c)", true),
    ] {
        let expr = parse_sql_expr(sql).unwrap();
        let condition = Condition::new(&expr, &table, None).unwrap();
        assert_eq!(shape(&condition), expected, "{sql}");
        assert_eq!(condition.can_fail(), can_fail, "{sql}");
    }
}

#[test]
fn a_value_that_is_another_one_at_each_read_is_read_once() {
    let mut columns = columns(&[
        ("id", DataType::Integer),
        ("n", DataType::Integer),
        ("v", DataType::Integer),
    ]);
    columns[2].default_expr = Some(parse_sql_expr("RANDOM()").unwrap());
    let table = schema("t", columns, vec![0]);
    for (sql, expected) in [
        ("n = 5 AND v > 0", "x"),
        ("n = 5 OR v > 0", "x"),
        ("n = 5 AND id > 1", "all(c c)"),
    ] {
        let expr = parse_sql_expr(sql).unwrap();
        let condition = Condition::new(&expr, &table, None).unwrap();
        assert_eq!(shape(&condition), expected, "{sql}");
    }
}

#[test]
fn a_reader_decodes_for_the_last_expression_only_once() {
    let table = table();
    for (sql, stored, decodes) in [
        ("n = 5", Some("c"), false),
        ("LENGTH(s) = 1", None, true),
        ("n = 5 AND LENGTH(s) = 1", Some("all(c)"), true),
        ("n = 5 AND b", Some("all(c c)"), false),
        ("n = 5 OR LENGTH(s) = 1", Some("any(c x)"), false),
    ] {
        let expr = parse_sql_expr(sql).unwrap();
        let (left, expression) = Condition::new(&expr, &table, None)
            .unwrap()
            .split_expression();
        assert_eq!(left.as_ref().map(shape).as_deref(), stored, "{sql}");
        assert_eq!(expression.is_some(), decodes, "{sql}");
    }
}

#[test]
fn containment_of_a_constant_document_is_tested_as_stored() {
    let table = table();
    let params = [Value::Text("{\"x\": 1}".into())];
    for (sql, as_stored) in [
        ("j @> $1::jsonb", true),
        ("j @> '{\"x\": 1}'", true),
        ("j @> JSONB_BUILD_OBJECT('x', RANDOM())", false),
        ("j @> JSONB_BUILD_OBJECT('x', id)", false),
        ("s @> '{\"x\": 1}'", false),
    ] {
        let expr = parse_sql_expr(sql).unwrap();
        let tested = with_scoped_params(&params, || column_condition(&expr, &table).is_some());
        assert_eq!(tested, as_stored, "{sql}");
    }
}

#[test]
fn raw_values_compare_as_the_operator_says() {
    for (stored, op, expected) in [
        (5, BinOp::Eq, true),
        (6, BinOp::Eq, false),
        (6, BinOp::NotEq, true),
        (5, BinOp::NotEq, false),
        (4, BinOp::Lt, true),
        (5, BinOp::Lt, false),
        (5, BinOp::LtEq, true),
        (6, BinOp::Gt, true),
        (5, BinOp::GtEq, true),
        (4, BinOp::GtEq, false),
    ] {
        let holds = raw_comparison_holds(&RawColumn::Integer(stored), op, &i(5));
        assert_eq!(holds.unwrap(), expected, "{stored} {op:?} 5");
    }
}

#[test]
fn a_comparison_with_a_constant_is_tested_as_stored() {
    let ts = schema(
        "t",
        columns(&[("id", DataType::Integer), ("v", DataType::Integer)]),
        vec![0],
    );
    let expr = Expr::BinaryOp {
        left: Box::new(Expr::Column("v".into())),
        op: BinOp::Eq,
        right: Box::new(Expr::Literal(i(7))),
    };
    assert!(column_condition(&expr, &ts).is_some());
}

#[test]
fn a_comparison_of_an_unknown_column_is_left_to_the_evaluator() {
    let ts = schema("t", columns(&[("id", DataType::Integer)]), vec![0]);
    let expr = Expr::BinaryOp {
        left: Box::new(Expr::Column("missing".into())),
        op: BinOp::Eq,
        right: Box::new(Expr::Literal(i(1))),
    };
    assert!(column_condition(&expr, &ts).is_none());
}

fn typed_predicate_row(values: &[Value], v2: bool) -> Vec<u8> {
    if v2 {
        return encode_row(values);
    }
    let mut encoded = (values.len() as u16).to_le_bytes().to_vec();
    encoded.resize(2 + values.len().div_ceil(8), 0);
    for (idx, value) in values.iter().enumerate() {
        let (tag, body) = match value {
            Value::Null => {
                encoded[2 + idx / 8] |= 1 << (idx % 8);
                continue;
            }
            Value::Integer(value) => (DataType::Integer.type_tag(), value.to_le_bytes().to_vec()),
            Value::Real(value) => (DataType::Real.type_tag(), value.to_le_bytes().to_vec()),
            Value::Text(value) => (DataType::Text.type_tag(), value.as_bytes().to_vec()),
            _ => panic!("unsupported fixture value: {value:?}"),
        };
        encoded.push(tag);
        encoded.extend_from_slice(&(body.len() as u32).to_le_bytes());
        encoded.extend_from_slice(&body);
    }
    assert_eq!(crate::encoding::decode_row(&encoded).unwrap(), values);
    encoded
}

fn assert_typed_predicate_comparisons(
    table: &TableSchema,
    column: &str,
    key: &[u8],
    encoded: &[u8],
    value: &Value,
    literal: &Value,
) {
    let eval_columns = columns(&[(
        column,
        table.columns[table.column_index(column).unwrap()].data_type,
    )]);
    let col_map = ColumnMap::new(&eval_columns);
    let row = [value.clone()];
    let ctx = EvalCtx::new(&col_map, &row);
    for op in [
        BinOp::Eq,
        BinOp::NotEq,
        BinOp::Lt,
        BinOp::LtEq,
        BinOp::Gt,
        BinOp::GtEq,
    ] {
        for reversed in [false, true] {
            let mut left = Expr::Column(column.into());
            let mut right = Expr::Literal(literal.clone());
            if reversed {
                std::mem::swap(&mut left, &mut right);
            }
            let expr = Expr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
            };
            let expected = eval_expr(&expr, &ctx).unwrap();
            let predicate = column_condition(&expr, table).unwrap();
            assert_eq!(
                predicate.passes(key, encoded).unwrap(),
                matches!(expected, Value::Boolean(true)),
                "value={value:?}, literal={literal:?}, op={op:?}, reversed={reversed}"
            );
        }
    }
}

fn check_real_column_integer_literal(v2: bool) {
    let table = schema(
        "t",
        columns(&[
            ("id", DataType::Integer),
            ("prefix", DataType::Text),
            ("v", DataType::Real),
        ]),
        vec![0],
    );
    let key = encode_composite_key(&[i(7)]);
    for value in [
        Value::Real(1.0),
        Value::Real(-1.0),
        Value::Real(1.5),
        Value::Null,
    ] {
        for prefix in [
            Value::Text("preceding variable-width cell".into()),
            Value::Null,
        ] {
            let encoded = typed_predicate_row(&[prefix, value.clone()], v2);
            assert_typed_predicate_comparisons(&table, "v", &key, &encoded, &value, &i(1));
        }
    }
}

#[test]
fn typed_simple_predicate_real_column_integer_literal_v1() {
    check_real_column_integer_literal(false);
}

#[test]
fn typed_simple_predicate_real_column_integer_literal_v2() {
    check_real_column_integer_literal(true);
}

#[test]
fn typed_simple_predicate_integer_column_and_mixed_literals() {
    let table = schema(
        "t",
        columns(&[("id", DataType::Integer), ("v", DataType::Integer)]),
        vec![0],
    );
    let key = encode_composite_key(&[i(7)]);
    for v2 in [false, true] {
        for value in [i(-1), i(1), i(2), Value::Null] {
            let encoded = typed_predicate_row(std::slice::from_ref(&value), v2);
            for literal in [i(1), Value::Real(1.0), Value::Real(1.5)] {
                assert_typed_predicate_comparisons(&table, "v", &key, &encoded, &value, &literal);
            }
        }
    }
}

#[test]
fn typed_simple_predicate_uses_real_and_integer_defaults_only_for_missing_cells() {
    let key = encode_composite_key(&[i(7)]);
    for (data_type, default) in [
        (DataType::Real, Value::Real(1.0)),
        (DataType::Integer, i(1)),
    ] {
        let mut cols = columns(&[
            ("id", DataType::Integer),
            ("prefix", DataType::Text),
            ("v", data_type),
        ]);
        cols[2].default_expr = Some(Expr::Literal(default.clone()));
        let table = schema("t", cols, vec![0]);
        for v2 in [false, true] {
            let prefix = Value::Text("older row".into());
            let missing = typed_predicate_row(std::slice::from_ref(&prefix), v2);
            assert_typed_predicate_comparisons(&table, "v", &key, &missing, &default, &i(1));
            let stored_null = typed_predicate_row(&[prefix, Value::Null], v2);
            assert_typed_predicate_comparisons(
                &table,
                "v",
                &key,
                &stored_null,
                &Value::Null,
                &i(1),
            );
        }
    }
}

#[test]
fn typed_simple_predicate_single_real_primary_key() {
    let table = schema("t", columns(&[("v", DataType::Real)]), vec![0]);
    for value in [Value::Real(-1.0), Value::Real(1.0), Value::Real(1.5)] {
        let key = encode_composite_key(std::slice::from_ref(&value));
        assert_typed_predicate_comparisons(&table, "v", &key, &[], &value, &i(1));
    }
}

#[test]
fn typed_simple_predicate_compound_real_primary_key() {
    let table = schema(
        "t",
        columns(&[("id", DataType::Integer), ("v", DataType::Real)]),
        vec![0, 1],
    );
    for value in [Value::Real(-1.0), Value::Real(1.0), Value::Real(1.5)] {
        let key = encode_composite_key(&[i(7), value.clone()]);
        assert_typed_predicate_comparisons(&table, "v", &key, &[], &value, &i(1));
    }
}

#[test]
fn typed_simple_predicate_single_integer_primary_key() {
    let table = schema("t", columns(&[("v", DataType::Integer)]), vec![0]);
    for value in [i(-1), i(1), i(2)] {
        let key = encode_composite_key(std::slice::from_ref(&value));
        assert_typed_predicate_comparisons(&table, "v", &key, &[], &value, &Value::Real(1.0));
    }
}

#[test]
fn typed_simple_predicate_truncated_integer_rows_return_errors() {
    let table = schema(
        "t",
        columns(&[
            ("id", DataType::Integer),
            ("prefix", DataType::Text),
            ("v", DataType::Integer),
        ]),
        vec![0],
    );
    let expr = Expr::BinaryOp {
        left: Box::new(Expr::Column("v".into())),
        op: BinOp::Eq,
        right: Box::new(Expr::Literal(i(1))),
    };
    let predicate = column_condition(&expr, &table).unwrap();
    for v2 in [false, true] {
        let encoded = typed_predicate_row(&[Value::Text("prefix".into()), i(1)], v2);
        for end in 0..encoded.len() {
            assert!(
                matches!(
                    predicate.passes(&[], &encoded[..end]),
                    Err(SqlError::InvalidValue(_))
                ),
                "truncated row must return InvalidValue: v2={v2}, end={end}"
            );
        }
    }
}

#[test]
fn typed_simple_predicate_invalid_cell_tags_and_lengths_return_errors() {
    let table = schema(
        "t",
        columns(&[("id", DataType::Integer), ("v", DataType::Integer)]),
        vec![0],
    );
    let expr = Expr::BinaryOp {
        left: Box::new(Expr::Column("v".into())),
        op: BinOp::Eq,
        right: Box::new(Expr::Literal(i(1))),
    };
    let predicate = column_condition(&expr, &table).unwrap();
    for v2 in [false, true] {
        let mut encoded = typed_predicate_row(&[i(1)], v2);
        encoded[3] = u8::MAX;
        assert!(matches!(
            predicate.passes(&[], &encoded),
            Err(SqlError::InvalidValue(_))
        ));
    }
    let mut invalid_length = typed_predicate_row(&[i(1)], false);
    invalid_length[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        predicate.passes(&[], &invalid_length),
        Err(SqlError::InvalidValue(_))
    ));
}

#[test]
fn typed_simple_predicate_short_v1_integer_payload_returns_error() {
    let table = schema(
        "t",
        columns(&[("id", DataType::Integer), ("v", DataType::Integer)]),
        vec![0],
    );
    let expr = Expr::BinaryOp {
        left: Box::new(Expr::Column("v".into())),
        op: BinOp::Eq,
        right: Box::new(Expr::Literal(i(1))),
    };
    let predicate = column_condition(&expr, &table).unwrap();
    let mut encoded = typed_predicate_row(&[i(1)], false);
    encoded[4..8].copy_from_slice(&4u32.to_le_bytes());
    encoded.truncate(12);
    assert!(matches!(
        predicate.passes(&[], &encoded),
        Err(SqlError::InvalidValue(_))
    ));
}

fn typed_between_expr(negated: bool) -> Expr {
    Expr::Between {
        expr: Box::new(Expr::Column("v".into())),
        low: Box::new(Expr::Literal(i(1))),
        high: Box::new(Expr::Literal(i(2))),
        negated,
    }
}

#[test]
fn typed_between_predicate_real_rows_and_missing_defaults() {
    let mut cols = columns(&[("id", DataType::Integer), ("v", DataType::Real)]);
    cols[1].default_expr = Some(Expr::Literal(Value::Real(1.5)));
    let table = schema("t", cols, vec![0]);
    for negated in [false, true] {
        let expr = typed_between_expr(negated);
        let predicate = column_condition(&expr, &table).unwrap();
        for v2 in [false, true] {
            for (value, in_range) in [(Value::Real(0.5), false), (Value::Real(1.5), true)] {
                let encoded = typed_predicate_row(&[value], v2);
                assert_eq!(
                    predicate.passes(&[], &encoded).unwrap(),
                    in_range != negated
                );
            }
            let missing = typed_predicate_row(&[], v2);
            assert_eq!(predicate.passes(&[], &missing).unwrap(), !negated);
            let stored_null = typed_predicate_row(&[Value::Null], v2);
            assert!(!predicate.passes(&[], &stored_null).unwrap());
        }
    }
}

#[test]
fn typed_between_predicate_single_real_primary_key() {
    let table = schema("t", columns(&[("v", DataType::Real)]), vec![0]);
    for negated in [false, true] {
        let expr = typed_between_expr(negated);
        let predicate = column_condition(&expr, &table).unwrap();
        for (value, in_range) in [(Value::Real(0.5), false), (Value::Real(1.5), true)] {
            let key = encode_composite_key(&[value]);
            assert_eq!(predicate.passes(&key, &[]).unwrap(), in_range != negated);
        }
    }
}

#[test]
fn typed_between_predicate_truncated_rows_return_errors() {
    let table = schema(
        "t",
        columns(&[
            ("id", DataType::Integer),
            ("prefix", DataType::Text),
            ("v", DataType::Real),
        ]),
        vec![0],
    );
    let expr = typed_between_expr(false);
    let predicate = column_condition(&expr, &table).unwrap();
    for v2 in [false, true] {
        let encoded = typed_predicate_row(&[Value::Text("prefix".into()), Value::Real(1.5)], v2);
        for end in 0..encoded.len() {
            assert!(
                matches!(
                    predicate.passes(&[], &encoded[..end]),
                    Err(SqlError::InvalidValue(_))
                ),
                "truncated BETWEEN row: v2={v2}, end={end}"
            );
        }
    }
}

#[test]
fn typed_between_predicate_short_v1_real_payload_returns_error() {
    let table = schema(
        "t",
        columns(&[("id", DataType::Integer), ("v", DataType::Real)]),
        vec![0],
    );
    let expr = typed_between_expr(false);
    let predicate = column_condition(&expr, &table).unwrap();
    let mut encoded = typed_predicate_row(&[Value::Real(1.5)], false);
    encoded[4..8].copy_from_slice(&4u32.to_le_bytes());
    encoded.truncate(12);
    assert!(matches!(
        predicate.passes(&[], &encoded),
        Err(SqlError::InvalidValue(_))
    ));
}

fn assert_condition_matches_evaluation(
    table: &TableSchema,
    key: &[u8],
    encoded: &[u8],
    value: &Value,
    expr: &Expr,
) {
    let eval_columns = columns(&[(
        "v",
        table.columns[table.column_index("v").unwrap()].data_type,
    )]);
    let col_map = ColumnMap::new(&eval_columns);
    let row = [value.clone()];
    let expected = eval_expr(expr, &EvalCtx::new(&col_map, &row)).unwrap();
    let condition = Condition::new(expr, table, None).unwrap();
    let actual = condition.passes(&mut RowRead::new(table, key, encoded, None));
    let actual = actual.unwrap();
    assert_eq!(
        actual,
        matches!(expected, Value::Boolean(true)),
        "value={value:?}, expr={expr:?}"
    );
}

#[test]
fn typed_predicate_not_between_null_bound_preserves_unknown() {
    let table = schema(
        "t",
        columns(&[("id", DataType::Integer), ("v", DataType::Real)]),
        vec![0],
    );
    let value = Value::Real(1.5);
    let encoded = typed_predicate_row(std::slice::from_ref(&value), true);
    let expr = Expr::Between {
        expr: Box::new(Expr::Column("v".into())),
        low: Box::new(Expr::Literal(Value::Null)),
        high: Box::new(Expr::Literal(i(2))),
        negated: true,
    };
    assert_condition_matches_evaluation(&table, &[], &encoded, &value, &expr);
}

#[test]
fn typed_predicate_null_literals_and_bounds_preserve_generic_truth() {
    let value = Value::Real(1.5);
    let mut cols = columns(&[("id", DataType::Integer), ("v", DataType::Real)]);
    cols[1].default_expr = Some(Expr::Literal(value.clone()));
    let nonpk_table = schema("t", cols, vec![0]);
    let pk_table = schema("t", columns(&[("v", DataType::Real)]), vec![0]);
    let stored = typed_predicate_row(std::slice::from_ref(&value), true);
    let missing = typed_predicate_row(&[], true);
    let key = encode_composite_key(std::slice::from_ref(&value));
    let mut expressions = Vec::new();
    for op in [
        BinOp::Eq,
        BinOp::NotEq,
        BinOp::Lt,
        BinOp::LtEq,
        BinOp::Gt,
        BinOp::GtEq,
    ] {
        expressions.push(Expr::BinaryOp {
            left: Box::new(Expr::Column("v".into())),
            op,
            right: Box::new(Expr::Literal(Value::Null)),
        });
    }
    for (low, high) in [
        (Value::Null, i(2)),
        (i(1), Value::Null),
        (Value::Null, Value::Null),
        (Value::Null, i(1)),
        (i(2), Value::Null),
    ] {
        for negated in [false, true] {
            expressions.push(Expr::Between {
                expr: Box::new(Expr::Column("v".into())),
                low: Box::new(Expr::Literal(low.clone())),
                high: Box::new(Expr::Literal(high.clone())),
                negated,
            });
        }
    }
    for expr in expressions {
        for (table, row_key, encoded) in [
            (&nonpk_table, &[][..], stored.as_slice()),
            (&nonpk_table, &[][..], missing.as_slice()),
            (&pk_table, key.as_slice(), missing.as_slice()),
        ] {
            assert_condition_matches_evaluation(table, row_key, encoded, &value, &expr);
        }
    }
}

#[test]
fn typed_predicate_mixed_type_ordering_preserves_generic_semantics() {
    let table = schema(
        "t",
        columns(&[("id", DataType::Integer), ("v", DataType::Integer)]),
        vec![0],
    );
    let value = i(1);
    let encoded = typed_predicate_row(std::slice::from_ref(&value), true);
    for op in [
        BinOp::Eq,
        BinOp::NotEq,
        BinOp::Lt,
        BinOp::LtEq,
        BinOp::Gt,
        BinOp::GtEq,
    ] {
        for reversed in [false, true] {
            let mut left = Expr::Column("v".into());
            let mut right = Expr::Literal(Value::Text("1".into()));
            if reversed {
                std::mem::swap(&mut left, &mut right);
            }
            let expr = Expr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
            };
            assert_condition_matches_evaluation(&table, &[], &encoded, &value, &expr);
        }
    }
}

#[test]
fn typed_predicate_nan_comparisons_preserve_generic_semantics() {
    let table = schema(
        "t",
        columns(&[("id", DataType::Integer), ("v", DataType::Real)]),
        vec![0],
    );
    for (value, literal) in [
        (Value::Real(f64::NAN), i(1)),
        (Value::Real(1.5), Value::Real(f64::NAN)),
    ] {
        let encoded = typed_predicate_row(std::slice::from_ref(&value), true);
        for op in [
            BinOp::Eq,
            BinOp::NotEq,
            BinOp::Lt,
            BinOp::LtEq,
            BinOp::Gt,
            BinOp::GtEq,
        ] {
            let expr = Expr::BinaryOp {
                left: Box::new(Expr::Column("v".into())),
                op,
                right: Box::new(Expr::Literal(literal.clone())),
            };
            assert_condition_matches_evaluation(&table, &[], &encoded, &value, &expr);
        }
        for negated in [false, true] {
            let expr = Expr::Between {
                expr: Box::new(Expr::Column("v".into())),
                low: Box::new(Expr::Literal(literal.clone())),
                high: Box::new(Expr::Literal(i(2))),
                negated,
            };
            assert_condition_matches_evaluation(&table, &[], &encoded, &value, &expr);
        }
    }
}

#[test]
fn typed_simple_predicate_real_sql_scan_matches_integer_literals() {
    use citadel::{Argon2Profile, DatabaseBuilder};

    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseBuilder::new(dir.path().join("typed-predicate.citadel"))
        .passphrase(b"typed-predicate-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v REAL)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, -1.0), (2, 1.0), (3, 1.5), (4, NULL)")
        .unwrap();
    for (predicate, ids) in [
        ("v = 1", vec![2]),
        ("1 = v", vec![2]),
        ("v != 1", vec![1, 3]),
        ("1 != v", vec![1, 3]),
        ("v < 1", vec![1]),
        ("1 > v", vec![1]),
        ("v <= 1", vec![1, 2]),
        ("1 >= v", vec![1, 2]),
        ("v > 1", vec![3]),
        ("1 < v", vec![3]),
        ("v >= 1", vec![2, 3]),
        ("1 <= v", vec![2, 3]),
    ] {
        let result = conn
            .query(&format!("SELECT id FROM t WHERE {predicate} ORDER BY id"))
            .unwrap();
        let expected = ids.into_iter().map(|id| vec![i(id)]).collect::<Vec<_>>();
        assert_eq!(result.rows, expected, "predicate: {predicate}");
    }
    for predicate in [
        "v = NULL",
        "v != NULL",
        "v NOT BETWEEN NULL AND 2",
        "v NOT BETWEEN 1 AND NULL",
        "v < '1'",
        "'1' > v",
    ] {
        let evaluated = conn
            .query(&format!("SELECT id, ({predicate}) FROM t ORDER BY id"))
            .unwrap();
        let expected: Vec<_> = evaluated
            .rows
            .into_iter()
            .filter(|row| matches!(row[1], Value::Boolean(true)))
            .map(|mut row| vec![std::mem::take(&mut row[0])])
            .collect();
        let filtered = conn
            .query(&format!("SELECT id FROM t WHERE {predicate} ORDER BY id"))
            .unwrap();
        assert_eq!(filtered.rows, expected, "predicate: {predicate}");
    }
}

#[test]
fn between_constants_is_tested_as_stored() {
    let ts = schema(
        "t",
        columns(&[("id", DataType::Integer), ("v", DataType::Integer)]),
        vec![0],
    );
    let expr = Expr::Between {
        expr: Box::new(Expr::Column("v".into())),
        low: Box::new(Expr::Literal(i(1))),
        high: Box::new(Expr::Literal(i(10))),
        negated: false,
    };
    assert!(column_condition(&expr, &ts).is_some());
}

#[test]
fn between_of_an_unknown_column_is_left_to_the_evaluator() {
    let ts = schema("t", columns(&[("id", DataType::Integer)]), vec![0]);
    let expr = Expr::Between {
        expr: Box::new(Expr::Column("missing".into())),
        low: Box::new(Expr::Literal(i(1))),
        high: Box::new(Expr::Literal(i(2))),
        negated: false,
    };
    assert!(column_condition(&expr, &ts).is_none());
}

#[test]
fn a_comparison_with_any_constant_of_the_statement_reads_stored_bytes() {
    let table = schema(
        "t",
        columns(&[("id", DataType::Integer), ("at", DataType::Timestamp)]),
        vec![0],
    );
    let reads_bytes = |sql: &str| {
        let condition = crate::parser::parse_sql_expr(sql).unwrap();
        let params = [i(1), i(5)];
        with_scoped_params(&params, || column_condition(&condition, &table).is_some())
    };
    for sql in [
        "id > 1 + 2",
        "id = $1 + 1",
        "LENGTH('abc') <= id",
        "id - $1 < $2",
        "id BETWEEN $1 AND $2 + 1",
        "at > NOW() - INTERVAL '1 day'",
        "CURRENT_TIMESTAMP >= at",
        "at > DATETIME('now', '-1 day')",
        "at + INTERVAL '1 day' > NOW()",
        "at BETWEEN NOW() - INTERVAL '1 day' AND NOW()",
    ] {
        assert!(reads_bytes(sql), "{sql}");
    }
    for sql in [
        "id > RANDOM()",
        "id > id - 1",
        "at > CLOCK_TIMESTAMP()",
        "at BETWEEN NOW() AND CLOCK_TIMESTAMP()",
        "id > 1 / 0",
        "1 + 1 > 1",
    ] {
        assert!(!reads_bytes(sql), "{sql}");
    }
}

fn arithmetic_predicate_expr(
    operand: Expr,
    arithmetic: BinOp,
    offset: Value,
    comparison: BinOp,
    literal: Value,
    reversed: bool,
) -> Expr {
    let mut left = Expr::BinaryOp {
        left: Box::new(operand),
        op: arithmetic,
        right: Box::new(Expr::Literal(offset)),
    };
    let mut right = Expr::Literal(literal);
    if reversed {
        std::mem::swap(&mut left, &mut right);
    }
    Expr::BinaryOp {
        left: Box::new(left),
        op: comparison,
        right: Box::new(right),
    }
}

fn assert_moved_column_matches_evaluation(
    table: &TableSchema,
    key: &[u8],
    encoded: &[u8],
    value: &Value,
    expr: &Expr,
) {
    let eval_columns = columns(&[(
        "v",
        table.columns[table.column_index("v").unwrap()].data_type,
    )]);
    let col_map = ColumnMap::new(&eval_columns);
    let row = [value.clone()];
    let value_of = eval_expr(expr, &EvalCtx::new(&col_map, &row));
    let expected = value_of.and_then(|value| holds(&value));
    let predicate = column_condition(expr, table).expect("scalar arithmetic predicate");
    assert!(matches!(
        predicate.condition,
        Condition::Column(_, ColumnTest::Shifted { .. })
    ));
    let actual = predicate.passes(key, encoded);
    match (actual, expected) {
        (Ok(actual), Ok(expected)) => assert_eq!(actual, expected, "{value:?}, {expr:?}"),
        (Err(actual), Err(expected)) => {
            assert_eq!(
                actual.to_string(),
                expected.to_string(),
                "{value:?}, {expr:?}"
            );
        }
        (actual, expected) => {
            panic!("{value:?}, {expr:?}: actual={actual:?}, expected={expected:?}")
        }
    }
}

#[test]
fn arithmetic_predicates_match_scalar_evaluation_for_every_comparison() {
    use crate::datetime::{parse_date, parse_time, parse_timestamp};

    let month = Value::Interval {
        months: 1,
        days: 0,
        micros: 0,
    };
    let timestamp = |text| Value::Timestamp(parse_timestamp(text).unwrap());
    let fixtures = [
        (DataType::Integer, i(i64::MAX), i(1), i(0)),
        (DataType::Integer, i(i64::MIN), i(1), i(0)),
        (DataType::Integer, i(-7), i(3), i(-4)),
        (DataType::Integer, i(i64::MAX), i(1), Value::Null),
        (DataType::Integer, i(5), Value::Real(0.5), Value::Real(5.5)),
        (DataType::Integer, Value::Null, i(1), i(0)),
        (DataType::Integer, i(1), Value::Null, i(0)),
        (
            DataType::Real,
            Value::Real(9007199254740992.0),
            Value::Real(1.0),
            Value::Real(9007199254740992.0),
        ),
        (DataType::Real, Value::Real(-0.0), Value::Real(0.0), i(0)),
        (DataType::Real, Value::Real(f64::NAN), i(1), i(0)),
        (
            DataType::Real,
            Value::Real(f64::INFINITY),
            Value::Real(f64::INFINITY),
            i(0),
        ),
        (
            DataType::Timestamp,
            timestamp("2023-01-31 12:00:00"),
            month.clone(),
            timestamp("2023-02-28 12:00:00"),
        ),
        (
            DataType::Timestamp,
            timestamp("2024-01-31 12:00:00"),
            month.clone(),
            timestamp("2024-02-29 12:00:00"),
        ),
        (
            DataType::Timestamp,
            timestamp("2023-01-31 12:00:00"),
            timestamp("2023-01-01 12:00:00"),
            month,
        ),
        (
            DataType::Time,
            Value::Time(parse_time("23:30:00").unwrap()),
            Value::Interval {
                months: 0,
                days: 0,
                micros: 3_600_000_000,
            },
            Value::Time(parse_time("01:00:00").unwrap()),
        ),
        (
            DataType::Date,
            Value::Date(parse_date("2023-01-01").unwrap()),
            Value::Interval {
                months: 0,
                days: 1,
                micros: 0,
            },
            timestamp("2023-01-02 00:00:00"),
        ),
    ];
    for (data_type, value, offset, literal) in fixtures {
        let nonpk = schema(
            "t",
            columns(&[("id", DataType::Integer), ("v", data_type)]),
            vec![0],
        );
        let pk = schema("t", columns(&[("v", data_type)]), vec![0]);
        let compound = schema(
            "t",
            columns(&[("tenant", DataType::Integer), ("v", data_type)]),
            vec![0, 1],
        );
        let encoded = encode_row(std::slice::from_ref(&value));
        let key = encode_composite_key(std::slice::from_ref(&value));
        let compound_key = encode_composite_key(&[i(42), value.clone()]);
        for arithmetic in [BinOp::Add, BinOp::Sub] {
            for comparison in [
                BinOp::Eq,
                BinOp::NotEq,
                BinOp::Lt,
                BinOp::LtEq,
                BinOp::Gt,
                BinOp::GtEq,
            ] {
                for reversed in [false, true] {
                    let expr = arithmetic_predicate_expr(
                        Expr::Column("v".into()),
                        arithmetic,
                        offset.clone(),
                        comparison,
                        literal.clone(),
                        reversed,
                    );
                    for (table, key, row) in [
                        (&nonpk, &[][..], encoded.as_slice()),
                        (&pk, key.as_slice(), &[][..]),
                        (&compound, compound_key.as_slice(), &[][..]),
                    ] {
                        assert_moved_column_matches_evaluation(table, key, row, &value, &expr);
                    }
                }
            }
        }
    }
}

#[test]
fn arithmetic_predicates_preserve_missing_defaults_and_explicit_nulls() {
    let default = Value::Real(9007199254740992.0);
    let mut cols = columns(&[
        ("id", DataType::Integer),
        ("padding", DataType::Text),
        ("v", DataType::Real),
    ]);
    cols[2].default_expr = Some(Expr::Literal(default.clone()));
    let table = schema("t", cols, vec![0]);
    let expr = arithmetic_predicate_expr(
        Expr::Column("v".into()),
        BinOp::Add,
        Value::Real(1.0),
        BinOp::Eq,
        default.clone(),
        false,
    );
    for v2 in [false, true] {
        for (stored, expected) in [
            (vec![Value::Text("padding".into())], default.clone()),
            (
                vec![Value::Text("padding".into()), Value::Null],
                Value::Null,
            ),
            (
                vec![Value::Text("padding".into()), Value::Real(0.0)],
                Value::Real(0.0),
            ),
        ] {
            let encoded = typed_predicate_row(&stored, v2);
            assert_moved_column_matches_evaluation(&table, &[], &encoded, &expected, &expr);
        }
    }
}

#[test]
fn arithmetic_predicates_decline_unsupported_operands_and_unsafe_columns() {
    let make_expr =
        |operand| arithmetic_predicate_expr(operand, BinOp::Add, i(1), BinOp::Gt, i(0), false);
    let table = schema(
        "t",
        columns(&[("id", DataType::Integer), ("v", DataType::Integer)]),
        vec![0],
    );
    for operand in [
        Expr::Parameter(1),
        Expr::BinaryOp {
            left: Box::new(Expr::Column("v".into())),
            op: BinOp::Add,
            right: Box::new(Expr::Literal(i(1))),
        },
        Expr::Function {
            name: "ABS".into(),
            args: vec![Expr::Column("v".into())],
            distinct: false,
            filter: None,
        },
    ] {
        assert!(column_condition(&make_expr(operand), &table).is_none());
    }
    assert!(column_condition(&Expr::Literal(i(1)), &table).is_none());

    let mut variants = Vec::new();
    let mut cols = table.columns.clone();
    cols[1].generated_kind = Some(GeneratedKind::Virtual);
    cols[1].generated_expr = Some(Expr::Literal(i(1)));
    variants.push(cols);
    let mut cols = table.columns.clone();
    cols[1].default_expr = Some(Expr::Function {
        name: "RANDOM".into(),
        args: Vec::new(),
        distinct: false,
        filter: None,
    });
    variants.push(cols);
    let mut cols = table.columns.clone();
    cols[1].default_expr = Some(Expr::BinaryOp {
        left: Box::new(Expr::Literal(i(1))),
        op: BinOp::Div,
        right: Box::new(Expr::Literal(i(0))),
    });
    variants.push(cols);
    let mut cols = table.columns.clone();
    cols[1].data_type = DataType::Text;
    variants.push(cols);
    for cols in variants {
        let table = schema("t", cols, vec![0]);
        assert!(column_condition(&make_expr(Expr::Column("v".into())), &table).is_none());
    }
}

#[test]
fn arithmetic_predicates_preserve_array_and_vector_decode_errors() {
    let table = schema(
        "t",
        columns(&[
            ("id", DataType::Integer),
            ("padding", DataType::Text),
            ("v", DataType::Real),
        ]),
        vec![0],
    );
    let expr = arithmetic_predicate_expr(
        Expr::Column("v".into()),
        BinOp::Add,
        i(1),
        BinOp::Gt,
        i(0),
        false,
    );
    let predicate = column_condition(&expr, &table).unwrap();
    for value in [
        Value::Array(vec![i(1)].into()),
        Value::Vector(vec![1.0].into()),
    ] {
        for v2 in [false, true] {
            let mut encoded = encode_row(&[Value::Text("padding".into()), value.clone()]);
            if !v2 {
                encoded[1] &= 0x7f;
            }
            let decoded = decode_columns(&encoded, &[1]).unwrap();
            assert_eq!(decoded, vec![value.clone()]);
            assert_moved_column_matches_evaluation(&table, &[], &encoded, &value, &expr);
            assert!(matches!(
                predicate.passes(&[], &encoded),
                Err(SqlError::TypeMismatch { .. })
            ));

            let body_len = match decode_stored_column_raw(&encoded, 1).unwrap().unwrap() {
                RawColumn::Array(body) | RawColumn::Vector(body) => body.len(),
                _ => unreachable!(),
            };
            let body_start = encoded.len() - body_len;
            encoded[body_start] = 2;
            let expected = decode_columns(&encoded, &[1]).unwrap_err();
            assert!(matches!(expected, SqlError::InvalidValue(_)));
            let actual = predicate.passes(&[], &encoded).unwrap_err();
            assert!(matches!(actual, SqlError::InvalidValue(_)));
            assert_eq!(actual.to_string(), expected.to_string());
        }
    }
}

#[test]
fn arithmetic_predicates_coerce_integer_defaults_and_decline_invalid_defaults() {
    let arithmetic = arithmetic_predicate_expr(
        Expr::Column("v".into()),
        BinOp::Add,
        i(1),
        BinOp::Gt,
        i(0),
        false,
    );
    let direct = Expr::BinaryOp {
        left: Box::new(Expr::Column("v".into())),
        op: BinOp::Gt,
        right: Box::new(Expr::Literal(i(0))),
    };
    for (default, admitted) in [
        (Value::Null, true),
        (i(1), true),
        (Value::Real(1.0), true),
        (Value::Date(0), true),
        (Value::Time(0), true),
        (Value::Timestamp(0), true),
        (
            Value::Interval {
                months: 0,
                days: 1,
                micros: 0,
            },
            false,
        ),
        (Value::Json("{}".into()), false),
        (crate::json::text_to_jsonb("{}").unwrap(), false),
        (Value::Text("1".into()), false),
        (Value::Boolean(true), true),
        (Value::Blob(vec![1]), false),
        (Value::Array(vec![i(1)].into()), false),
        (Value::Vector(vec![1.0].into()), false),
    ] {
        // Admission uses the value after INTEGER coercion. Invalid defaults
        // decline both raw plans so stored rows need not evaluate them.
        let mut cols = columns(&[("id", DataType::Integer), ("v", DataType::Integer)]);
        cols[1].default_expr = Some(Expr::Literal(default.clone()));
        let table = schema("t", cols, vec![0]);
        assert_eq!(
            column_condition(&arithmetic, &table).is_some(),
            admitted,
            "{default:?}"
        );
        assert_eq!(
            column_condition(&direct, &table).is_some(),
            admitted,
            "{default:?}"
        );
    }
}

#[test]
fn nonscalar_arithmetic_defaults_keep_cancellable_generic_evaluation() {
    for default in [
        Value::Json("{\"key\":1}".into()),
        crate::json::text_to_jsonb("{\"key\":1}").unwrap(),
    ] {
        // Reach the JSON operator with a valid default; assigning JSON to an
        // INTEGER column now fails coercion before operator evaluation.
        let mut cols = columns(&[("id", DataType::Integer), ("v", default.data_type())]);
        cols[1].default_expr = Some(Expr::Literal(default));
        let table = schema("t", cols, vec![0]);
        let expr = arithmetic_predicate_expr(
            Expr::Column("v".into()),
            BinOp::Sub,
            Value::Text("key".into()),
            BinOp::Eq,
            crate::json::text_to_jsonb("{}").unwrap(),
            false,
        );
        assert!(column_condition(&expr, &table).is_none());
        let token = citadel::CancelToken::new();
        let reader = ScanReader::new(&table, Some(&expr), None, Some(&token)).unwrap();
        let key = encode_composite_key(&[i(1)]);
        let encoded = encode_row(&[]);
        let _cancel = crate::json::cancel_json_after(token.clone(), 1);
        token.check().unwrap();
        let error = reader.read(&key, &encoded).unwrap_err();
        assert!(matches!(
            error,
            SqlError::Storage(citadel_core::Error::Interrupted)
        ));
        assert!(token.check().is_err());
    }
}

#[test]
fn raw_predicate_comparisons_propagate_array_and_vector_decode_errors() {
    let truncated = [1, 0, 0, 0];
    for raw in [RawColumn::Array(&truncated), RawColumn::Vector(&truncated)] {
        let literal = match raw {
            RawColumn::Array(_) => Value::Array(vec![].into()),
            RawColumn::Vector(_) => Value::Vector(vec![].into()),
            _ => unreachable!(),
        };
        for op in [
            BinOp::Eq,
            BinOp::NotEq,
            BinOp::Lt,
            BinOp::LtEq,
            BinOp::Gt,
            BinOp::GtEq,
        ] {
            assert!(matches!(
                raw_comparison_holds(&raw, op, &literal),
                Err(SqlError::InvalidValue(_))
            ));
        }
    }
}

#[test]
fn compiled_raw_array_predicate_propagates_malformed_storage_error() {
    let table = schema(
        "items",
        columns(&[("id", DataType::Integer), ("v", DataType::Array)]),
        vec![0],
    );
    let literal = Value::Array(vec![Value::Integer(7)].into());
    let mut encoded = encode_row(std::slice::from_ref(&literal));
    let body_len = match decode_stored_column_raw(&encoded, 0).unwrap().unwrap() {
        RawColumn::Array(body) => body.len(),
        _ => unreachable!(),
    };
    let body_start = encoded.len() - body_len;
    encoded[body_start] = 2;
    for op in [BinOp::Eq, BinOp::NotEq, BinOp::Lt, BinOp::GtEq] {
        let expr = Expr::BinaryOp {
            left: Box::new(Expr::Column("v".into())),
            op,
            right: Box::new(Expr::Literal(literal.clone())),
        };
        let predicate = column_condition(&expr, &table).unwrap();
        assert!(matches!(
            predicate.passes(&[], &encoded),
            Err(SqlError::InvalidValue(_))
        ));
    }
}

#[test]
fn raw_array_predicates_match_operator_for_keys_cells_and_missing_defaults() {
    let array = |values: Vec<Value>| Value::Array(values.into());
    let interval = |months, days| Value::Interval {
        months,
        days,
        micros: 0,
    };
    let values = vec![
        array(vec![]),
        array(vec![interval(1, 0)]),
        array(vec![interval(0, 30)]),
        array(vec![interval(0, 31)]),
        array(vec![Value::Null, array(vec![interval(1, 0)])]),
        array(vec![Value::Null, array(vec![interval(0, 30)])]),
        array(vec![array(vec![Value::Null]), i(1)]),
        array(vec![Value::Real(f64::NAN)]),
    ];
    for value in &values {
        let single_pk = schema("single", columns(&[("v", DataType::Array)]), vec![0]);
        let composite_pk = schema(
            "composite",
            columns(&[("id", DataType::Integer), ("v", DataType::Array)]),
            vec![0, 1],
        );
        let stored = schema(
            "stored",
            columns(&[("id", DataType::Integer), ("v", DataType::Array)]),
            vec![0],
        );
        let mut default_columns = columns(&[("id", DataType::Integer), ("v", DataType::Array)]);
        default_columns[1].default_expr = Some(Expr::Literal(value.clone()));
        let defaulted = schema("defaulted", default_columns, vec![0]);
        let layouts = [
            (
                &single_pk,
                encode_composite_key(std::slice::from_ref(value)),
                encode_row(&[]),
            ),
            (
                &composite_pk,
                encode_composite_key(&[i(1), value.clone()]),
                encode_row(&[]),
            ),
            (
                &stored,
                encode_composite_key(&[i(1)]),
                encode_row(std::slice::from_ref(value)),
            ),
            (&defaulted, encode_composite_key(&[i(1)]), encode_row(&[])),
        ];
        let stands = |op, bound: &Value| {
            let compared = eval_binary_op_public(value, op, bound).unwrap();
            holds(&compared).unwrap()
        };
        for bound in &values {
            for op in [
                BinOp::Eq,
                BinOp::NotEq,
                BinOp::Lt,
                BinOp::LtEq,
                BinOp::Gt,
                BinOp::GtEq,
            ] {
                let expected = stands(op, bound);
                let expr = Expr::BinaryOp {
                    left: Box::new(Expr::Column("v".into())),
                    op,
                    right: Box::new(Expr::Parameter(1)),
                };
                with_scoped_params(std::slice::from_ref(bound), || {
                    for (table, key, encoded) in &layouts {
                        let predicate = column_condition(&expr, table)
                            .expect("bound array comparison is admitted");
                        assert_eq!(
                            predicate.passes(key, encoded).unwrap(),
                            expected,
                            "{}: {value:?} {op:?} {bound:?}",
                            table.name
                        );
                    }
                });
            }
        }
        let low = array(vec![interval(0, 30)]);
        let high = array(vec![interval(0, 31)]);
        let expected = stands(BinOp::GtEq, &low) && stands(BinOp::LtEq, &high);
        for negated in [false, true] {
            let expr = Expr::Between {
                expr: Box::new(Expr::Column("v".into())),
                low: Box::new(Expr::Literal(low.clone())),
                high: Box::new(Expr::Literal(high.clone())),
                negated,
            };
            for (table, key, encoded) in &layouts {
                let predicate = column_condition(&expr, table).unwrap();
                assert_eq!(
                    predicate.passes(key, encoded).unwrap(),
                    expected != negated,
                    "{}: {value:?} BETWEEN interval arrays, negated={negated}",
                    table.name
                );
            }
        }
    }
}

/// A stored condition and a projected expression must agree on which errors
/// are reached. In particular NULL does not settle AND or OR.
#[test]
fn conditions_preserve_errors_in_operand_order() {
    let table = table();
    let key = encode_composite_key(&[i(1)]);
    for sql in [
        "1 / n = 1 AND d = -1",
        "1 / n = 1 OR d = 0",
        "n <> 0 AND 1 / n = 1",
        "n = 0 OR 1 / n = 1",
        "NULL AND 1 / n = 1",
        "NOT (NULL OR 1 / n = 1)",
        "e = 'x' AND 1 / n = 1",
        "(n = 0 OR e = 'x') AND 1 / n = 1",
        "NOT (n = 0 AND 1 / n = 1) OR d = 0",
        "s AND d = -1",
    ] {
        let expr = parse_sql_expr(sql).unwrap();
        let condition = Condition::new(&expr, &table, None).unwrap();
        let reader = ScanReader::new(&table, Some(&expr), None, None).unwrap();
        for stored in rows() {
            let value = encode_row(&stored);
            let decoded = decode_full_row_with_cancel(&table, &key, &value, None).unwrap();
            let ctx = EvalCtx::new(table.column_map(), &decoded);
            let expected = eval_expr(&expr, &ctx).and_then(|v| holds(&v));
            let got = condition.passes(&mut RowRead::new(&table, &key, &value, None));
            let read = reader.read(&key, &value).map(|row| row.is_some());
            for result in [got, read] {
                assert_eq!(
                    result.as_ref().map_err(std::mem::discriminant),
                    expected.as_ref().map_err(std::mem::discriminant),
                    "{sql}: {decoded:?}"
                );
            }
        }
    }
}
