use super::*;
use crate::datetime::{
    fixed_timezone, with_session_timezone, with_txn_clock, MICROS_PER_HOUR, MICROS_PER_SEC,
};
use crate::types::{Collation, ColumnDef, DataType, IndexKind};

#[test]
fn literal_resolution_takes_the_clock_and_the_zone_of_the_statement() {
    let clock = 1_700_000_000 * MICROS_PER_SEC;
    let zone = fixed_timezone(3_600).unwrap();
    let resolve = |sql| resolve_literal(&crate::parser::parse_sql_expr(sql).unwrap());
    with_session_timezone(zone, || {
        with_txn_clock(Some(clock), || {
            for (sql, expected) in [
                ("NOW()", Value::Timestamp(clock)),
                (
                    "NOW() - INTERVAL '1 second'",
                    Value::Timestamp(clock - MICROS_PER_SEC),
                ),
                ("UNIXEPOCH('now') + 1", Value::Integer(1_700_000_001)),
                (
                    "DATETIME(CAST('now' AS TEXT))",
                    Value::Timestamp(clock + MICROS_PER_HOUR),
                ),
            ] {
                assert_eq!(resolve(sql), Some(expected), "{sql}");
            }
        });
    });
}

#[test]
fn literal_resolution_does_not_evaluate_volatile_expressions() {
    for expression in [
        "RANDOM()",
        "ABS(RANDOM())",
        "CLOCK_TIMESTAMP()",
        "TO_TSQUERY(CASE WHEN RANDOM() > 0 THEN 'cat' ELSE 'dog' END)",
    ] {
        let expression = crate::parser::parse_sql_expr(expression).unwrap();
        assert!(resolve_literal(&expression).is_none(), "{expression:?}");
    }
    let query = crate::parser::parse_sql_expr("TO_TSQUERY('cat')").unwrap();
    assert!(matches!(resolve_literal(&query), Some(Value::TsQuery(_))));
    for expression in [
        "CAST(1 + 2 AS INTEGER)",
        "CAST(CASE WHEN 1 < 2 THEN 3 ELSE 4 END AS INTEGER)",
        "CAST(COALESCE(NULL, 3) AS INTEGER)",
    ] {
        let expression = crate::parser::parse_sql_expr(expression).unwrap();
        assert_eq!(resolve_literal(&expression), Some(Value::Integer(3)));
    }
    let quantified_path = Expr::Quantified {
        left: Box::new(Expr::Literal(Value::Json("{}".into()))),
        op: BinOp::JsonPathMatch,
        quantifier: crate::parser::Quantifier::Any,
        right: crate::parser::QuantifiedRhs::Array(Box::new(Expr::Literal(Value::Array(
            vec![Value::Text("$.time_tz()".into())].into(),
        )))),
    };
    assert!(!crate::eval::is_statement_constant(&quantified_path));
}

#[test]
fn a_condition_splits_at_each_and_that_is_not_inside_another_operator() {
    for (condition, parts) in [
        ("1", &["1"][..]),
        ("a AND b AND (c AND d)", &["a", "b", "c", "d"]),
        ("a OR b AND c", &["a OR b AND c"]),
        ("(a OR b) AND NOT (c AND d)", &["a OR b", "NOT (c AND d)"]),
    ] {
        let parse = |sql: &&str| crate::parser::parse_sql_expr(sql).unwrap();
        let expected: Vec<Expr> = parts.iter().map(parse).collect();
        let found = format!("{:?}", flatten_and(&parse(&condition)));
        assert_eq!(found, format!("{expected:?}"));
    }
}

/// Whether `actual` stands in the comparison `op` to `bound` by the order of values.
fn matches(actual: &Value, op: BinOp, bound: &Value) -> bool {
    let order = actual.cmp(bound);
    match op {
        BinOp::Eq => order.is_eq(),
        BinOp::Lt => order.is_lt(),
        BinOp::LtEq => order.is_le(),
        BinOp::Gt => order.is_gt(),
        BinOp::GtEq => order.is_ge(),
        _ => unreachable!(),
    }
}

#[test]
fn typed_key_bounds_preserve_numeric_comparison_sets() {
    let mut integers = vec![i64::MIN, i64::MIN + 1, i64::MAX - 1, i64::MAX, 0];
    for exponent in [0, 1, 31, 52, 53, 54, 62] {
        for sign in [-1, 1] {
            let center = sign * (1i64 << exponent);
            integers.extend([center - 1, center, center + 1]);
        }
    }
    let mut reals = vec![-0.0, 0.0];
    for &integer in &integers {
        reals.extend([integer as f64 - 0.5, integer as f64, integer as f64 + 0.5]);
    }
    let integer_values: Vec<_> = integers.into_iter().map(Value::Integer).collect();
    let real_values: Vec<_> = reals.into_iter().map(Value::Real).collect();
    for (data_type, values) in [
        (DataType::Integer, &integer_values),
        (DataType::Real, &real_values),
    ] {
        for bound in integer_values.iter().chain(&real_values) {
            let above_all_keys = data_type == DataType::Integer
                && matches!(bound, Value::Real(real) if *real >= -(i64::MIN as f64));
            for op in [BinOp::Eq, BinOp::Lt, BinOp::LtEq, BinOp::Gt, BinOp::GtEq] {
                let Some((key_op, key_bound)) = key_predicate(data_type, op, bound) else {
                    assert!(
                        op == BinOp::Eq || above_all_keys,
                        "{data_type:?} {op:?} {bound:?} bounds no keys"
                    );
                    continue;
                };
                assert_eq!(key_bound.data_type(), data_type);
                for actual in values {
                    assert_eq!(
                        matches(actual, op, bound),
                        matches(actual, key_op, &key_bound),
                        "{actual:?} {op:?} {bound:?} -> {key_op:?} {key_bound:?}"
                    );
                }
            }
        }
    }
    assert_eq!(
        key_predicate(DataType::Integer, BinOp::Eq, &Value::Real(2.0)),
        Some((BinOp::Eq, Value::Integer(2)))
    );
    assert_eq!(
        key_predicate(DataType::Integer, BinOp::Eq, &Value::Real(2f64.powi(53))),
        Some((BinOp::Eq, Value::Integer(1 << 53)))
    );
    // No REAL holds this integer, and two keys hold a zero.
    let large = Value::Integer((1 << 53) + 1);
    assert!(key_predicate(DataType::Real, BinOp::Eq, &large).is_none());
    assert!(key_predicate(DataType::Real, BinOp::Eq, &Value::Real(-0.0)).is_none());
}

#[test]
fn an_inequality_bounds_no_keys_that_sort_in_another_order_than_their_values() {
    let vector = Value::Vector(vec![1.0].into());
    let array = Value::Array(vec![Value::Integer(1)].into());
    for (data_type, bound) in [
        (DataType::Vector { dim: 1 }, &vector),
        (DataType::Array, &array),
    ] {
        for op in [BinOp::Lt, BinOp::LtEq, BinOp::Gt, BinOp::GtEq] {
            assert!(
                key_predicate(data_type, op, bound).is_none(),
                "{data_type:?} {op:?}"
            );
        }
    }
    assert_eq!(
        key_predicate(DataType::Vector { dim: 1 }, BinOp::Eq, &vector),
        Some((BinOp::Eq, vector))
    );
}

#[test]
fn a_date_or_time_key_is_bounded_by_what_a_comparison_converts() {
    use crate::eval::{eval_binary_op_public, is_truthy};

    let text = |text: &str| Value::Text(text.into());
    let stored = |data_type: DataType, spelled: &[&str]| -> Vec<Value> {
        spelled
            .iter()
            .map(|value| text(value).coerce_into(data_type).unwrap())
            .collect()
    };
    // A key type, values it holds, bounds a comparison converts to the type and bounds it
    // compares by type instead.
    let cases = [
        (
            DataType::Date,
            stored(
                DataType::Date,
                &[
                    "-infinity",
                    "1969-12-31",
                    "1970-01-01",
                    "2024-02-29",
                    "2024-03-01",
                    "infinity",
                ],
            ),
            vec![
                text("1970-01-01"),
                text("2024-02-29"),
                text("infinity"),
                Value::Integer(0),
                Value::Integer(19_782),
            ],
            vec![
                text("someday"),
                text("2024-02-29 12:00:00"),
                Value::Integer(i64::from(i32::MAX)),
                Value::Timestamp(0),
                Value::Boolean(true),
            ],
        ),
        (
            DataType::Time,
            stored(
                DataType::Time,
                &["00:00:00", "12:00:00", "23:59:59.999999", "24:00:00"],
            ),
            vec![
                text("12:00:00"),
                text("12:00"),
                Value::Integer(0),
                Value::Integer(43_200_000_000),
            ],
            vec![text("noon"), Value::Integer(-1), Value::Date(0)],
        ),
        (
            DataType::Timestamp,
            stored(
                DataType::Timestamp,
                &[
                    "-infinity",
                    "1969-12-31 23:59:59",
                    "1970-01-01 00:00:00",
                    "2024-03-01 10:50:00",
                    "2024-03-01 10:50:00.000001",
                    "infinity",
                ],
            ),
            vec![
                text("2024-03-01 10:50:00"),
                text("2024-03-01T10:50:00Z"),
                Value::Integer(0),
                Value::Integer(1_709_290_200),
                Value::Date(19_783),
            ],
            vec![
                text("soon"),
                Value::Integer(i64::MAX),
                Value::Time(0),
                Value::Boolean(true),
            ],
        ),
    ];
    for (data_type, values, converted, compared_by_type) in &cases {
        for op in [BinOp::Eq, BinOp::Lt, BinOp::LtEq, BinOp::Gt, BinOp::GtEq] {
            for bound in converted {
                let (key_op, key_bound) = key_predicate(*data_type, op, bound)
                    .unwrap_or_else(|| panic!("{data_type:?} {op:?} {bound:?} gives no key"));
                assert_eq!(key_bound.data_type(), *data_type);
                for actual in values {
                    let compared = eval_binary_op_public(actual, op, bound).unwrap();
                    assert_eq!(
                        is_truthy(&compared),
                        matches(actual, key_op, &key_bound),
                        "{actual:?} {op:?} {bound:?} -> {key_op:?} {key_bound:?}"
                    );
                }
            }
            for bound in compared_by_type {
                assert!(
                    key_predicate(*data_type, op, bound).is_none(),
                    "{data_type:?} {op:?} {bound:?}"
                );
            }
        }
    }
}

fn col(name: &str, dt: DataType, nullable: bool, pos: u16) -> ColumnDef {
    ColumnDef {
        name: name.into(),
        data_type: dt,
        nullable,
        position: pos,
        default_expr: None,
        default_sql: None,
        check_expr: None,
        check_sql: None,
        check_name: None,
        is_with_timezone: false,
        generated_expr: None,
        generated_sql: None,
        generated_kind: None,
        collation: Collation::Binary,
    }
}

fn test_schema() -> TableSchema {
    TableSchema::new(
        "users".into(),
        vec![
            col("id", DataType::Integer, false, 0),
            col("name", DataType::Text, true, 1),
            col("age", DataType::Integer, true, 2),
            col("email", DataType::Text, true, 3),
        ],
        vec![0],
        vec![
            IndexDef::from_column_lists(
                "idx_name".into(),
                vec![1],
                vec![],
                false,
                None,
                None,
                IndexKind::default(),
            ),
            IndexDef::from_column_lists(
                "idx_email".into(),
                vec![3],
                vec![],
                true,
                None,
                None,
                IndexKind::default(),
            ),
            IndexDef::from_column_lists(
                "idx_name_age".into(),
                vec![1, 2],
                vec![],
                false,
                None,
                None,
                IndexKind::default(),
            ),
        ],
        vec![],
        vec![],
    )
}

fn expression_schema(expression: &str) -> TableSchema {
    let mut schema = test_schema();
    schema.indices.truncate(1);
    schema.indices[0].keys = vec![IndexKey::Expr {
        expr: crate::parser::parse_sql_expr(expression).unwrap(),
        original_sql: expression.into(),
    }];
    schema
}

#[test]
fn numeric_cast_expression_probes_use_proven_key_types() {
    for (expression, value, encoded) in [
        ("CAST(name AS INTEGER)", Value::Real(2.0), Value::Integer(2)),
        ("CAST(name AS REAL)", Value::Integer(2), Value::Real(2.0)),
    ] {
        let schema = expression_schema(expression);
        for predicate in [format!("{expression} = $1"), format!("$1 = {expression}")] {
            let where_clause = Some(crate::parser::parse_sql_expr(&predicate).unwrap());
            let plan = crate::eval::with_scoped_params(std::slice::from_ref(&value), || {
                plan_select(&schema, &where_clause)
            });
            let ScanPlan::IndexScan { prefix, .. } = plan else {
                panic!("expected expression index: {predicate}")
            };
            assert_eq!(prefix, encode_composite_key(std::slice::from_ref(&encoded)));
        }
    }
}

#[test]
fn expression_probes_decline_unmatched_unbound_and_ambiguous_numeric_keys() {
    for (expression, predicate, params) in [
        (
            "CAST(name AS INTEGER)",
            "CAST(email AS INTEGER) = $1",
            vec![],
        ),
        (
            "CAST(name AS INTEGER)",
            "CAST(name AS INTEGER) = $1",
            vec![],
        ),
        (
            "CAST(name AS INTEGER)",
            "CAST(name AS INTEGER) = $1",
            vec![Value::Real(1.5)],
        ),
        (
            "CAST(name AS REAL)",
            "CAST(name AS REAL) = $1",
            vec![Value::Integer(0)],
        ),
        (
            "CAST(name AS REAL)",
            "CAST(name AS REAL) = $1",
            vec![Value::Real(f64::NAN)],
        ),
        (
            "CAST(name AS INTEGER)",
            "CAST(name AS INTEGER) = $1",
            vec![Value::Null],
        ),
        (
            "CAST($1 AS INTEGER)",
            "CAST($1 AS INTEGER) = $2",
            vec![Value::Integer(9), Value::Integer(9)],
        ),
        (
            "CAST(CASE WHEN age > 0 THEN $1 ELSE 0 END AS INTEGER)",
            "CAST(CASE WHEN age > 0 THEN $1 ELSE 0 END AS INTEGER) = $2",
            vec![Value::Integer(9), Value::Integer(9)],
        ),
        ("age + 0", "age + 0 = $1", vec![Value::Real(2.0)]),
        ("age + 0", "age + 0 = 2", vec![]),
    ] {
        let schema = expression_schema(expression);
        let where_clause = Some(crate::parser::parse_sql_expr(predicate).unwrap());
        let plan = crate::eval::with_scoped_params(&params, || plan_select(&schema, &where_clause));
        assert!(matches!(plan, ScanPlan::SeqScan), "{predicate}: {plan:?}");
    }
}

#[test]
fn no_where_is_seq_scan() {
    let schema = test_schema();
    let plan = plan_select(&schema, &None);
    assert!(matches!(plan, ScanPlan::SeqScan));
}

#[test]
fn pk_equality_is_pk_lookup() {
    let schema = test_schema();
    let where_clause = Some(Expr::BinaryOp {
        left: Box::new(Expr::Column("id".into())),
        op: BinOp::Eq,
        right: Box::new(Expr::Literal(Value::Integer(42))),
    });
    let plan = plan_select(&schema, &where_clause);
    match plan {
        ScanPlan::PkLookup {
            pk_values,
            full_cover,
        } => {
            assert_eq!(pk_values, vec![Value::Integer(42)]);
            assert!(full_cover);
        }
        other => panic!("expected PkLookup, got {other:?}"),
    }
}

#[test]
fn unique_index_equality() {
    let schema = test_schema();
    let where_clause = Some(Expr::BinaryOp {
        left: Box::new(Expr::Column("email".into())),
        op: BinOp::Eq,
        right: Box::new(Expr::Literal(Value::Text("alice@test.com".into()))),
    });
    let plan = plan_select(&schema, &where_clause);
    match plan {
        ScanPlan::IndexScan {
            index_name,
            is_unique,
            num_prefix_cols,
            ..
        } => {
            assert_eq!(index_name, "idx_email");
            assert!(is_unique);
            assert_eq!(num_prefix_cols, 1);
        }
        other => panic!("expected IndexScan, got {other:?}"),
    }
}

#[test]
fn non_unique_index_equality() {
    let schema = test_schema();
    let where_clause = Some(Expr::BinaryOp {
        left: Box::new(Expr::Column("name".into())),
        op: BinOp::Eq,
        right: Box::new(Expr::Literal(Value::Text("Alice".into()))),
    });
    let plan = plan_select(&schema, &where_clause);
    match plan {
        ScanPlan::IndexScan {
            index_name,
            num_prefix_cols,
            ..
        } => {
            assert!(index_name == "idx_name" || index_name == "idx_name_age");
            assert_eq!(num_prefix_cols, 1);
        }
        other => panic!("expected IndexScan, got {other:?}"),
    }
}

#[test]
fn composite_index_full_prefix() {
    let schema = test_schema();
    let where_clause = Some(Expr::BinaryOp {
        left: Box::new(Expr::BinaryOp {
            left: Box::new(Expr::Column("name".into())),
            op: BinOp::Eq,
            right: Box::new(Expr::Literal(Value::Text("Alice".into()))),
        }),
        op: BinOp::And,
        right: Box::new(Expr::BinaryOp {
            left: Box::new(Expr::Column("age".into())),
            op: BinOp::Eq,
            right: Box::new(Expr::Literal(Value::Integer(30))),
        }),
    });
    let plan = plan_select(&schema, &where_clause);
    match plan {
        ScanPlan::IndexScan {
            index_name,
            num_prefix_cols,
            ..
        } => {
            assert_eq!(index_name, "idx_name_age");
            assert_eq!(num_prefix_cols, 2);
        }
        other => panic!("expected IndexScan, got {other:?}"),
    }
}

#[test]
fn range_scan_on_indexed_column() {
    let schema = test_schema();
    let where_clause = Some(Expr::BinaryOp {
        left: Box::new(Expr::Column("name".into())),
        op: BinOp::Gt,
        right: Box::new(Expr::Literal(Value::Text("M".into()))),
    });
    let plan = plan_select(&schema, &where_clause);
    match plan {
        ScanPlan::IndexScan {
            range_conds,
            num_prefix_cols,
            ..
        } => {
            assert_eq!(num_prefix_cols, 0);
            assert_eq!(range_conds.len(), 1);
            assert_eq!(range_conds[0].0, BinOp::Gt);
        }
        other => panic!("expected IndexScan, got {other:?}"),
    }
}

#[test]
fn composite_equality_plus_range() {
    let schema = test_schema();
    let where_clause = Some(Expr::BinaryOp {
        left: Box::new(Expr::BinaryOp {
            left: Box::new(Expr::Column("name".into())),
            op: BinOp::Eq,
            right: Box::new(Expr::Literal(Value::Text("Alice".into()))),
        }),
        op: BinOp::And,
        right: Box::new(Expr::BinaryOp {
            left: Box::new(Expr::Column("age".into())),
            op: BinOp::Gt,
            right: Box::new(Expr::Literal(Value::Integer(25))),
        }),
    });
    let plan = plan_select(&schema, &where_clause);
    match plan {
        ScanPlan::IndexScan {
            index_name,
            num_prefix_cols,
            range_conds,
            ..
        } => {
            assert_eq!(index_name, "idx_name_age");
            assert_eq!(num_prefix_cols, 1);
            assert_eq!(range_conds.len(), 1);
        }
        other => panic!("expected IndexScan, got {other:?}"),
    }
}

#[test]
fn or_condition_falls_back_to_seq_scan() {
    let schema = test_schema();
    let where_clause = Some(Expr::BinaryOp {
        left: Box::new(Expr::BinaryOp {
            left: Box::new(Expr::Column("name".into())),
            op: BinOp::Eq,
            right: Box::new(Expr::Literal(Value::Text("Alice".into()))),
        }),
        op: BinOp::Or,
        right: Box::new(Expr::BinaryOp {
            left: Box::new(Expr::Column("name".into())),
            op: BinOp::Eq,
            right: Box::new(Expr::Literal(Value::Text("Bob".into()))),
        }),
    });
    let plan = plan_select(&schema, &where_clause);
    assert!(matches!(plan, ScanPlan::SeqScan));
}

#[test]
fn non_indexed_column_is_seq_scan() {
    let schema = test_schema();
    let where_clause = Some(Expr::BinaryOp {
        left: Box::new(Expr::Column("age".into())),
        op: BinOp::Eq,
        right: Box::new(Expr::Literal(Value::Integer(30))),
    });
    let plan = plan_select(&schema, &where_clause);
    assert!(matches!(plan, ScanPlan::SeqScan));
}

#[test]
fn reversed_literal_column() {
    let schema = test_schema();
    let where_clause = Some(Expr::BinaryOp {
        left: Box::new(Expr::Literal(Value::Integer(42))),
        op: BinOp::Eq,
        right: Box::new(Expr::Column("id".into())),
    });
    let plan = plan_select(&schema, &where_clause);
    assert!(matches!(plan, ScanPlan::PkLookup { .. }));
}

#[test]
fn reversed_comparison_flips_op() {
    let schema = test_schema();
    let where_clause = Some(Expr::BinaryOp {
        left: Box::new(Expr::Literal(Value::Text("m".into()))),
        op: BinOp::Lt,
        right: Box::new(Expr::Column("name".into())),
    });
    let plan = plan_select(&schema, &where_clause);
    match plan {
        ScanPlan::IndexScan { range_conds, .. } => {
            assert_eq!(range_conds, vec![(BinOp::Gt, Value::Text("m".into()))]);
        }
        other => panic!("expected IndexScan, got {other:?}"),
    }
}

#[test]
fn prefers_unique_index() {
    let schema = TableSchema::new(
        "t".into(),
        vec![
            col("id", DataType::Integer, false, 0),
            col("code", DataType::Text, false, 1),
        ],
        vec![0],
        vec![
            IndexDef::from_column_lists(
                "idx_code".into(),
                vec![1],
                vec![],
                false,
                None,
                None,
                IndexKind::default(),
            ),
            IndexDef::from_column_lists(
                "idx_code_uniq".into(),
                vec![1],
                vec![],
                true,
                None,
                None,
                IndexKind::default(),
            ),
        ],
        vec![],
        vec![],
    );
    let where_clause = Some(Expr::BinaryOp {
        left: Box::new(Expr::Column("code".into())),
        op: BinOp::Eq,
        right: Box::new(Expr::Literal(Value::Text("X".into()))),
    });
    let plan = plan_select(&schema, &where_clause);
    match plan {
        ScanPlan::IndexScan {
            index_name,
            is_unique,
            ..
        } => {
            assert_eq!(index_name, "idx_code_uniq");
            assert!(is_unique);
        }
        other => panic!("expected IndexScan, got {other:?}"),
    }
}

#[test]
fn prefers_more_equality_columns() {
    let schema = test_schema();
    let where_clause = Some(Expr::BinaryOp {
        left: Box::new(Expr::BinaryOp {
            left: Box::new(Expr::Column("name".into())),
            op: BinOp::Eq,
            right: Box::new(Expr::Literal(Value::Text("Alice".into()))),
        }),
        op: BinOp::And,
        right: Box::new(Expr::BinaryOp {
            left: Box::new(Expr::Column("age".into())),
            op: BinOp::Eq,
            right: Box::new(Expr::Literal(Value::Integer(30))),
        }),
    });
    let plan = plan_select(&schema, &where_clause);
    match plan {
        ScanPlan::IndexScan {
            index_name,
            num_prefix_cols,
            ..
        } => {
            assert_eq!(index_name, "idx_name_age");
            assert_eq!(num_prefix_cols, 2);
        }
        other => panic!("expected IndexScan, got {other:?}"),
    }
}

fn schema_with_partial_index(name: &str, predicate_sql: &str) -> TableSchema {
    let predicate_expr = crate::parser::parse_sql_expr(predicate_sql).unwrap();
    TableSchema::new(
        "users".into(),
        vec![
            col("id", DataType::Integer, false, 0),
            col("email", DataType::Text, true, 1),
            col("deleted_at", DataType::Integer, true, 2),
        ],
        vec![0],
        vec![IndexDef::from_column_lists(
            name.into(),
            vec![1],
            vec![],
            true,
            Some(predicate_sql.into()),
            Some(predicate_expr),
            IndexKind::default(),
        )],
        vec![],
        vec![],
    )
}

#[test]
fn partial_index_picked_when_predicate_matches_exactly() {
    let schema = schema_with_partial_index("u_active", "deleted_at IS NULL");
    let where_clause =
        Some(crate::parser::parse_sql_expr("email = 'a@x' AND deleted_at IS NULL").unwrap());
    let plan = plan_select(&schema, &where_clause);
    match plan {
        ScanPlan::IndexScan { index_name, .. } => assert_eq!(index_name, "u_active"),
        other => panic!("expected IndexScan, got {other:?}"),
    }
}

#[test]
fn partial_index_skipped_when_predicate_missing() {
    let schema = schema_with_partial_index("u_active", "deleted_at IS NULL");
    let where_clause = Some(crate::parser::parse_sql_expr("email = 'a@x'").unwrap());
    let plan = plan_select(&schema, &where_clause);
    assert!(
        !matches!(plan, ScanPlan::IndexScan { .. }),
        "expected non-index plan, got IndexScan"
    );
}

#[test]
fn partial_index_picked_via_is_not_null_implication() {
    let schema = schema_with_partial_index("u_present", "email IS NOT NULL");
    let where_clause = Some(crate::parser::parse_sql_expr("email = 'a@x'").unwrap());
    let plan = plan_select(&schema, &where_clause);
    match plan {
        ScanPlan::IndexScan { index_name, .. } => assert_eq!(index_name, "u_present"),
        other => panic!("expected IndexScan, got {other:?}"),
    }
}

#[test]
fn partial_index_skipped_when_unrelated_predicate() {
    let schema = schema_with_partial_index("u_active", "deleted_at IS NULL");
    let where_clause =
        Some(crate::parser::parse_sql_expr("email = 'a@x' AND deleted_at = 100").unwrap());
    let plan = plan_select(&schema, &where_clause);
    assert!(
        !matches!(plan, ScanPlan::IndexScan { .. }),
        "expected non-index plan, got IndexScan"
    );
}

/// The lists of columns a plan must give its rows in the order of, and those it must not.
type Orders<'a> = (&'a [&'a [u16]], &'a [&'a [u16]]);

/// Asserts the plan of each condition gives its rows in the order of each list of columns
/// named first with it and of none named second.
fn assert_sorted_lists(schema: &TableSchema, cases: &[(&str, Orders<'_>)]) {
    for (condition, (sorted, unsorted)) in cases {
        let where_clause =
            (!condition.is_empty()).then(|| crate::parser::parse_sql_expr(condition).unwrap());
        let plan = plan_select(schema, &where_clause);
        for (lists, expected) in [(sorted, true), (unsorted, false)] {
            for columns in lists.iter() {
                assert_eq!(
                    plan_sorts_by(schema, &plan, columns),
                    expected,
                    "{condition:?} by {columns:?}: {plan:?}"
                );
            }
        }
    }
}

#[test]
fn a_plan_gives_its_rows_in_the_order_of_the_columns_it_reads_along() {
    let (id, name, age, email) = (0, 1, 2, 3);
    // The table comes in the order of its key, and no two rows share a key: whatever a
    // list names after it decides nothing.
    let key: Orders<'_> = (&[&[id], &[id, name]], &[&[name], &[name, id], &[email]]);
    assert_sorted_lists(
        &test_schema(),
        &[
            ("", key),
            ("id > 5", key),
            ("id IN (3, 1, 2)", key),
            // An index range comes in the order of its column, then of the key.
            (
                "name > 'M'",
                (
                    &[&[name], &[name, id], &[name, name, id]],
                    &[&[id], &[age], &[name, age], &[id, name]],
                ),
            ),
            // Held to one value, an index's first column sorts nothing and leaves its
            // second in order.
            (
                "name = 'Alice' AND age > 25",
                (
                    &[&[age], &[age, id], &[name], &[name, age], &[age, name, id]],
                    &[&[id], &[email], &[id, age]],
                ),
            ),
            // Held to one value each, every column of an index leaves the key's order.
            (
                "name = 'Alice' AND age = 30",
                (
                    &[&[id], &[name], &[age, name, id], &[name, id, email]],
                    &[&[email], &[email, id]],
                ),
            ),
            // The entries of a unique index end with the key where they hold a NULL.
            (
                "email = 'a@x'",
                (&[&[id], &[email], &[email, id, name]], &[&[name], &[age]]),
            ),
        ],
    );

    let pairs = TableSchema::new(
        "pairs".into(),
        vec![
            col("a", DataType::Integer, false, 0),
            col("b", DataType::Integer, false, 1),
            col("n", DataType::Integer, true, 2),
        ],
        vec![0, 1],
        vec![],
        vec![],
        vec![],
    );
    let (a, b, n) = (0, 1, 2);
    // A key of two columns comes in the order of the first and then of the second.
    let whole: Orders<'_> = (
        &[&[a], &[a, b], &[a, b, n]],
        &[&[b], &[b, a], &[n], &[a, n]],
    );
    assert_sorted_lists(
        &pairs,
        &[
            ("", whole),
            ("n = 1", whole),
            // The first held to one value, the second sorts alone.
            (
                "a = 3",
                (&[&[a], &[b], &[a, b], &[b, a], &[b, n]], &[&[n], &[n, b]]),
            ),
            // One row comes in every order.
            ("a = 3 AND b = 4", (&[&[a], &[b], &[n], &[n, a]], &[])),
        ],
    );

    // The entries that share the first column of an index come in the order of its second
    // as the index folds it: not in the column's own order nor, after it, in the key's.
    let mut folded = test_schema();
    folded.indices = vec![IndexDef::from_column_lists(
        "idx_age_name".into(),
        vec![age, name],
        vec![Collation::Binary, Collation::NoCase],
        false,
        None,
        None,
        IndexKind::default(),
    )];
    assert_sorted_lists(
        &folded,
        &[("age = 30", (&[&[age]], &[&[name], &[id], &[name, id]]))],
    );
}
