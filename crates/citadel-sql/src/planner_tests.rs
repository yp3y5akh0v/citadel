use super::*;
use crate::types::{Collation, ColumnDef, DataType, IndexKind};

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

const INEQUALITIES: [BinOp; 4] = [BinOp::Lt, BinOp::LtEq, BinOp::Gt, BinOp::GtEq];

/// Integers and the reals around them, up to the ends of both types.
fn stored_numbers() -> [(DataType, Vec<Value>); 2] {
    let mut integers = vec![i64::MIN, i64::MIN + 1, i64::MAX - 1, i64::MAX, 0];
    for exponent in [0, 1, 31, 52, 53, 54, 62] {
        for sign in [-1, 1] {
            let center = sign * (1i64 << exponent);
            integers.extend([center - 1, center, center + 1]);
        }
    }
    let mut reals = vec![
        -0.0,
        0.0,
        f64::NEG_INFINITY,
        f64::INFINITY,
        -f64::NAN,
        f64::NAN,
    ];
    for &integer in &integers {
        reals.extend([integer as f64 - 0.5, integer as f64, integer as f64 + 0.5]);
    }
    let integers = integers.into_iter().map(Value::Integer).collect();
    let reals = reals.into_iter().map(Value::Real).collect();
    [(DataType::Integer, integers), (DataType::Real, reals)]
}

/// Values that a key column of each type holds.
fn stored_values() -> Vec<(DataType, Vec<Value>)> {
    let spelled: [(DataType, &[&str]); 8] = [
        (
            DataType::Text,
            &[
                "",
                " 2 ",
                "-1",
                "1.5",
                "2",
                "2.50",
                "No",
                "someday",
                "t",
                "1e400",
                "12:00",
                "1970-01-01",
                "2024-02-29",
                "2024-03-01 10:50:00",
                "9007199254740993",
                "30 days",
                "[1, 2]",
                "infinity",
            ],
        ),
        (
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
        (
            DataType::Time,
            &["00:00:00", "12:00:00", "23:59:59.999999", "24:00:00"],
        ),
        (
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
        (DataType::Interval, &["1 month", "30 days", "12 hours"]),
        (DataType::Json, &["[1,2]", "[1, 2]", "2"]),
        (DataType::Jsonb, &["[1, 2]", "2", "true"]),
        (DataType::Boolean, &["false", "true"]),
    ];
    let read = |data_type, text: &str| {
        let text = Value::Text(text.into());
        crate::eval::eval_cast(&text, data_type).unwrap()
    };
    let mut stored = Vec::from(stored_numbers());
    stored.extend(spelled.map(|(data_type, texts)| {
        let values = texts.iter().map(|text| read(data_type, text));
        (data_type, values.collect())
    }));
    stored.extend([
        (
            DataType::Blob,
            vec![Value::Blob(vec![]), Value::Blob(b"2".to_vec())],
        ),
        (
            DataType::Array,
            vec![Value::Array(vec![Value::Integer(1)].into())],
        ),
        (
            DataType::Vector { dim: 1 },
            vec![Value::Vector(vec![1.0].into())],
        ),
    ]);
    stored
}

#[test]
fn reversing_a_comparison_preserves_its_value() {
    use crate::eval::eval_binary_op_public;

    let mut values: Vec<_> = stored_values().into_iter().flat_map(|(_, vs)| vs).collect();
    values.push(Value::Null);
    for op in [BinOp::Eq, BinOp::NotEq].into_iter().chain(INEQUALITIES) {
        assert_eq!(flip_op(flip_op(op)), op);
        for left in &values {
            for right in &values {
                let direct = eval_binary_op_public(left, op, right).unwrap();
                let reversed = eval_binary_op_public(right, flip_op(op), left).unwrap();
                assert_eq!(direct, reversed, "{left:?} {op:?} {right:?}");
            }
        }
    }
}

/// Whether the key of `value` stands in the comparison `op` to the key of `bound`.
fn key_stands(value: &Value, op: BinOp, bound: &Value) -> bool {
    let key = |value: &Value| encode_composite_key(std::slice::from_ref(value));
    let order = key(value).cmp(&key(bound));
    crate::eval::ordering_satisfies(op, order).unwrap()
}

#[test]
fn a_key_bound_selects_the_keys_that_the_comparison_selects() {
    use crate::eval::{eval_binary_op_public, is_truthy};

    let stored = stored_values();
    let mut bounds = vec![Value::Null];
    bounds.extend(stored.iter().flat_map(|(_, values)| values.clone()));
    for (data_type, values) in &stored {
        for bound in &bounds {
            for op in [BinOp::Eq, BinOp::NotEq].into_iter().chain(INEQUALITIES) {
                let passes =
                    |value: &Value| is_truthy(&eval_binary_op_public(value, op, bound).unwrap());
                match key_bound(*data_type, op, bound) {
                    KeyBound::Key(key_op, key) => {
                        assert_eq!(key.data_type(), *data_type);
                        for value in values {
                            assert_eq!(
                                key_stands(value, key_op, &key),
                                passes(value),
                                "{value:?} {op:?} {bound:?} -> {key_op:?} {key:?}"
                            );
                        }
                    }
                    KeyBound::Nothing => {
                        assert!(!values.iter().any(passes), "{data_type:?} {op:?} {bound:?}");
                    }
                    KeyBound::Unknown => {}
                }
            }
        }
    }
}

#[test]
fn an_inequality_with_any_number_bounds_numeric_keys() {
    let stored = stored_numbers();
    let integers = i64::MIN as f64..-(i64::MIN as f64);
    for (data_type, _) in &stored {
        for bound in stored.iter().flat_map(|(_, values)| values) {
            // No integer stands next to a real beyond them all.
            let has_key = match bound {
                Value::Real(real) => *data_type == DataType::Real || integers.contains(real),
                _ => true,
            };
            for op in INEQUALITIES {
                let found = key_bound(*data_type, op, bound);
                assert_eq!(
                    matches!(found, KeyBound::Key(..)),
                    has_key,
                    "{data_type:?} {op:?} {bound:?}: {found:?}"
                );
            }
        }
    }
}

#[test]
fn an_inequality_bounds_no_keys_that_sort_in_another_order_than_their_values() {
    let vector = Value::Vector(vec![1.0].into());
    // Only an element without an equal value under a different tag has a
    // single physical key. A value key can match either numeric tag.
    let array = Value::Array(vec![Value::Text("one".into())].into());
    for number in [Value::Integer(1), Value::Real(1.0), Value::Real(-0.0)] {
        let probe = Value::Array(vec![number].into());
        assert_eq!(
            key_bound(DataType::Array, BinOp::Eq, &probe),
            KeyBound::Unknown
        );
        let KeyBound::Key(BinOp::Eq, key) =
            encoded_key_bound(DataType::Array, KeyEncoding::ByValue, BinOp::Eq, &probe)
        else {
            panic!("no equality key for {probe:?}")
        };
        assert_eq!(
            crate::encoding::encode_key_value(&key),
            crate::encoding::encode_key_value(&probe.array_key())
        );
    }
    for (data_type, bound) in [
        (DataType::Vector { dim: 1 }, &vector),
        (DataType::Array, &array),
    ] {
        for op in INEQUALITIES {
            assert_eq!(
                key_bound(data_type, op, bound),
                KeyBound::Unknown,
                "{data_type:?} {op:?}"
            );
        }
        assert_eq!(
            key_bound(data_type, BinOp::Eq, bound),
            KeyBound::Key(BinOp::Eq, bound.clone())
        );
    }
}

#[test]
fn a_bound_of_another_type_is_a_key_where_it_converts_to_one() {
    use BinOp::{Eq, Gt, Lt};
    use DataType::{Boolean, Date, Integer, Real, Text, Time, Timestamp};
    use KeyBound::{Key, Nothing, Unknown};

    /// No real holds this integer.
    const LARGE: i64 = (1 << 53) + 1;
    let int = Value::Integer;
    let text = |text: &str| Value::Text(text.into());
    for (data_type, op, bound, expected) in [
        (Integer, Eq, text("2"), Key(Eq, int(2))),
        (Integer, Gt, text("1.5"), Key(Gt, int(1))),
        (Integer, Lt, Value::Real(1.5), Key(Lt, int(2))),
        (Integer, Eq, Value::Real(2.0), Key(Eq, int(2))),
        (Integer, Eq, Value::Real(2.5), Nothing),
        (Integer, Eq, text("two"), Nothing),
        (Integer, Lt, text("two"), Unknown),
        (Integer, Gt, Value::Null, Nothing),
        // Two keys hold a zero.
        (Real, Eq, int(0), Unknown),
        (Real, Eq, int(LARGE), Nothing),
        (Real, Eq, Value::Real(f64::NAN), Nothing),
        (Real, Eq, text("1.5"), Key(Eq, Value::Real(1.5))),
        (Boolean, Eq, int(1), Key(Eq, Value::Boolean(true))),
        (Boolean, Eq, text("no"), Key(Eq, Value::Boolean(false))),
        (Boolean, Eq, int(2), Nothing),
        (Boolean, Gt, int(0), Unknown),
        (Text, Eq, int(5), Unknown),
        (Date, Gt, text("2024-02-29"), Key(Gt, Value::Date(19_782))),
        (Date, Eq, int(1), Key(Eq, Value::Date(1))),
        (Date, Eq, text("someday"), Nothing),
        (Date, Gt, text("someday"), Unknown),
        (Date, Gt, Value::Timestamp(0), Unknown),
        (Time, Lt, text("00:00:01"), Key(Lt, Value::Time(1_000_000))),
        (Time, Gt, int(1), Key(Gt, Value::Time(1))),
        (Time, Eq, int(-1), Nothing),
        (Timestamp, Eq, int(1), Key(Eq, Value::Timestamp(1_000_000))),
        (Timestamp, Gt, Value::Date(0), Key(Gt, Value::Timestamp(0))),
        (Timestamp, Eq, int(i64::MAX), Nothing),
    ] {
        assert_eq!(
            key_bound(data_type, op, &bound),
            expected,
            "{data_type:?} {op:?} {bound:?}"
        );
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

#[test]
fn only_the_pattern_that_set_a_range_can_skip_other_keys() {
    let schema = test_schema();
    let read = crate::parser::parse_sql_expr("name LIKE 'Ab%'").unwrap();
    let plan = plan_select(&schema, &Some(read.clone()));
    assert_eq!(
        text_within_bounds(&schema, &plan, &read).as_deref(),
        Some("Ab")
    );
    for other in ["email LIKE 'Ab%'", "name LIKE 'Ac%'"] {
        let other = crate::parser::parse_sql_expr(other).unwrap();
        assert!(text_within_bounds(&schema, &plan, &other).is_none());
    }
}

#[test]
fn no_prefix_bounds_on_a_column_that_trims_trailing_spaces() {
    let mut schema = test_schema();
    schema.columns[1].collation = Collation::Rtrim;
    // The successor of U+001F is a space. Folding the upper bound would
    // remove that space and exclude names beginning with the prefix.
    let condition = crate::parser::parse_sql_expr("name LIKE 'a\u{1f}%'").unwrap();
    assert!(patterns::bounds(&schema, &[&condition], 0).is_none());
}
