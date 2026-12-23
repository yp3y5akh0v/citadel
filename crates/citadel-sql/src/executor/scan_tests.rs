use super::bounds::KeyRange;
use super::index::row_key;
use super::*;
use crate::encoding::{components_end, decode_columns, encode_key_value, RawColumn};
use crate::parser::{BinOp, Expr};
use crate::types::{Collation, ColumnDef, DataType, TableSchema, Value};

fn columns(specs: &[(&str, DataType)]) -> Vec<ColumnDef> {
    specs
        .iter()
        .enumerate()
        .map(|(i, (name, dt))| ColumnDef {
            name: (*name).to_string(),
            data_type: *dt,
            nullable: true,
            position: i as u16,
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
        })
        .collect()
}

fn schema(name: &str, cols: Vec<ColumnDef>, pk: Vec<u16>) -> TableSchema {
    TableSchema::new(name.into(), cols, pk, vec![], vec![], vec![])
}

fn i(n: i64) -> Value {
    Value::Integer(n)
}

/// Those of `values` whose keys a range reads: the range under `prefix` that `conds`
/// bound. A key holds the prefix, its value and the key columns `later`.
fn in_key_range(
    prefix: &[Value],
    later: &[Value],
    conds: &[(BinOp, Value)],
    values: &[Value],
) -> Vec<Value> {
    let ranges = KeyRanges::new(&encode_composite_key(prefix), conds);
    values
        .iter()
        .filter(|value| {
            let components = [prefix, std::slice::from_ref(*value), later].concat();
            let key = encode_composite_key(&components);
            ranges
                .iter(ReadOrder::Forward)
                .any(|range| key >= range.first && range.reaches(&key))
        })
        .cloned()
        .collect()
}

/// Those of `values` an index range under `prefix` and over `conds` reads. An entry holds
/// the prefix, its value and its row; the entries are offered in key order from the start
/// of the range, as a scan offers them.
fn in_index_range(prefix: &[Value], conds: &[(BinOp, Value)], values: &[Value]) -> Vec<Value> {
    let prefix_key = encode_composite_key(prefix);
    let ranges = KeyRanges::new(&prefix_key, conds);
    let mut entries: Vec<(Vec<u8>, &Value)> = values
        .iter()
        .enumerate()
        .map(|(row, value)| {
            let mut components = prefix.to_vec();
            components.extend([value.clone(), i(row as i64)]);
            (encode_composite_key(&components), value)
        })
        .collect();
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    entries
        .into_iter()
        .filter(|(key, _)| {
            ranges
                .iter(ReadOrder::Forward)
                .any(|range| *key >= range.first && range.reaches(key))
        })
        .map(|(_, value)| value.clone())
        .collect()
}

/// The bounds a plan puts on one key column.
type RangeConds = Vec<(BinOp, Value)>;

/// Range conditions over an integer and the integers of -300..300 that pass them.
fn integer_ranges() -> Vec<(RangeConds, Vec<Value>)> {
    let ints = |range: std::ops::Range<i64>| range.map(i).collect::<Vec<_>>();
    vec![
        (vec![], ints(-300..300)),
        (vec![(BinOp::Lt, i(5))], ints(-300..5)),
        (vec![(BinOp::LtEq, i(5))], ints(-300..6)),
        (vec![(BinOp::Gt, i(5))], ints(6..300)),
        (vec![(BinOp::GtEq, i(5))], ints(5..300)),
        (
            vec![(BinOp::GtEq, i(-260)), (BinOp::Lt, i(260))],
            ints(-260..260),
        ),
        (vec![(BinOp::Gt, i(-1)), (BinOp::LtEq, i(0))], ints(0..1)),
        (vec![(BinOp::Gt, i(5)), (BinOp::GtEq, i(5))], ints(6..300)),
        (vec![(BinOp::GtEq, i(5)), (BinOp::Gt, i(5))], ints(6..300)),
        (vec![(BinOp::Gt, i(3)), (BinOp::GtEq, i(5))], ints(5..300)),
        (vec![(BinOp::GtEq, i(5)), (BinOp::Gt, i(3))], ints(5..300)),
        (vec![(BinOp::LtEq, i(5)), (BinOp::Lt, i(5))], ints(-300..5)),
        (vec![(BinOp::Lt, i(5)), (BinOp::LtEq, i(5))], ints(-300..5)),
        (vec![(BinOp::Lt, i(7)), (BinOp::LtEq, i(5))], ints(-300..6)),
        (vec![(BinOp::LtEq, i(5)), (BinOp::Lt, i(7))], ints(-300..6)),
        (vec![(BinOp::Gt, i(7)), (BinOp::Lt, i(3))], vec![]),
        (vec![(BinOp::Gt, i(5)), (BinOp::LtEq, i(5))], vec![]),
    ]
}

#[test]
fn a_key_range_reads_the_keys_that_pass_every_bound() {
    let stored: Vec<Value> = (-300..300).map(i).collect();
    let held = vec![Value::Text("a\0".into()), i(7)];
    // A key of one column, and keys with columns before the bounded one, after it, or both.
    let shapes = [
        (vec![], vec![]),
        (vec![], vec![i(9)]),
        (held.clone(), vec![]),
        (held, vec![i(9)]),
    ];
    for (prefix, later) in shapes {
        for (conds, expected) in integer_ranges() {
            assert_eq!(
                in_key_range(&prefix, &later, &conds, &stored),
                expected,
                "{prefix:?} {later:?} {conds:?}"
            );
        }
    }
}

#[test]
fn a_key_range_under_a_prefix_reads_only_the_keys_that_hold_the_prefix() {
    let text = |text: &str| Value::Text(text.into());
    // The key of "ab\0" begins with the whole key of "ab".
    let keys = [("ab", 0), ("ab", 1), ("ab\0", 1), ("abc", 1), ("b", 1)];
    let under = |prefix: &str, conds: &[(BinOp, Value)]| -> Vec<(&str, i64)> {
        let range = KeyRange::new(&encode_composite_key(&[text(prefix)]), conds);
        keys.into_iter()
            .filter(|(first, second)| {
                let key = encode_composite_key(&[text(first), i(*second)]);
                key >= range.first && range.reaches(&key)
            })
            .collect()
    };
    assert_eq!(under("ab", &[]), [("ab", 0), ("ab", 1)]);
    assert_eq!(under("ab", &[(BinOp::GtEq, i(1))]), [("ab", 1)]);
    assert_eq!(under("ab\0", &[]), [("ab\0", 1)]);
    assert!(under("a", &[]).is_empty());
}

/// A scan tests every key it visits against the end of its range, so a range that nothing
/// ends has none.
#[test]
fn a_key_range_has_an_end_only_where_a_bound_or_a_prefix_ends_it() {
    let prefix = encode_composite_key(&[i(1)]);
    let lower = [(BinOp::GtEq, i(5)), (BinOp::Gt, i(7))];
    assert_eq!(KeyRange::new(&[], &[]).end, None);
    assert_eq!(KeyRange::new(&[], &lower).end, None);
    assert!(KeyRange::new(&[], &[(BinOp::Lt, i(5))]).end.is_some());
    assert!(KeyRange::new(&prefix, &lower).end.is_some());
}

#[test]
fn an_index_range_reads_the_entries_that_pass_every_bound() {
    let stored: Vec<Value> = (-300..300).map(i).collect();
    for prefix in [vec![], vec![Value::Text("a\0".into()), i(7)]] {
        for (conds, expected) in integer_ranges() {
            assert_eq!(
                in_index_range(&prefix, &conds, &stored),
                expected,
                "{prefix:?} {conds:?}"
            );
        }
    }
}

#[test]
fn an_index_range_leaves_out_a_null_once_it_has_a_bound() {
    let stored = [i(2), Value::Null, i(3), Value::Null, i(1)];
    let cases = [
        (vec![], vec![Value::Null, Value::Null, i(1), i(2), i(3)]),
        (vec![(BinOp::Lt, i(3))], vec![i(1), i(2)]),
        (vec![(BinOp::LtEq, i(3))], vec![i(1), i(2), i(3)]),
        (vec![(BinOp::GtEq, i(2))], vec![i(2), i(3)]),
        (vec![(BinOp::Gt, i(0)), (BinOp::Lt, i(3))], vec![i(1), i(2)]),
    ];
    for (conds, expected) in cases {
        assert_eq!(in_index_range(&[], &conds, &stored), expected, "{conds:?}");
    }
}

#[test]
fn an_index_range_reads_only_the_entries_that_hold_its_prefix() {
    let text = |text: &str| Value::Text(text.into());
    // The key of "ab\0" begins with the whole key of "ab".
    let entries = [("ab", 0), ("ab", 1), ("ab\0", 1), ("abc", 1), ("b", 1)];
    let under = |prefix: &str| -> Vec<(&str, i64)> {
        let prefix = encode_composite_key(&[text(prefix)]);
        let range = KeyRange::for_index(&prefix, &[(BinOp::GtEq, i(1))]);
        entries
            .into_iter()
            .filter(|(first, second)| {
                let key = encode_composite_key(&[text(first), i(*second)]);
                key >= range.first && range.reaches(&key)
            })
            .collect()
    };
    assert_eq!(under("ab"), [("ab", 1)]);
    assert_eq!(under("ab\0"), [("ab\0", 1)]);
    assert!(under("a").is_empty());
}

#[test]
fn real_key_intervals_give_each_matching_key_exactly_once_in_either_direction() {
    let prefix = encode_composite_key(&[Value::Text("x\0y".into())]);
    let numbers = [f64::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f64::INFINITY];
    let keys: Vec<_> = [f64::from_bits(u64::MAX), -f64::NAN]
        .into_iter()
        .chain(numbers)
        .chain([f64::NAN, f64::from_bits(i64::MAX as u64)])
        .map(|n| {
            let v = Value::Real(n);
            let key = [&prefix[..], &encode_composite_key(&[v.clone(), i(7)])].concat();
            (v, key)
        })
        .collect();
    for lo in numbers {
        for hi in numbers {
            for lower in [BinOp::GtEq, BinOp::Gt] {
                for upper in [BinOp::LtEq, BinOp::Lt] {
                    let conditions = [(lower, Value::Real(lo)), (upper, Value::Real(hi))];
                    let bounds = conditions.each_ref().map(|(op, value)| {
                        planner::key_predicate(DataType::Real, *op, value).unwrap()
                    });
                    let ranges = KeyRanges::new(&prefix, &bounds);
                    let mut wanted: Vec<_> = keys
                        .iter()
                        .filter(|(v, _)| {
                            conditions
                                .iter()
                                .all(|(op, limit)| raw_matches_op_value(v, *op, limit))
                        })
                        .map(|(_, key)| key)
                        .collect();
                    for order in [ReadOrder::Forward, ReadOrder::Backward] {
                        let mut actual = Vec::new();
                        for range in ranges.iter(order) {
                            let mut part: Vec<_> = keys
                                .iter()
                                .map(|(_, key)| key)
                                .filter(|key| **key >= range.first && range.reaches(key))
                                .collect();
                            if order == ReadOrder::Backward {
                                part.reverse();
                            }
                            actual.extend(part);
                        }
                        assert_eq!(actual, wanted, "{conditions:?} {order:?}");
                        wanted.reverse();
                    }
                }
            }
        }
    }
}

#[test]
fn a_key_range_tells_its_bound_from_the_key_right_after_it() {
    // The key of "ab\0" begins with the whole key of "ab" and is the next one after it.
    let texts = |spellings: &[&str]| -> Vec<Value> {
        spellings
            .iter()
            .map(|spelling| Value::Text((*spelling).into()))
            .collect()
    };
    let stored = texts(&["a", "ab", "ab\0", "abc", "b"]);
    let bound = Value::Text("ab".into());
    // The bounded column is the last of its key, or another follows it.
    for later in [vec![], vec![i(9)]] {
        assert_eq!(
            in_key_range(&[], &later, &[(BinOp::Gt, bound.clone())], &stored),
            texts(&["ab\0", "abc", "b"]),
            "{later:?}"
        );
        assert_eq!(
            in_key_range(&[], &later, &[(BinOp::LtEq, bound.clone())], &stored),
            texts(&["a", "ab"]),
            "{later:?}"
        );
    }
}

#[test]
fn an_index_entry_names_its_row_by_the_rest_of_its_key() {
    // Two index columns, one a text that holds a zero byte, before a two-column row key.
    let indexed = encode_composite_key(&[Value::Text("a\0b".into()), i(-3)]);
    let row = encode_composite_key(&[Value::Text("k\0".into()), i(7)]);
    let entry = [indexed.as_slice(), row.as_slice()].concat();
    assert_eq!(row_key(&entry, &[], false, 2).unwrap(), row);

    // A unique index keeps the row key as the entry's value, unless a NULL among its
    // columns moved the row key into the entry's key.
    assert_eq!(row_key(&indexed, &row, true, 2).unwrap(), row);
    assert_eq!(row_key(&entry, &[], true, 2).unwrap(), row);
}

#[test]
fn flip_cmp_op_symmetric() {
    assert_eq!(flip_cmp_op(BinOp::Eq), Some(BinOp::Eq));
    assert_eq!(flip_cmp_op(BinOp::NotEq), Some(BinOp::NotEq));
}

#[test]
fn flip_cmp_op_asymmetric() {
    assert_eq!(flip_cmp_op(BinOp::Lt), Some(BinOp::Gt));
    assert_eq!(flip_cmp_op(BinOp::Gt), Some(BinOp::Lt));
    assert_eq!(flip_cmp_op(BinOp::LtEq), Some(BinOp::GtEq));
    assert_eq!(flip_cmp_op(BinOp::GtEq), Some(BinOp::LtEq));
}

#[test]
fn flip_cmp_op_non_comparison_returns_none() {
    assert_eq!(flip_cmp_op(BinOp::And), None);
    assert_eq!(flip_cmp_op(BinOp::Add), None);
}

#[test]
fn raw_matches_op_value_eq() {
    assert!(raw_matches_op_value(&i(5), BinOp::Eq, &i(5)));
    assert!(!raw_matches_op_value(&i(5), BinOp::Eq, &i(6)));
}

#[test]
fn raw_matches_op_value_neq() {
    assert!(raw_matches_op_value(&i(5), BinOp::NotEq, &i(6)));
    assert!(!raw_matches_op_value(&i(5), BinOp::NotEq, &i(5)));
}

#[test]
fn raw_matches_op_value_neq_null_lhs_is_false() {
    assert!(!raw_matches_op_value(&Value::Null, BinOp::NotEq, &i(5)));
}

#[test]
fn raw_matches_op_value_ordering() {
    assert!(raw_matches_op_value(&i(4), BinOp::Lt, &i(5)));
    assert!(raw_matches_op_value(&i(5), BinOp::LtEq, &i(5)));
    assert!(raw_matches_op_value(&i(6), BinOp::Gt, &i(5)));
    assert!(raw_matches_op_value(&i(5), BinOp::GtEq, &i(5)));
}

#[test]
fn raw_matches_op_value_non_comparison_returns_false() {
    assert!(!raw_matches_op_value(&i(5), BinOp::And, &i(5)));
    assert!(!raw_matches_op_value(&i(5), BinOp::Add, &i(5)));
}

#[test]
fn raw_matches_op_raw_null_short_circuits() {
    assert!(!raw_matches_op(&RawColumn::Null, BinOp::Eq, &i(5)).unwrap());
}

#[test]
fn raw_matches_op_literal_null_short_circuits() {
    assert!(!raw_matches_op(&RawColumn::Integer(5), BinOp::Eq, &Value::Null).unwrap());
}

#[test]
fn raw_matches_op_eq_integer() {
    assert!(raw_matches_op(&RawColumn::Integer(5), BinOp::Eq, &i(5)).unwrap());
    assert!(!raw_matches_op(&RawColumn::Integer(5), BinOp::Eq, &i(6)).unwrap());
}

#[test]
fn raw_matches_op_neq_integer() {
    assert!(raw_matches_op(&RawColumn::Integer(5), BinOp::NotEq, &i(6)).unwrap());
    assert!(!raw_matches_op(&RawColumn::Integer(5), BinOp::NotEq, &i(5)).unwrap());
}

#[test]
fn raw_matches_op_lt_integer() {
    assert!(raw_matches_op(&RawColumn::Integer(4), BinOp::Lt, &i(5)).unwrap());
    assert!(!raw_matches_op(&RawColumn::Integer(5), BinOp::Lt, &i(5)).unwrap());
}

#[test]
fn raw_matches_op_gteq_integer() {
    assert!(raw_matches_op(&RawColumn::Integer(5), BinOp::GtEq, &i(5)).unwrap());
    assert!(raw_matches_op(&RawColumn::Integer(6), BinOp::GtEq, &i(5)).unwrap());
    assert!(!raw_matches_op(&RawColumn::Integer(4), BinOp::GtEq, &i(5)).unwrap());
}

#[test]
fn try_simple_predicate_integer_eq() {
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
    assert!(try_simple_predicate(&expr, &ts).is_some());
}

#[test]
fn try_simple_predicate_unknown_column_returns_none() {
    let ts = schema("t", columns(&[("id", DataType::Integer)]), vec![0]);
    let expr = Expr::BinaryOp {
        left: Box::new(Expr::Column("missing".into())),
        op: BinOp::Eq,
        right: Box::new(Expr::Literal(i(1))),
    };
    assert!(try_simple_predicate(&expr, &ts).is_none());
}

fn typed_predicate_row(values: &[Value], v2: bool) -> Vec<u8> {
    if v2 {
        return crate::encoding::encode_row(values);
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
    let ctx = crate::eval::EvalCtx::new(&col_map, &row);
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
            let expected = crate::eval::eval_expr(&expr, &ctx).unwrap();
            let predicate = try_simple_predicate(&expr, table).unwrap();
            assert_eq!(
                predicate.matches_raw(key, encoded).unwrap(),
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
    let key = crate::encoding::encode_composite_key(&[i(7)]);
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
    let key = crate::encoding::encode_composite_key(&[i(7)]);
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
    let key = crate::encoding::encode_composite_key(&[i(7)]);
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
        let key = crate::encoding::encode_composite_key(std::slice::from_ref(&value));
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
        let key = crate::encoding::encode_composite_key(&[i(7), value.clone()]);
        assert_typed_predicate_comparisons(&table, "v", &key, &[], &value, &i(1));
    }
}

#[test]
fn typed_simple_predicate_single_integer_primary_key() {
    let table = schema("t", columns(&[("v", DataType::Integer)]), vec![0]);
    for value in [i(-1), i(1), i(2)] {
        let key = crate::encoding::encode_composite_key(std::slice::from_ref(&value));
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
    let predicate = try_simple_predicate(&expr, &table).unwrap();
    for v2 in [false, true] {
        let encoded = typed_predicate_row(&[Value::Text("prefix".into()), i(1)], v2);
        for end in 0..encoded.len() {
            assert!(
                matches!(
                    predicate.matches_raw(&[], &encoded[..end]),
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
    let predicate = try_simple_predicate(&expr, &table).unwrap();
    for v2 in [false, true] {
        let mut encoded = typed_predicate_row(&[i(1)], v2);
        encoded[3] = u8::MAX;
        assert!(matches!(
            predicate.matches_raw(&[], &encoded),
            Err(SqlError::InvalidValue(_))
        ));
    }
    let mut invalid_length = typed_predicate_row(&[i(1)], false);
    invalid_length[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        predicate.matches_raw(&[], &invalid_length),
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
    let predicate = try_simple_predicate(&expr, &table).unwrap();
    let mut encoded = typed_predicate_row(&[i(1)], false);
    encoded[4..8].copy_from_slice(&4u32.to_le_bytes());
    encoded.truncate(12);
    assert!(matches!(
        predicate.matches_raw(&[], &encoded),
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
        let predicate = try_between_predicate(&typed_between_expr(negated), &table).unwrap();
        for v2 in [false, true] {
            for (value, in_range) in [(Value::Real(0.5), false), (Value::Real(1.5), true)] {
                let encoded = typed_predicate_row(&[value], v2);
                assert_eq!(
                    predicate.matches_raw(&[], &encoded).unwrap(),
                    in_range != negated
                );
            }
            let missing = typed_predicate_row(&[], v2);
            assert_eq!(predicate.matches_raw(&[], &missing).unwrap(), !negated);
            let stored_null = typed_predicate_row(&[Value::Null], v2);
            assert!(!predicate.matches_raw(&[], &stored_null).unwrap());
        }
    }
}

#[test]
fn typed_between_predicate_single_real_primary_key() {
    let table = schema("t", columns(&[("v", DataType::Real)]), vec![0]);
    for negated in [false, true] {
        let predicate = try_between_predicate(&typed_between_expr(negated), &table).unwrap();
        for (value, in_range) in [(Value::Real(0.5), false), (Value::Real(1.5), true)] {
            let key = crate::encoding::encode_composite_key(&[value]);
            assert_eq!(
                predicate.matches_raw(&key, &[]).unwrap(),
                in_range != negated
            );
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
    let predicate = try_between_predicate(&typed_between_expr(false), &table).unwrap();
    for v2 in [false, true] {
        let encoded = typed_predicate_row(&[Value::Text("prefix".into()), Value::Real(1.5)], v2);
        for end in 0..encoded.len() {
            assert!(
                matches!(
                    predicate.matches_raw(&[], &encoded[..end]),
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
    let predicate = try_between_predicate(&typed_between_expr(false), &table).unwrap();
    let mut encoded = typed_predicate_row(&[Value::Real(1.5)], false);
    encoded[4..8].copy_from_slice(&4u32.to_le_bytes());
    encoded.truncate(12);
    assert!(matches!(
        predicate.matches_raw(&[], &encoded),
        Err(SqlError::InvalidValue(_))
    ));
}

fn assert_optional_predicate_matches_generic(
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
    let expected =
        crate::eval::eval_expr(expr, &crate::eval::EvalCtx::new(&col_map, &row)).unwrap();
    let actual = if let Some(predicate) = try_simple_predicate(expr, table) {
        predicate.matches_raw(key, encoded).unwrap()
    } else if let Some(predicate) = try_between_predicate(expr, table) {
        predicate.matches_raw(key, encoded).unwrap()
    } else {
        return;
    };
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
    assert_optional_predicate_matches_generic(&table, &[], &encoded, &value, &expr);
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
    let key = crate::encoding::encode_composite_key(std::slice::from_ref(&value));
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
            (&pk_table, key.as_slice(), &[][..]),
        ] {
            assert_optional_predicate_matches_generic(table, row_key, encoded, &value, &expr);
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
            assert_optional_predicate_matches_generic(&table, &[], &encoded, &value, &expr);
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
            assert_optional_predicate_matches_generic(&table, &[], &encoded, &value, &expr);
        }
        for negated in [false, true] {
            let expr = Expr::Between {
                expr: Box::new(Expr::Column("v".into())),
                low: Box::new(Expr::Literal(literal.clone())),
                high: Box::new(Expr::Literal(i(2))),
                negated,
            };
            assert_optional_predicate_matches_generic(&table, &[], &encoded, &value, &expr);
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
fn try_between_predicate_basic() {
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
    assert!(try_between_predicate(&expr, &ts).is_some());
}

#[test]
fn try_between_predicate_unknown_column_returns_none() {
    let ts = schema("t", columns(&[("id", DataType::Integer)]), vec![0]);
    let expr = Expr::Between {
        expr: Box::new(Expr::Column("missing".into())),
        low: Box::new(Expr::Literal(i(1))),
        high: Box::new(Expr::Literal(i(2))),
        negated: false,
    };
    assert!(try_between_predicate(&expr, &ts).is_none());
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
        crate::eval::with_scoped_params(&params, || {
            FastPredicate::try_new(&condition, &table).is_some()
        })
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

fn assert_arithmetic_predicate_matches_eval(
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
    let expected = eval_expr(expr, &EvalCtx::new(&col_map, &row)).map(|value| is_truthy(&value));
    let predicate = try_simple_predicate(expr, table).expect("scalar arithmetic predicate");
    assert!(predicate.arithmetic.is_some());
    let actual = predicate.matches_raw(key, encoded);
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
        let encoded = crate::encoding::encode_row(std::slice::from_ref(&value));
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
                        assert_arithmetic_predicate_matches_eval(table, key, row, &value, &expr);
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
            assert_arithmetic_predicate_matches_eval(&table, &[], &encoded, &expected, &expr);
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
        Expr::Collate {
            expr: Box::new(Expr::Column("v".into())),
            collation: Collation::Binary,
        },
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
        assert!(try_simple_predicate(&make_expr(operand), &table).is_none());
    }
    assert!(try_simple_predicate(&Expr::Literal(i(1)), &table).is_none());

    let mut variants = Vec::new();
    let mut cols = table.columns.clone();
    cols[1].collation = Collation::NoCase;
    variants.push(cols);
    let mut cols = table.columns.clone();
    cols[1].generated_kind = Some(GeneratedKind::Virtual);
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
        assert!(try_simple_predicate(&make_expr(Expr::Column("v".into())), &table).is_none());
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
    let predicate = try_simple_predicate(&expr, &table).unwrap();
    for value in [
        Value::Array(vec![i(1)].into()),
        Value::Vector(vec![1.0].into()),
    ] {
        for v2 in [false, true] {
            let mut encoded =
                crate::encoding::encode_row(&[Value::Text("padding".into()), value.clone()]);
            if !v2 {
                encoded[1] &= 0x7f;
            }
            let decoded = decode_columns(&encoded, &[1]).unwrap();
            assert_eq!(decoded, vec![value.clone()]);
            assert_arithmetic_predicate_matches_eval(&table, &[], &encoded, &value, &expr);
            assert!(matches!(
                predicate.matches_raw(&[], &encoded),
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
            let actual = predicate.matches_raw(&[], &encoded).unwrap_err();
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
            try_simple_predicate(&arithmetic, &table).is_some(),
            admitted,
            "{default:?}"
        );
        assert_eq!(
            try_simple_predicate(&direct, &table).is_some(),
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
        let simple = try_simple_predicate(&expr, &table);
        assert!(simple.is_none());
        let col_map = ColumnMap::new(&table.columns);
        let compiled = CompiledExpr::compile(&expr, &col_map);
        let token = citadel::CancelToken::new();
        let partial = PartialDecodeCtx::new_with_cancel(&table, &[1], Some(&token)).unwrap();
        let key = encode_composite_key(&[i(1)]);
        let encoded = crate::encoding::encode_row(&[]);
        let _cancel = crate::json::cancel_json_after(token.clone(), 1);
        token.check().unwrap();
        let error = scan_step(
            &table,
            &key,
            &encoded,
            Some(&compiled),
            simple.as_ref(),
            None,
            None,
            Some(&col_map),
            Some(&partial),
            None,
            Some(&token),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            SqlError::Storage(citadel_core::Error::Interrupted)
        ));
        assert!(token.check().is_err());
    }
}

#[test]
fn inverted_intersection_honors_cancellation_and_preserves_results() {
    let keys = |values: &[u16]| {
        values
            .iter()
            .map(|value| value.to_be_bytes().to_vec())
            .collect::<Vec<_>>()
    };
    let left = keys(&[1, 2, 4, 8]);
    let right = keys(&[2, 3, 4, 9]);
    assert_eq!(
        sorted_intersect(&left, &right, None).unwrap(),
        keys(&[2, 4])
    );

    let token = citadel::CancelToken::new();
    token.cancel();
    let err = sorted_intersect(&left, &right, Some(&token)).unwrap_err();
    assert!(matches!(
        err,
        SqlError::Storage(citadel_core::Error::Interrupted)
    ));
}

#[test]
fn scan_predicate_passes_cancellation_into_scalar_evaluation() {
    use crate::encoding::{encode_composite_key, encode_row};

    let table = schema(
        "docs",
        columns(&[("id", DataType::Integer), ("body", DataType::Text)]),
        vec![0],
    );
    let predicate = Expr::IsNotNull(Box::new(Expr::Function {
        name: "TO_TSVECTOR".into(),
        args: vec![Expr::Column("body".into())],
        distinct: false,
        filter: None,
    }));
    let col_map = ColumnMap::new(&table.columns);
    let compiled = CompiledExpr::compile(&predicate, &col_map);
    let key = encode_composite_key(&[i(1)]);
    let value = encode_row(&[Value::Text("several words to tokenize".into())]);
    let token = citadel::CancelToken::new();
    let _cancel = crate::fts::cancel_tokenize_after(token.clone(), 1);

    let err = scan_step(
        &table,
        &key,
        &value,
        Some(&compiled),
        None,
        None,
        None,
        Some(&col_map),
        None,
        None,
        Some(&token),
    )
    .expect_err("the scan predicate discarded its cancellation token");

    assert!(matches!(
        err,
        SqlError::Storage(citadel_core::Error::Interrupted)
    ));
}

#[test]
fn a_planned_row_is_tested_only_against_what_its_plan_left_of_the_condition() {
    let integers = |names: [&'static str; 4]| columns(&names.map(|name| (name, DataType::Integer)));
    // One table has the key `id` and an index on `n` and `v`, the other the key `a`, `b`.
    let mut table = schema("t", integers(["id", "n", "v", "w"]), vec![0]);
    table.indices.push(IndexDef {
        name: "t_n_v".into(),
        keys: [1, 2]
            .map(|idx| IndexKey::Column {
                idx,
                collate: Collation::Binary,
            })
            .into(),
        unique: false,
        predicate_sql: None,
        predicate_expr: None,
        kind: IndexKind::BTree,
        ann_filter_cols: Vec::new(),
    });
    let pairs = schema("pairs", integers(["a", "b", "c", "d"]), vec![0, 1]);
    let parsed = |sql: &str| crate::parser::parse_sql_expr(sql).unwrap();
    let left_of = |table: &TableSchema, condition: &str| {
        let where_clause = Some(parsed(condition));
        let plan = planner::plan_select(table, &where_clause);
        assert!(!matches!(plan, ScanPlan::SeqScan), "{condition}");
        row_filter(table, &plan, &where_clause).map(|filter| format!("{filter:?}"))
    };
    for (table, condition) in [
        (&table, "id = 5"),
        (&table, "id >= 5 AND id < 9"),
        (&table, "id BETWEEN 5 AND 9"),
        (&table, "id IN (5, 9)"),
        (&table, "n = 1 + 1"),
        (&table, "n > 1"),
        (&table, "v < 9 AND n = 1 AND v BETWEEN 2 AND 8"),
        (&table, "n = 1 AND v = 2 AND id >= 7"),
        (&pairs, "a = 1"),
        (&pairs, "a > 1"),
        (&pairs, "a = 1 + 1 AND b >= 5 AND b < 9"),
        (&pairs, "b = 2 AND a = 1"),
    ] {
        assert_eq!(left_of(table, condition), None, "{condition}");
    }
    let written = |sql: &str| Some(format!("{:?}", parsed(sql)));
    assert_eq!(left_of(&table, "id IN (5, 9) AND n = 1"), written("n = 1"));
    for (table, condition) in [
        (&table, "id = 5 AND n = 1"),
        (&table, "id >= 5 AND w = 1"),
        (&table, "n = 1 AND w = 2"),
        (&table, "n > 1 AND v = 2"),
        (&table, "n = 1 AND n = 2"),
        (&table, "n = 1 AND v IN (2, 5)"),
        (&pairs, "a = 1 AND c = 2"),
        (&pairs, "a = 1 AND b <> 2"),
        (&pairs, "a = 1 AND b > 'x'"),
        (&pairs, "a > 1 AND b = 2"),
        (&pairs, "a = 1 AND b IN (2, 5)"),
    ] {
        assert_eq!(left_of(table, condition), written(condition), "{condition}");
    }
}

#[test]
fn point_lookup_does_not_turn_scalar_cancellation_into_no_match() {
    use citadel::{Argon2Profile, DatabaseBuilder};

    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseBuilder::new(dir.path().join("point-value-cancel.citadel"))
        .passphrase(b"point-value-cancel-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'several words to tokenize')")
        .unwrap();
    let schemas = crate::schema::SchemaManager::load(&db).unwrap();
    let table = schemas.get("docs").unwrap();
    let where_clause = Some(Expr::IsNotNull(Box::new(Expr::Function {
        name: "TO_TSVECTOR".into(),
        args: vec![Expr::Column("body".into())],
        distinct: false,
        filter: None,
    })));

    let token = citadel::CancelToken::new();
    db.set_cancel(Some(token.clone()));
    let mut rtx = db.begin_read();
    let _cancel = crate::fts::cancel_tokenize_after(token, 1);
    let err = collect_rows_with_read_planned(
        &mut rtx.view(),
        table,
        &where_clause,
        None,
        crate::planner::ScanPlan::PkLookup {
            pk_values: vec![i(1)],
            full_cover: false,
        },
    )
    .expect_err("the point lookup treated Interrupted as a false predicate");

    assert!(matches!(
        err,
        SqlError::Storage(citadel_core::Error::Interrupted)
    ));
}

#[test]
fn scan_decode_passes_cancellation_to_a_virtual_generated_value() {
    use citadel::{Argon2Profile, DatabaseBuilder};

    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseBuilder::new(dir.path().join("virtual-value-cancel.citadel"))
        .passphrase(b"virtual-value-cancel-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE docs (\
         id INTEGER PRIMARY KEY, \
         body TEXT, \
         search TSVECTOR GENERATED ALWAYS AS (TO_TSVECTOR(body)) VIRTUAL)",
    )
    .unwrap();
    conn.execute("INSERT INTO docs (id, body) VALUES (1, 'several words to tokenize')")
        .unwrap();

    let token = citadel::CancelToken::new();
    db.set_cancel(Some(token.clone()));
    let _cancel = crate::fts::cancel_tokenize_after(token, 1);
    let error = conn
        .query("SELECT id FROM docs WHERE search IS NOT NULL")
        .expect_err("the VIRTUAL generated expression discarded its cancellation token");

    assert!(matches!(
        error,
        SqlError::Storage(citadel_core::Error::Interrupted)
    ));
}

#[test]
fn select_scan_preserves_defaults_between_filter_and_projection() {
    use crate::encoding::{encode_composite_key, encode_row};
    use crate::parser::{GeneratedKind, QueryBody, Statement};

    let default = crate::parser::parse_sql_expr("TO_TSVECTOR('x')").unwrap();
    let expected = eval_const_expr(&default).unwrap();
    let mut cols = columns(&[
        ("id", DataType::Integer),
        ("search", DataType::TsVector),
        ("g", DataType::Integer),
        ("unused", DataType::Integer),
    ]);
    cols[1].default_expr = Some(default);
    for (index, sql) in [(2, "id * 2"), (3, "9223372036854775807 + id")] {
        cols[index].generated_kind = Some(GeneratedKind::Virtual);
        cols[index].generated_expr = Some(crate::parser::parse_sql_expr(sql).unwrap());
    }
    let table = schema("docs", cols, vec![0]);
    let Statement::Select(query) =
        crate::parser::parse_sql("SELECT search, g FROM docs WHERE search IS NOT NULL").unwrap()
    else {
        panic!("SELECT fixture required")
    };
    let QueryBody::Select(stmt) = query.body else {
        panic!("single-table SELECT fixture required")
    };
    let key = encode_composite_key(&[i(1)]);
    let value = encode_row(&[]);
    let token = citadel::CancelToken::new();
    let decode_plan = SelectScanDecodePlan::new(&table, &stmt, Some(&token))
        .unwrap()
        .unwrap();
    let decoder = decode_plan.bind(&table, stmt.where_clause.as_ref());
    let _cancel = crate::fts::cancel_tokenize_after(token.clone(), 3);

    let row = decoder
        .read(&key, &value, stmt.where_clause.as_ref(), Some(&token))
        .expect("filter and projection must share one default evaluation")
        .unwrap();

    assert_eq!(row, vec![i(1), expected, i(2), Value::Null]);
    assert!(!token.is_cancelled());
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
                raw_matches_op(&raw, op, &literal),
                Err(SqlError::InvalidValue(_))
            ));
        }
        // SQL's existing NULL comparison short-circuit remains unchanged.
        assert!(!raw_matches_op(&raw, BinOp::Eq, &Value::Null).unwrap());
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
    let mut encoded = crate::encoding::encode_row(std::slice::from_ref(&literal));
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
        let predicate = try_simple_predicate(&expr, &table).unwrap();
        assert!(matches!(
            predicate.matches_raw(&[], &encoded),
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
                crate::encoding::encode_row(&[]),
            ),
            (
                &composite_pk,
                encode_composite_key(&[i(1), value.clone()]),
                crate::encoding::encode_row(&[]),
            ),
            (
                &stored,
                encode_composite_key(&[i(1)]),
                crate::encoding::encode_row(std::slice::from_ref(value)),
            ),
            (
                &defaulted,
                encode_composite_key(&[i(1)]),
                crate::encoding::encode_row(&[]),
            ),
        ];
        for bound in &values {
            for op in [
                BinOp::Eq,
                BinOp::NotEq,
                BinOp::Lt,
                BinOp::LtEq,
                BinOp::Gt,
                BinOp::GtEq,
            ] {
                let expected = is_truthy(&eval_binary_op_public(value, op, bound).unwrap());
                let expr = Expr::BinaryOp {
                    left: Box::new(Expr::Column("v".into())),
                    op,
                    right: Box::new(Expr::Parameter(1)),
                };
                crate::eval::with_scoped_params(std::slice::from_ref(bound), || {
                    for (table, key, encoded) in &layouts {
                        let predicate = try_simple_predicate(&expr, table)
                            .expect("bound array comparison is admitted");
                        assert_eq!(
                            predicate.matches_raw(key, encoded).unwrap(),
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
        let expected = is_truthy(&eval_binary_op_public(value, BinOp::GtEq, &low).unwrap())
            && is_truthy(&eval_binary_op_public(value, BinOp::LtEq, &high).unwrap());
        for negated in [false, true] {
            let expr = Expr::Between {
                expr: Box::new(Expr::Column("v".into())),
                low: Box::new(Expr::Literal(low.clone())),
                high: Box::new(Expr::Literal(high.clone())),
                negated,
            };
            for (table, key, encoded) in &layouts {
                let predicate = try_between_predicate(&expr, table).unwrap();
                assert_eq!(
                    predicate.matches_raw(key, encoded).unwrap(),
                    expected != negated,
                    "{}: {value:?} BETWEEN interval arrays, negated={negated}",
                    table.name
                );
            }
        }
    }
}

/// A database for the row visitor. `items` holds ids 0..600 with `k = id % 3` indexed;
/// `pairs` is keyed by `(a, b)` and holds `a` in 0..4 with `b` in 0..5; `docs` holds ids
/// 0..20 under a GIN index, every other one tagged `even`.
fn visited_rows_db() -> citadel::Database {
    let db = citadel::DatabaseBuilder::new("")
        .passphrase(b"visited-rows")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, k INTEGER)",
        "CREATE INDEX items_k ON items (k)",
        "CREATE TABLE pairs (a INTEGER, b INTEGER, PRIMARY KEY (a, b))",
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, data JSONB)",
        "CREATE INDEX docs_data ON docs USING gin (data)",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    for id in 0..600 {
        conn.execute(&format!("INSERT INTO items VALUES ({id}, {})", id % 3))
            .unwrap();
    }
    for pair in 0..20 {
        conn.execute(&format!(
            "INSERT INTO pairs VALUES ({}, {})",
            pair / 5,
            pair % 5
        ))
        .unwrap();
    }
    for id in 0..20 {
        let tag = if id % 2 == 0 { "even" } else { "odd" };
        conn.execute(&format!(
            "INSERT INTO docs VALUES ({id}, CAST('{{\"tag\":\"{tag}\"}}' AS JSONB))"
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    drop(conn);
    db
}

/// The plan of `condition` on `table`.
fn plan_of(table: &TableSchema, condition: &str) -> ScanPlan {
    let condition = crate::parser::parse_sql_expr(condition).unwrap();
    planner::plan_select_inverted(table, &Some(condition))
}

/// A row's key as one number: its key columns as decimal digits.
fn row_id(table: &TableSchema, key: &[u8]) -> i64 {
    decode_composite_key(key, table.primary_key_columns.len())
        .unwrap()
        .iter()
        .fold(0, |id, part| match part {
            Value::Integer(part) => id * 10 + part,
            other => panic!("an integer key holds {other:?}"),
        })
}

/// The rows `plan` visits in `order` until it has kept `limit` of those `keep` accepts.
fn visited_ids(
    txn: &mut impl TableRead,
    table: &TableSchema,
    plan: &ScanPlan,
    order: ReadOrder,
    limit: Option<usize>,
    keep: impl Fn(i64) -> bool,
) -> Vec<i64> {
    let mut ids = Vec::new();
    visit_planned_rows(txn, table, plan, None, order, limit, |key, _value| {
        let id = row_id(table, key);
        ids.push(id);
        Ok(keep(id))
    })
    .unwrap();
    ids
}

#[test]
fn each_plan_visits_the_rows_it_names_in_its_order_and_backward_in_the_reverse() {
    let db = visited_rows_db();
    let schemas = crate::schema::SchemaManager::load(&db).unwrap();
    let items = schemas.get("items").unwrap();
    let pairs = schemas.get("pairs").unwrap();
    let docs = schemas.get("docs").unwrap();
    let with_k = |k: i64| (0..600).filter(move |id| id % 3 == k);
    let cases: Vec<(&str, &TableSchema, ScanPlan, Vec<i64>)> = vec![
        ("table", items, ScanPlan::SeqScan, (0..600).collect()),
        ("key", items, plan_of(items, "id = 7"), vec![7]),
        ("absent key", items, plan_of(items, "id = 9999"), vec![]),
        (
            "key list",
            items,
            plan_of(items, "id IN (9, 3, 3, 9999)"),
            vec![3, 9],
        ),
        (
            "key range",
            items,
            plan_of(items, "id > 5 AND id <= 9"),
            vec![6, 7, 8, 9],
        ),
        (
            "key prefix",
            pairs,
            plan_of(pairs, "a = 2"),
            vec![20, 21, 22, 23, 24],
        ),
        (
            "index key",
            items,
            plan_of(items, "k = 1"),
            with_k(1).collect(),
        ),
        (
            "index range",
            items,
            plan_of(items, "k >= 1"),
            with_k(1).chain(with_k(2)).collect(),
        ),
        (
            "inverted index",
            docs,
            plan_of(docs, "data @> CAST('{\"tag\":\"even\"}' AS JSONB)"),
            (0..20).step_by(2).collect(),
        ),
    ];
    let kinds: rustc_hash::FxHashSet<_> = cases
        .iter()
        .map(|(_, _, plan, _)| std::mem::discriminant(plan))
        .collect();
    assert_eq!(kinds.len(), 7, "a case for every kind of plan");

    let mut read = db.begin_read();
    let mut write = db.begin_write().unwrap();
    for (case, table, plan, expected) in &cases {
        let reversed: Vec<i64> = expected.iter().rev().copied().collect();
        for (order, expected) in [
            (ReadOrder::Forward, expected),
            (ReadOrder::Backward, &reversed),
        ] {
            let visited = visited_ids(&mut read.view(), table, plan, order, None, |_| true);
            assert_eq!(&visited, expected, "{case}, {order:?}, through a read view");
            let visited = visited_ids(&mut write, table, plan, order, None, |_| true);
            assert_eq!(
                &visited, expected,
                "{case}, {order:?}, through a write transaction"
            );
        }
    }
}

/// A read through `plan` that ends once it has kept `limit` of the rows `keep` accepts,
/// and the rows it visits until then.
struct LimitedRead<'a> {
    case: &'static str,
    table: &'a TableSchema,
    plan: ScanPlan,
    limit: usize,
    keep: fn(i64) -> bool,
    visited: Vec<i64>,
}

fn every(_id: i64) -> bool {
    true
}

fn even(id: i64) -> bool {
    id % 2 == 0
}

fn late(id: i64) -> bool {
    id >= 300
}

#[test]
fn a_read_ends_once_it_has_kept_its_limit() {
    let db = visited_rows_db();
    let schemas = crate::schema::SchemaManager::load(&db).unwrap();
    let items = schemas.get("items").unwrap();
    let pairs = schemas.get("pairs").unwrap();
    let with_k = |k: i64| (0..600).filter(move |id| id % 3 == k);
    let cases = [
        LimitedRead {
            case: "table",
            table: items,
            plan: ScanPlan::SeqScan,
            limit: 2,
            keep: every,
            visited: vec![0, 1],
        },
        LimitedRead {
            case: "table, none",
            table: items,
            plan: ScanPlan::SeqScan,
            limit: 0,
            keep: every,
            visited: vec![],
        },
        LimitedRead {
            case: "key, none",
            table: items,
            plan: plan_of(items, "id = 7"),
            limit: 0,
            keep: every,
            visited: vec![],
        },
        LimitedRead {
            case: "key list",
            table: items,
            plan: plan_of(items, "id IN (1, 2, 3, 4, 5)"),
            limit: 2,
            keep: every,
            visited: vec![1, 2],
        },
        LimitedRead {
            case: "key range, some kept",
            table: items,
            plan: plan_of(items, "id >= 10"),
            limit: 3,
            keep: even,
            visited: vec![10, 11, 12, 13, 14],
        },
        LimitedRead {
            case: "key range, none",
            table: items,
            plan: plan_of(items, "id >= 10"),
            limit: 0,
            keep: every,
            visited: vec![],
        },
        LimitedRead {
            case: "key prefix",
            table: pairs,
            plan: plan_of(pairs, "a = 2"),
            limit: 1,
            keep: every,
            visited: vec![20],
        },
        LimitedRead {
            case: "index, past one batch",
            table: items,
            plan: plan_of(items, "k >= 0"),
            limit: 300,
            keep: every,
            visited: with_k(0).chain(with_k(1).take(100)).collect(),
        },
        LimitedRead {
            case: "index, some kept",
            table: items,
            plan: plan_of(items, "k = 0"),
            limit: 5,
            keep: late,
            visited: with_k(0).take_while(|id| *id <= 312).collect(),
        },
        LimitedRead {
            case: "index, none",
            table: items,
            plan: plan_of(items, "k = 0"),
            limit: 0,
            keep: every,
            visited: vec![],
        },
    ];

    let mut read = db.begin_read();
    let mut write = db.begin_write().unwrap();
    for limited in &cases {
        let LimitedRead {
            case,
            table,
            plan,
            limit,
            keep,
            visited,
        } = limited;
        let forward = ReadOrder::Forward;
        let seen = visited_ids(&mut read.view(), table, plan, forward, Some(*limit), keep);
        assert_eq!(&seen, visited, "{case} through a read view");
        let seen = visited_ids(&mut write, table, plan, forward, Some(*limit), keep);
        assert_eq!(&seen, visited, "{case} through a write transaction");
    }
}

fn early(id: i64) -> bool {
    id < 300
}

#[test]
fn a_backward_read_ends_once_it_has_kept_its_limit() {
    let db = visited_rows_db();
    let schemas = crate::schema::SchemaManager::load(&db).unwrap();
    let items = schemas.get("items").unwrap();
    let pairs = schemas.get("pairs").unwrap();
    let with_k = |k: i64| (0..600).rev().filter(move |id| id % 3 == k);
    let cases = [
        LimitedRead {
            case: "table",
            table: items,
            plan: ScanPlan::SeqScan,
            limit: 2,
            keep: every,
            visited: vec![599, 598],
        },
        LimitedRead {
            case: "key list",
            table: items,
            plan: plan_of(items, "id IN (1, 2, 3, 4, 5)"),
            limit: 2,
            keep: every,
            visited: vec![5, 4],
        },
        LimitedRead {
            case: "key range under a bound, some kept",
            table: items,
            plan: plan_of(items, "id < 590"),
            limit: 3,
            keep: even,
            visited: vec![589, 588, 587, 586, 585, 584],
        },
        LimitedRead {
            case: "key range between bounds",
            table: items,
            plan: plan_of(items, "id > 5 AND id <= 9"),
            limit: 2,
            keep: every,
            visited: vec![9, 8],
        },
        LimitedRead {
            case: "key range over a bound",
            table: items,
            plan: plan_of(items, "id >= 10"),
            limit: 0,
            keep: every,
            visited: vec![],
        },
        LimitedRead {
            case: "key prefix",
            table: pairs,
            plan: plan_of(pairs, "a = 2"),
            limit: 1,
            keep: every,
            visited: vec![24],
        },
        LimitedRead {
            case: "index, past one batch",
            table: items,
            plan: plan_of(items, "k >= 0"),
            limit: 300,
            keep: every,
            visited: with_k(2).chain(with_k(1).take(100)).collect(),
        },
        LimitedRead {
            case: "index, some kept",
            table: items,
            plan: plan_of(items, "k = 0"),
            limit: 5,
            keep: early,
            visited: with_k(0).take_while(|id| *id >= 285).collect(),
        },
        LimitedRead {
            case: "index under a bound",
            table: items,
            plan: plan_of(items, "k < 2"),
            limit: 2,
            keep: every,
            visited: vec![598, 595],
        },
        LimitedRead {
            case: "index between bounds",
            table: items,
            plan: plan_of(items, "k > 0 AND k <= 1"),
            limit: 201,
            keep: every,
            visited: with_k(1).collect(),
        },
    ];

    let mut read = db.begin_read();
    let mut write = db.begin_write().unwrap();
    for limited in &cases {
        let LimitedRead {
            case,
            table,
            plan,
            limit,
            keep,
            visited,
        } = limited;
        let backward = ReadOrder::Backward;
        let seen = visited_ids(&mut read.view(), table, plan, backward, Some(*limit), keep);
        assert_eq!(&seen, visited, "{case} through a read view");
        let seen = visited_ids(&mut write, table, plan, backward, Some(*limit), keep);
        assert_eq!(&seen, visited, "{case} through a write transaction");
    }
}

#[test]
fn a_key_prefix_is_read_from_either_end_without_the_keys_that_only_begin_with_its_bytes() {
    let db = citadel::DatabaseBuilder::new("")
        .passphrase(b"visited-rows")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE named (a TEXT, b INTEGER, PRIMARY KEY (a, b))")
        .unwrap();
    // The key of a text that goes on past a zero byte begins with the whole key of `x` and
    // sorts after every row of `x`.
    for (a, b) in [("w", 9), ("x", 1), ("x", 2), ("x\0y", 3), ("y", 9)] {
        conn.execute_params(
            "INSERT INTO named VALUES ($1, $2)",
            &[Value::Text(a.into()), Value::Integer(b)],
        )
        .unwrap();
    }
    drop(conn);
    let schemas = crate::schema::SchemaManager::load(&db).unwrap();
    let named = schemas.get("named").unwrap();
    let plan = plan_of(named, "a = 'x'");
    assert!(matches!(plan, ScanPlan::PkPrefixScan { .. }), "{plan:?}");

    let mut read = db.begin_read();
    for (order, expected) in [(ReadOrder::Forward, [1, 2]), (ReadOrder::Backward, [2, 1])] {
        let mut view = read.view();
        let mut seen = Vec::new();
        visit_planned_rows(&mut view, named, &plan, None, order, None, |key, _value| {
            seen.push(decode_composite_key(key, 2)?.remove(1));
            Ok(true)
        })
        .unwrap();
        assert_eq!(seen, expected.map(Value::Integer), "{order:?}");
    }
}

#[test]
fn an_index_range_is_read_backward_past_the_entries_that_only_begin_with_its_bound() {
    let db = citadel::DatabaseBuilder::new("")
        .passphrase(b"visited-rows")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE words (id INTEGER PRIMARY KEY, word TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX words_word ON words (word)")
        .unwrap();
    // The entry of a text that goes on past a zero byte begins with the whole key of `x`
    // and lies past a range that ends with `x`.
    for (id, word) in [(1, "w"), (2, "x"), (3, "x\0y"), (4, "y")] {
        conn.execute_params(
            "INSERT INTO words VALUES ($1, $2)",
            &[Value::Integer(id), Value::Text(word.into())],
        )
        .unwrap();
    }
    drop(conn);
    let schemas = crate::schema::SchemaManager::load(&db).unwrap();
    let words = schemas.get("words").unwrap();
    let plan = plan_of(words, "word <= 'x'");
    assert!(matches!(plan, ScanPlan::IndexScan { .. }), "{plan:?}");

    let mut read = db.begin_read();
    for (order, expected) in [(ReadOrder::Forward, [1, 2]), (ReadOrder::Backward, [2, 1])] {
        let visited = visited_ids(&mut read.view(), words, &plan, order, None, every);
        assert_eq!(visited, expected, "{order:?}");
    }
}

#[test]
fn an_index_range_ends_at_its_least_upper_bound_or_with_its_prefix() {
    let prefix = encode_key_value(&Value::Integer(7));
    let key = |bound: i64| {
        let bound = encode_key_value(&Value::Integer(bound));
        [prefix.as_slice(), bound.as_slice()].concat()
    };
    let end = |conds: &[(BinOp, Value)]| KeyRange::for_index(&prefix, conds).end;
    assert_eq!(end(&[]), Some(components_end(&prefix)));
    assert_eq!(
        end(&[(BinOp::Gt, Value::Integer(3))]),
        Some(components_end(&prefix))
    );
    assert_eq!(end(&[(BinOp::Lt, Value::Integer(5))]), Some(key(5)));
    assert_eq!(
        end(&[(BinOp::LtEq, Value::Integer(5))]),
        Some(components_end(&key(5)))
    );
    assert_eq!(
        end(&[
            (BinOp::Lt, Value::Integer(9)),
            (BinOp::LtEq, Value::Integer(5)),
        ]),
        Some(components_end(&key(5)))
    );
}

#[test]
fn a_failing_visit_ends_the_read_with_its_failure() {
    let db = visited_rows_db();
    let schemas = crate::schema::SchemaManager::load(&db).unwrap();
    let items = schemas.get("items").unwrap();
    let pairs = schemas.get("pairs").unwrap();
    let cases = [
        ("table", items, ScanPlan::SeqScan),
        ("key list", items, plan_of(items, "id IN (1, 2, 3, 4, 5)")),
        ("key range", items, plan_of(items, "id >= 10")),
        ("key prefix", pairs, plan_of(pairs, "a = 2")),
        ("index", items, plan_of(items, "k = 1")),
    ];
    /// Visits `plan` in `order` with a visitor that fails at its third row; the failure
    /// and the rows visited.
    fn failing_visit(
        txn: &mut impl TableRead,
        table: &TableSchema,
        plan: &ScanPlan,
        order: ReadOrder,
    ) -> (Result<()>, usize) {
        let mut visited = 0;
        let outcome = visit_planned_rows(txn, table, plan, None, order, None, |_key, _value| {
            visited += 1;
            if visited == 3 {
                return Err(SqlError::InvalidValue("third row".into()));
            }
            Ok(true)
        });
        (outcome, visited)
    }

    let mut read = db.begin_read();
    let mut write = db.begin_write().unwrap();
    for (case, table, plan) in &cases {
        for order in [ReadOrder::Forward, ReadOrder::Backward] {
            let outcomes = [
                (
                    "a read view",
                    failing_visit(&mut read.view(), table, plan, order),
                ),
                (
                    "a write transaction",
                    failing_visit(&mut write, table, plan, order),
                ),
            ];
            for (side, (outcome, visited)) in outcomes {
                assert!(
                    matches!(&outcome, Err(SqlError::InvalidValue(message)) if message == "third row"),
                    "{case} {order:?} through {side}: {outcome:?}"
                );
                assert_eq!(visited, 3, "{case} {order:?} through {side}");
            }
        }
    }
}
