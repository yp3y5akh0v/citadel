use super::*;
use crate::encoding::encode_composite_key;
use crate::eval::ColumnMap;
use crate::parser::{BinOp, Expr, GeneratedKind, OrderByItem, SelectColumn};
use crate::types::{Collation, ColumnDef, DataType, IndexDef, IndexKey, TableSchema, Value};

#[test]
fn input_slot_projection_moves_unique_values_checks_bounds_and_preserves_repeats() {
    let columns = vec![col("visible", DataType::Integer)];
    let slot = |index, name: &str| SelectColumn::Expr {
        expr: Expr::InputRef {
            index,
            collation: None,
        },
        alias: Some(name.into()),
    };
    let token = citadel::CancelToken::new();
    for cancel in [None, Some(&token)] {
        let payload = crate::types::CompactString::from("long window value ".repeat(128));
        let original_allocation = payload.as_ptr();
        let (names, rows) = project_rows_with_cancel(
            &columns,
            &[slot(1, "window_value")],
            vec![vec![Value::Integer(7), Value::Text(payload)]],
            cancel,
        )
        .unwrap();
        assert_eq!(names, ["window_value"]);
        let Value::Text(text) = &rows[0][0] else {
            panic!("expected text slot");
        };
        assert_eq!(
            text.as_ptr(),
            original_allocation,
            "unique projection cloned the owned value"
        );

        let (_, repeated) = project_rows_with_cancel(
            &columns,
            &[slot(1, "first"), slot(1, "second")],
            vec![vec![Value::Integer(7), Value::Text("kept twice".into())]],
            cancel,
        )
        .unwrap();
        assert_eq!(
            repeated,
            vec![vec![
                Value::Text("kept twice".into()),
                Value::Text("kept twice".into())
            ]]
        );
        for index in [2, usize::MAX] {
            assert!(matches!(
                project_rows_with_cancel(
                    &columns,
                    &[slot(index, "invalid")],
                    vec![vec![Value::Integer(7), Value::Null]],
                    cancel,
                ),
                Err(SqlError::Plan(_))
            ));
        }
    }
}

fn col(name: &str, dt: DataType) -> ColumnDef {
    ColumnDef {
        name: name.into(),
        data_type: dt,
        nullable: true,
        position: 0,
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

fn cols(specs: &[(&str, DataType)]) -> Vec<ColumnDef> {
    specs
        .iter()
        .enumerate()
        .map(|(i, (n, t))| {
            let mut c = col(n, *t);
            c.position = i as u16;
            c
        })
        .collect()
}

fn schema(name: &str, cs: Vec<ColumnDef>, pk: Vec<u16>) -> TableSchema {
    TableSchema::new(name.into(), cs, pk, vec![], vec![], vec![])
}

fn i(n: i64) -> Value {
    Value::Integer(n)
}

#[test]
fn a_key_and_a_value_may_be_as_long_as_storage_holds() {
    assert!(check_sizes(MAX_KEY_SIZE, MAX_VALUE_SIZE).is_ok());
    assert!(matches!(
        check_sizes(MAX_KEY_SIZE + 1, 0),
        Err(SqlError::KeyTooLarge { size, max }) if size == max + 1
    ));
    assert!(matches!(
        check_sizes(0, MAX_VALUE_SIZE + 1),
        Err(SqlError::RowTooLarge { size, max }) if size == max + 1
    ));
}

#[test]
fn interval_columns_keyed_by_length_sort_on_the_flat_path() {
    let mut columns = cols(&[("id", DataType::Integer), ("v", DataType::Interval)]);
    columns[1].collation = Collation::IntervalLength;
    let map = ColumnMap::new(&columns);
    let order_by = [OrderByItem {
        expr: Expr::Column("v".into()),
        output_name: None,
        output_ordinal: None,
        descending: false,
        nulls_first: None,
    }];
    assert_eq!(try_resolve_flat_sort_col(&order_by, &map), Some(1));
    assert_eq!(try_resolve_collated_flat_sort(&order_by, &map), None);
}

#[test]
fn unique_encoder_reports_null_and_retains_exact_collated_keys() {
    let table = schema(
        "t",
        cols(&[("id", DataType::Integer), ("body", DataType::Text)]),
        vec![0],
    );
    let index = IndexDef::from_column_lists(
        "uq".into(),
        vec![1],
        vec![Collation::NoCase],
        true,
        None,
        None,
        crate::types::IndexKind::BTree,
    );
    let row_key = encode_composite_key(&[i(7)]);
    for body in [Value::Text("MiXeD".into()), Value::Null] {
        let row = [i(7), body];
        let mut expected = Vec::new();
        crate::encoding::encode_key_value_collated_into(&row[1], Collation::NoCase, &mut expected);
        if row[1].is_null() {
            expected.extend_from_slice(&row_key);
        }
        let mut encoded = vec![0xff];
        let null = encode_index_key_into_with_schema_and_cancel(
            &index,
            &row,
            &row_key,
            &table,
            &mut encoded,
            None,
        )
        .unwrap();
        assert_eq!(null, row[1].is_null());
        assert_eq!(encoded, expected);
    }
}

#[test]
fn unique_expression_encoder_reports_evaluated_null_and_errors() {
    let table = schema(
        "t",
        cols(&[("id", DataType::Integer), ("body", DataType::Text)]),
        vec![0],
    );
    let index = |sql: &str| IndexDef {
        name: "uq".into(),
        keys: vec![IndexKey::Expr {
            expr: crate::parser::parse_sql_expr(sql).unwrap(),
            original_sql: sql.into(),
        }],
        unique: true,
        predicate_sql: None,
        predicate_expr: None,
        kind: crate::types::IndexKind::BTree,
        ann_filter_cols: Vec::new(),
    };
    let row = [i(7), Value::Text("text".into())];
    let row_key = encode_composite_key(&row[..1]);
    let mut encoded = Vec::new();
    let null = encode_index_key_into_with_schema_and_cancel(
        &index("NULLIF(body,'text')"),
        &row,
        &row_key,
        &table,
        &mut encoded,
        None,
    )
    .unwrap();
    assert!(null);
    assert_eq!(encoded, encode_composite_key(&[Value::Null, i(7)]));
    assert!(encode_index_key_into_with_schema_and_cancel(
        &index("CAST(body AS INTEGER)"),
        &row,
        &row_key,
        &table,
        &mut encoded,
        None
    )
    .is_err());
}

#[test]
fn full_row_decode_rejects_truncated_headers_without_panicking() {
    let table = schema(
        "t",
        cols(&[("id", DataType::Integer), ("v", DataType::Integer)]),
        vec![0],
    );
    let key = encode_composite_key(&[i(1)]);
    for data in [&[][..], &[1][..], &[1, 0][..]] {
        let outcome =
            std::panic::catch_unwind(|| decode_full_row_with_cancel(&table, &key, data, None));
        assert!(matches!(outcome, Ok(Err(SqlError::InvalidValue(_)))));
    }
}

#[test]
fn projected_decode_fallback_preserves_keys_values_and_nulls() {
    use crate::encoding::encode_row;

    let encode_v1 = |values: &[Value]| {
        let mut row = (values.len() as u16).to_le_bytes().to_vec();
        if !values.is_empty() {
            row.push(0);
        }
        for (idx, value) in values.iter().enumerate() {
            let bytes = match value {
                Value::Integer(n) => n.to_le_bytes(),
                Value::Real(n) => n.to_le_bytes(),
                Value::Null => {
                    row[2] |= 1 << idx;
                    continue;
                }
                _ => panic!("numeric fixture required"),
            };
            row.push(value.data_type().type_tag());
            row.extend_from_slice(&8u32.to_le_bytes());
            row.extend_from_slice(&bytes);
        }
        row
    };

    let table = schema(
        "t",
        cols(&[
            ("id", DataType::Real),
            ("a", DataType::Integer),
            ("b", DataType::Real),
        ]),
        vec![0],
    );
    let key = encode_composite_key(&[Value::Real(1.5)]);
    for projection in [vec![0, 1, 2], vec![2, 0, 1], vec![0], vec![2]] {
        let decoder = ProjectedDecoder::try_new(&table, &projection).unwrap();
        for values in [
            vec![i(7), Value::Real(2.5)],
            vec![Value::Null, Value::Real(2.5)],
            vec![i(7), Value::Null],
            vec![i(7)],
            vec![],
            vec![i(7), i(2)],
        ] {
            for encoded in [encode_row(&values), encode_v1(&values)] {
                let full = decode_full_row_with_cancel(&table, &key, &encoded, None).unwrap();
                let expected: Vec<_> = projection.iter().map(|&col| full[col].clone()).collect();
                assert_eq!(decoder.decode(&key, &encoded).unwrap(), expected);
            }
        }
    }
}

#[test]
fn posting_lists_sort_by_length_stably() {
    let lists = vec![vec![1, 2], vec![3], vec![4, 5], vec![]];
    assert_eq!(
        sort_lists_by_len(lists, None).unwrap(),
        vec![vec![], vec![3], vec![1, 2], vec![4, 5]]
    );
}

#[test]
fn posting_list_sort_honours_a_pre_cancelled_token() {
    let token = citadel::CancelToken::new();
    token.cancel();
    let error = sort_lists_by_len(vec![vec![1], vec![]], Some(&token)).unwrap_err();
    assert!(matches!(
        error,
        SqlError::Storage(citadel_core::Error::Interrupted)
    ));
}

#[test]
fn scalar_to_tsvector_observes_cancellation_inside_one_value() {
    use citadel::{Argon2Profile, CancelToken, DatabaseBuilder};

    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseBuilder::new(dir.path().join("scalar-fts-value-cancel.citadel"))
        .passphrase(b"scalar-fts-value-cancel-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    let token = CancelToken::new();
    db.set_cancel(Some(token.clone()));
    let text = "searchable ".repeat(CANCEL_CHECK_INTERVAL * 4);
    let _cancel = crate::fts::cancel_tokenize_after(token, CANCEL_CHECK_INTERVAL + 1);

    let error = conn
        .query_params("SELECT to_tsvector($1)", &[Value::Text(text.into())])
        .expect_err("scalar tokenization completed after the in-value hook tripped");

    assert!(matches!(
        error,
        SqlError::Storage(citadel_core::Error::Interrupted)
    ));
}

#[test]
fn implicit_text_match_observes_cancellation_inside_vectorization() {
    use citadel::{Argon2Profile, CancelToken, DatabaseBuilder};

    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseBuilder::new(dir.path().join("implicit-fts-match-cancel.citadel"))
        .passphrase(b"implicit-fts-match-cancel-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    let token = CancelToken::new();
    db.set_cancel(Some(token.clone()));
    let text = "searchable ".repeat(CANCEL_CHECK_INTERVAL * 4);
    // The short right-hand query is evaluated first; trip only once the
    // implicit TEXT -> TSVECTOR conversion has begun.
    let _cancel = crate::fts::cancel_tokenize_after(token, CANCEL_CHECK_INTERVAL + 64);

    let error = conn
        .query_params(
            "SELECT $1 @@ plainto_tsquery('searchable')",
            &[Value::Text(text.into())],
        )
        .expect_err("implicit vectorization ignored in-value cancellation");

    assert!(matches!(
        error,
        SqlError::Storage(citadel_core::Error::Interrupted)
    ));
}

#[test]
fn cancelled_fts_value_update_leaves_row_and_index_as_they_were() {
    use citadel::{Argon2Profile, CancelToken, DatabaseBuilder};

    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseBuilder::new(dir.path().join("fts-value-cancel.citadel"))
        .passphrase(b"fts-value-cancel-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts (body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'original marker')")
        .unwrap();
    conn.execute("BEGIN").unwrap();

    let token = CancelToken::new();
    db.set_cancel(Some(token.clone()));
    let replacement = "replacement ".repeat(CANCEL_CHECK_INTERVAL * 4);
    let error = {
        // The old index value is extracted first. The hook trips inside the
        // replacement text, and nothing is written before both are known.
        let _cancel = crate::fts::cancel_tokenize_after(token, CANCEL_CHECK_INTERVAL + 64);
        conn.execute_params(
            "UPDATE docs SET body = $1 WHERE id = 1",
            &[Value::Text(replacement.into())],
        )
        .expect_err("the large FTS value ignored its in-value cancellation")
    };
    assert!(matches!(
        error,
        SqlError::Storage(citadel_core::Error::Interrupted)
    ));

    db.set_cancel(None);
    conn.execute("INSERT INTO docs VALUES (2, 'later')")
        .expect("the interrupted statement had written nothing");
    conn.execute("COMMIT").unwrap();
    drop(conn);

    let conn = crate::Connection::open(&db).unwrap();
    let row = conn.query("SELECT body FROM docs WHERE id = 1").unwrap();
    assert_eq!(row.rows, vec![vec![Value::Text("original marker".into())]]);
    let old_hit = conn
        .query("SELECT id FROM docs WHERE body @@ to_tsquery('original')")
        .unwrap();
    assert_eq!(old_hit.rows, vec![vec![Value::Integer(1)]]);
    let replacement_hit = conn
        .query("SELECT id FROM docs WHERE body @@ to_tsquery('replacement')")
        .unwrap();
    assert!(replacement_hit.rows.is_empty());
}

#[test]
fn coerce_for_column_int_to_real() {
    let c = col("v", DataType::Real);
    let r = coerce_for_column(i(7), &c, false).unwrap();
    assert!(matches!(r, Value::Real(_)));
}

#[test]
fn coerce_for_column_null_passes_through_when_nullable() {
    let c = col("v", DataType::Integer);
    let r = coerce_for_column(Value::Null, &c, false).unwrap();
    assert!(matches!(r, Value::Null));
}

#[test]
fn coerce_for_column_strict_mismatch_errors() {
    let c = col("v", DataType::Integer);
    let r = coerce_for_column(Value::Text("notanumber".into()), &c, true);
    assert!(r.is_err());
}

#[test]
fn eval_const_int_basic() {
    let e = Expr::Literal(i(42));
    assert_eq!(eval_const_int(&e).unwrap(), 42);
}

#[test]
fn eval_const_int_wrong_type_errors() {
    let e = Expr::Literal(Value::Text("abc".into()));
    assert!(eval_const_int(&e).is_err());
}

#[test]
fn eval_const_int_from_arithmetic() {
    let e = Expr::BinaryOp {
        left: Box::new(Expr::Literal(i(2))),
        op: BinOp::Add,
        right: Box::new(Expr::Literal(i(3))),
    };
    assert_eq!(eval_const_int(&e).unwrap(), 5);
}

#[test]
fn nonnegative_row_counts_saturate_at_the_target_width() {
    for value in [
        i64::MIN,
        -1,
        0,
        1,
        i64::from(u32::MAX),
        i64::from(u32::MAX) + 1,
        i64::from(u32::MAX) + 2,
        i64::MAX,
    ] {
        let expected = (value.max(0) as u128).min(usize::MAX as u128) as usize;
        assert_eq!(nonnegative_row_count(value), expected, "{value}");
        assert_eq!(
            eval_row_count(&Expr::Literal(i(value))).unwrap(),
            expected,
            "{value}"
        );
    }
}

#[test]
fn eval_row_count_preserves_integer_expression_semantics() {
    let expression = Expr::BinaryOp {
        left: Box::new(Expr::Literal(i(i64::from(u32::MAX)))),
        op: BinOp::Add,
        right: Box::new(Expr::Literal(i(2))),
    };
    assert_eq!(
        eval_row_count(&expression).unwrap(),
        nonnegative_row_count(i64::from(u32::MAX) + 2)
    );
    for value in [Value::Null, Value::Real(1.0), Value::Text("1".into())] {
        let expression = Expr::Literal(value);
        assert_eq!(
            eval_row_count(&expression).unwrap_err().to_string(),
            eval_const_int(&expression).unwrap_err().to_string()
        );
    }
}

#[test]
fn eval_const_expr_basic() {
    let e = Expr::Literal(i(99));
    assert_eq!(eval_const_expr(&e).unwrap(), i(99));
}

#[test]
fn expr_display_name_column() {
    assert_eq!(expr_display_name(&Expr::Column("x".into())), "x");
}

#[test]
fn expr_display_name_qualified() {
    assert_eq!(
        expr_display_name(&Expr::QualifiedColumn {
            table: "t".into(),
            column: "x".into()
        }),
        "t.x"
    );
}

#[test]
fn expr_display_name_count_star() {
    assert_eq!(expr_display_name(&Expr::CountStar), "COUNT(*)");
}

#[test]
fn expr_display_name_function() {
    let e = Expr::Function {
        name: "UPPER".into(),
        args: vec![Expr::Column("name".into())],
        distinct: false,
        filter: None,
    };
    assert_eq!(expr_display_name(&e), "UPPER(name)");
}

#[test]
fn expr_display_name_function_distinct() {
    let e = Expr::Function {
        name: "COUNT".into(),
        args: vec![Expr::Column("id".into())],
        distinct: true,
        filter: None,
    };
    assert_eq!(expr_display_name(&e), "COUNT(DISTINCT id)");
}

#[test]
fn expr_display_name_binary_op() {
    let e = Expr::BinaryOp {
        left: Box::new(Expr::Column("a".into())),
        op: BinOp::Eq,
        right: Box::new(Expr::Literal(i(1))),
    };
    assert_eq!(expr_display_name(&e), "a = 1");
}

#[test]
fn op_symbol_comparison() {
    assert_eq!(op_symbol(&BinOp::Eq), "=");
    assert_eq!(op_symbol(&BinOp::NotEq), "<>");
    assert_eq!(op_symbol(&BinOp::LtEq), "<=");
    assert_eq!(op_symbol(&BinOp::GtEq), ">=");
}

#[test]
fn op_symbol_arithmetic() {
    assert_eq!(op_symbol(&BinOp::Add), "+");
    assert_eq!(op_symbol(&BinOp::Sub), "-");
    assert_eq!(op_symbol(&BinOp::Mul), "*");
    assert_eq!(op_symbol(&BinOp::Div), "/");
    assert_eq!(op_symbol(&BinOp::Mod), "%");
}

#[test]
fn op_symbol_logical() {
    assert_eq!(op_symbol(&BinOp::And), "AND");
    assert_eq!(op_symbol(&BinOp::Or), "OR");
    assert_eq!(op_symbol(&BinOp::Concat), "||");
}

#[test]
fn op_symbol_json() {
    assert_eq!(op_symbol(&BinOp::JsonGet), "->");
    assert_eq!(op_symbol(&BinOp::JsonGetText), "->>");
    assert_eq!(op_symbol(&BinOp::JsonContains), "@>");
}

#[test]
fn infer_expr_type_column_in_columns() {
    let cs = cols(&[("x", DataType::Integer), ("y", DataType::Text)]);
    assert_eq!(
        infer_expr_type(&Expr::Column("x".into()), &cs),
        DataType::Integer
    );
    assert_eq!(
        infer_expr_type(&Expr::Column("y".into()), &cs),
        DataType::Text
    );
}

#[test]
fn infer_expr_type_unknown_column_returns_null() {
    let cs = cols(&[("x", DataType::Integer)]);
    assert_eq!(
        infer_expr_type(&Expr::Column("missing".into()), &cs),
        DataType::Null
    );
}

#[test]
fn infer_expr_type_literal() {
    assert_eq!(
        infer_expr_type(&Expr::Literal(i(1)), &[]),
        DataType::Integer
    );
    assert_eq!(
        infer_expr_type(&Expr::Literal(Value::Text("x".into())), &[]),
        DataType::Text
    );
}

#[test]
fn infer_expr_type_count_star() {
    assert_eq!(infer_expr_type(&Expr::CountStar, &[]), DataType::Integer);
}

#[test]
fn infer_expr_type_count_function() {
    let e = Expr::Function {
        name: "COUNT".into(),
        args: vec![Expr::Column("x".into())],
        distinct: false,
        filter: None,
    };
    assert_eq!(infer_expr_type(&e, &[]), DataType::Integer);
}

#[test]
fn infer_expr_type_avg_function() {
    let e = Expr::Function {
        name: "AVG".into(),
        args: vec![Expr::Column("x".into())],
        distinct: false,
        filter: None,
    };
    assert_eq!(infer_expr_type(&e, &[]), DataType::Real);
}

#[test]
fn detect_fast_gen_eval_col_add_col() {
    let ts = schema(
        "t",
        cols(&[("a", DataType::Integer), ("b", DataType::Integer)]),
        vec![],
    );
    let e = Expr::BinaryOp {
        left: Box::new(Expr::Column("a".into())),
        op: BinOp::Add,
        right: Box::new(Expr::Column("b".into())),
    };
    assert!(matches!(
        detect_fast_gen_eval(&e, &ts),
        FastGenEval::IntColAddCol { .. }
    ));
}

#[test]
fn detect_fast_gen_eval_col_mul_lit() {
    let ts = schema("t", cols(&[("a", DataType::Integer)]), vec![]);
    let e = Expr::BinaryOp {
        left: Box::new(Expr::Column("a".into())),
        op: BinOp::Mul,
        right: Box::new(Expr::Literal(i(3))),
    };
    assert!(matches!(
        detect_fast_gen_eval(&e, &ts),
        FastGenEval::IntColMulAdd { mul: 3, add: 0, .. }
    ));
}

#[test]
fn detect_fast_gen_eval_col_mul_add_lit() {
    let ts = schema("t", cols(&[("a", DataType::Integer)]), vec![]);
    let inner = Expr::BinaryOp {
        left: Box::new(Expr::Column("a".into())),
        op: BinOp::Mul,
        right: Box::new(Expr::Literal(i(2))),
    };
    let e = Expr::BinaryOp {
        left: Box::new(inner),
        op: BinOp::Add,
        right: Box::new(Expr::Literal(i(10))),
    };
    assert!(matches!(
        detect_fast_gen_eval(&e, &ts),
        FastGenEval::IntColMulAdd {
            mul: 2,
            add: 10,
            ..
        }
    ));
}

#[test]
fn detect_fast_gen_eval_non_matching_returns_none_variant() {
    let ts = schema("t", cols(&[("a", DataType::Integer)]), vec![]);
    let e = Expr::BinaryOp {
        left: Box::new(Expr::Column("a".into())),
        op: BinOp::Sub,
        right: Box::new(Expr::Literal(i(1))),
    };
    assert!(matches!(detect_fast_gen_eval(&e, &ts), FastGenEval::None));
}

#[test]
fn eval_fast_gen_col_add_col_int() {
    let ts = schema(
        "t",
        cols(&[("a", DataType::Integer), ("b", DataType::Integer)]),
        vec![],
    );
    let cm = ColumnMap::new(&ts.columns);
    let row = vec![i(3), i(4)];
    let e = Expr::BinaryOp {
        left: Box::new(Expr::Column("a".into())),
        op: BinOp::Add,
        right: Box::new(Expr::Column("b".into())),
    };
    let fast = detect_fast_gen_eval(&e, &ts);
    let result = eval_fast_gen(&fast, &e, &row, &cm).unwrap();
    assert_eq!(result, i(7));
}

#[test]
fn eval_fast_gen_col_mul_add() {
    let ts = schema("t", cols(&[("x", DataType::Integer)]), vec![]);
    let cm = ColumnMap::new(&ts.columns);
    let row = vec![i(5)];
    let inner = Expr::BinaryOp {
        left: Box::new(Expr::Column("x".into())),
        op: BinOp::Mul,
        right: Box::new(Expr::Literal(i(3))),
    };
    let e = Expr::BinaryOp {
        left: Box::new(inner),
        op: BinOp::Add,
        right: Box::new(Expr::Literal(i(1))),
    };
    let fast = detect_fast_gen_eval(&e, &ts);
    let result = eval_fast_gen(&fast, &e, &row, &cm).unwrap();
    assert_eq!(result, i(16));
}

#[test]
fn eval_fast_gen_falls_back_for_null_input() {
    let ts = schema(
        "t",
        cols(&[("a", DataType::Integer), ("b", DataType::Integer)]),
        vec![],
    );
    let cm = ColumnMap::new(&ts.columns);
    let row = vec![Value::Null, i(4)];
    let e = Expr::BinaryOp {
        left: Box::new(Expr::Column("a".into())),
        op: BinOp::Add,
        right: Box::new(Expr::Column("b".into())),
    };
    let fast = detect_fast_gen_eval(&e, &ts);
    let result = eval_fast_gen(&fast, &e, &row, &cm).unwrap();
    assert_eq!(result, Value::Null);
}

fn generated_mul_add_expr(mul: i64, add: i64) -> Expr {
    Expr::BinaryOp {
        left: Box::new(Expr::BinaryOp {
            left: Box::new(Expr::Column("a".into())),
            op: BinOp::Mul,
            right: Box::new(Expr::Literal(i(mul))),
        }),
        op: BinOp::Add,
        right: Box::new(Expr::Literal(i(add))),
    }
}

fn generated_fast_results(expr: &Expr, row: &[Value]) -> (Result<Value>, Result<Value>) {
    let table = schema(
        "t",
        cols(&[("a", DataType::Integer), ("b", DataType::Integer)]),
        vec![],
    );
    let col_map = table.column_map();
    let fast = detect_fast_gen_eval(expr, &table);
    assert!(!matches!(fast, FastGenEval::None));
    (
        eval_fast_gen(&fast, expr, row, col_map),
        eval_expr(expr, &EvalCtx::new(col_map, row)),
    )
}

fn assert_fast_generated_overflow(expr: &Expr, row: &[Value]) {
    let (fast, generic) = generated_fast_results(expr, row);
    assert!(
        matches!(&generic, Err(SqlError::IntegerOverflow)),
        "generic evaluator must report overflow: {generic:?}"
    );
    assert!(
        matches!(&fast, Err(SqlError::IntegerOverflow)),
        "fast evaluator must match generic overflow: {fast:?}"
    );
}

#[test]
fn eval_fast_gen_addition_overflow_matches_generic() {
    let expr = Expr::BinaryOp {
        left: Box::new(Expr::Column("a".into())),
        op: BinOp::Add,
        right: Box::new(Expr::Column("b".into())),
    };
    for row in [vec![i(i64::MAX), i(1)], vec![i(i64::MIN), i(-1)]] {
        assert_fast_generated_overflow(&expr, &row);
    }
}

#[test]
fn eval_fast_gen_multiplication_overflow_matches_generic() {
    for (value, mul) in [(i64::MAX, 2), (i64::MIN, -1)] {
        let expr = Expr::BinaryOp {
            left: Box::new(Expr::Column("a".into())),
            op: BinOp::Mul,
            right: Box::new(Expr::Literal(i(mul))),
        };
        assert_fast_generated_overflow(&expr, &[i(value), i(0)]);
    }
}

#[test]
fn eval_fast_gen_add_overflow_after_valid_product_matches_generic() {
    assert_fast_generated_overflow(&generated_mul_add_expr(2, 2), &[i(i64::MAX / 2), i(0)]);
}

#[test]
fn eval_fast_gen_intermediate_product_overflow_matches_generic() {
    // A wider fused computation would fit, but SQL evaluates the product first.
    let value = i64::MAX;
    let add = -i64::MAX;
    assert_eq!(i128::from(value) * 2 + i128::from(add), i128::from(value));
    assert_fast_generated_overflow(&generated_mul_add_expr(2, add), &[i(value), i(0)]);
}

#[test]
fn eval_fast_gen_controls_match_generic() {
    for expr in [
        Expr::BinaryOp {
            left: Box::new(Expr::Column("a".into())),
            op: BinOp::Add,
            right: Box::new(Expr::Column("b".into())),
        },
        generated_mul_add_expr(3, 1),
    ] {
        for row in [
            vec![i(3), i(4)],
            vec![Value::Null, i(4)],
            vec![Value::Real(2.5), i(4)],
            vec![i(3), Value::Real(1.5)],
        ] {
            let (fast, generic) = generated_fast_results(&expr, &row);
            assert_eq!(fast.unwrap(), generic.unwrap(), "row: {row:?}");
        }
        let (fast, generic) = generated_fast_results(&expr, &[Value::Text("3".into()), i(4)]);
        assert!(matches!(&generic, Err(SqlError::TypeMismatch { .. })));
        assert!(matches!(&fast, Err(SqlError::TypeMismatch { .. })));
        assert_eq!(
            fast.unwrap_err().to_string(),
            generic.unwrap_err().to_string()
        );
    }
}

#[test]
fn materialize_virtual_evaluates_generated_columns() {
    let mut c2 = col("doubled", DataType::Integer);
    c2.position = 1;
    c2.generated_kind = Some(GeneratedKind::Virtual);
    c2.generated_expr = Some(Expr::BinaryOp {
        left: Box::new(Expr::Column("x".into())),
        op: BinOp::Mul,
        right: Box::new(Expr::Literal(i(2))),
    });
    let ts = schema(
        "t",
        {
            let mut v = cols(&[("x", DataType::Integer)]);
            v.push(c2);
            v
        },
        vec![0],
    );
    let mut row = vec![i(7), Value::Null];
    materialize_virtual_with_cancel(&ts, &mut row, None).unwrap();
    assert_eq!(row[1], i(14));
}

#[test]
fn materialize_virtual_no_op_when_no_virtual_columns() {
    let ts = schema(
        "t",
        cols(&[("x", DataType::Integer), ("y", DataType::Integer)]),
        vec![0],
    );
    let mut row = vec![i(1), i(2)];
    materialize_virtual_with_cancel(&ts, &mut row, None).unwrap();
    assert_eq!(row, vec![i(1), i(2)]);
}

#[test]
fn partial_virtual_decode_collects_dependencies_in_scalar_expression_forms() {
    for (sql, data_type, expected) in [
        ("a IS NULL", DataType::Boolean, Value::Boolean(false)),
        ("a IS NOT NULL", DataType::Boolean, Value::Boolean(true)),
        ("a BETWEEN b AND c", DataType::Boolean, Value::Boolean(true)),
        ("a IN (b, c)", DataType::Boolean, Value::Boolean(false)),
        (
            "a IS DISTINCT FROM b",
            DataType::Boolean,
            Value::Boolean(true),
        ),
        (
            "body LIKE pattern ESCAPE '!'",
            DataType::Boolean,
            Value::Boolean(true),
        ),
        (
            "body COLLATE NOCASE",
            DataType::Text,
            Value::Text("pre_fix".into()),
        ),
        ("CAST(a IS NOT NULL AS INTEGER)", DataType::Integer, i(1)),
    ] {
        let mut columns = cols(&[
            ("id", DataType::Integer),
            ("a", DataType::Integer),
            ("b", DataType::Integer),
            ("c", DataType::Integer),
            ("body", DataType::Text),
            ("pattern", DataType::Text),
            ("g", data_type),
            ("unused", DataType::Integer),
        ]);
        columns[6].generated_kind = Some(GeneratedKind::Virtual);
        columns[6].generated_expr = Some(crate::parser::parse_sql_expr(sql).unwrap());
        columns[7].generated_kind = Some(GeneratedKind::Virtual);
        columns[7].generated_expr =
            Some(crate::parser::parse_sql_expr("9223372036854775807 + a").unwrap());
        let table = schema("t", columns, vec![0]);
        let key = encode_composite_key(&[i(1)]);
        let value = crate::encoding::encode_row(&[
            i(3),
            i(2),
            i(4),
            Value::Text("pre_fix".into()),
            Value::Text("pre!_%".into()),
            Value::Null,
            Value::Null,
        ]);

        let decoder = PartialDecodeCtx::new_with_cancel(&table, &[6], None).unwrap();
        let row = decoder.decode_with_cancel(&key, &value, None).unwrap();
        assert_eq!(row[6], expected, "{sql}");
        assert_eq!(row[7], Value::Null, "{sql}");
    }
}

#[test]
fn partial_virtual_decode_deduplicates_dependencies_and_resets_reused_rows() {
    let mut columns = cols(&[
        ("id", DataType::Integer),
        ("a", DataType::Integer),
        ("g", DataType::Boolean),
    ]);
    columns[2].generated_kind = Some(GeneratedKind::Virtual);
    columns[2].generated_expr = Some(crate::parser::parse_sql_expr("a BETWEEN a AND a").unwrap());
    let table = schema("t", columns, vec![0]);
    let decoder = PartialDecodeCtx::new_with_cancel(&table, &[2, 1, 2], None).unwrap();
    assert_eq!(decoder.nonpk_targets, vec![0, 1]);
    let key = encode_composite_key(&[i(1)]);
    let mut row = Vec::new();
    for (input, expected) in [(i(3), Value::Boolean(true)), (Value::Null, Value::Null)] {
        let value = crate::encoding::encode_row(&[input, Value::Null]);
        decoder
            .decode_into_with_cancel(&key, &value, &mut row, None)
            .unwrap();
        assert_eq!(row[2], expected);
    }
}

#[test]
fn partial_virtual_decode_matches_full_decode_for_nested_dependencies() {
    let mut columns = cols(&[
        ("id", DataType::Integer),
        ("a", DataType::Integer),
        ("g1", DataType::Integer),
        ("g2", DataType::Boolean),
    ]);
    for (index, sql) in [(2, "a * 2"), (3, "g1 IS NULL")] {
        columns[index].generated_kind = Some(GeneratedKind::Virtual);
        columns[index].generated_expr = Some(crate::parser::parse_sql_expr(sql).unwrap());
    }
    let table = schema("t", columns, vec![0]);
    let key = encode_composite_key(&[i(1)]);
    let decoder = PartialDecodeCtx::new_with_cancel(&table, &[3], None).unwrap();
    for (input, expected) in [(i(3), false), (Value::Null, true)] {
        let value = crate::encoding::encode_row(&[input, Value::Null, Value::Null]);
        let full = decode_full_row_with_cancel(&table, &key, &value, None).unwrap();
        let partial = decoder.decode_with_cancel(&key, &value, None).unwrap();
        assert_eq!(partial[3], Value::Boolean(expected));
        assert_eq!(partial[3], full[3]);
    }
}

#[test]
fn decoding_an_old_row_passes_cancellation_to_its_default_expression() {
    use crate::encoding::encode_row;

    let mut search = col("search", DataType::TsVector);
    search.position = 1;
    search.default_expr = Some(Expr::Function {
        name: "TO_TSVECTOR".into(),
        args: vec![Expr::Literal(Value::Text(
            "several words to tokenize".into(),
        ))],
        distinct: false,
        filter: None,
    });
    let ts = schema(
        "docs",
        {
            let mut columns = cols(&[("id", DataType::Integer)]);
            columns.push(search);
            columns
        },
        vec![0],
    );
    let key = encode_composite_key(&[i(1)]);
    let old_value = encode_row(&[]);
    let token = citadel::CancelToken::new();
    let _cancel = crate::fts::cancel_tokenize_after(token.clone(), 1);

    let error = decode_full_row_with_cancel(&ts, &key, &old_value, Some(&token))
        .expect_err("the old-row default discarded its cancellation token");

    assert!(matches!(
        error,
        SqlError::Storage(citadel_core::Error::Interrupted)
    ));
}

#[test]
fn expression_index_key_evaluation_propagates_cancellation() {
    use citadel::{Argon2Profile, DatabaseBuilder};

    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseBuilder::new(dir.path().join("expression-index-cancel.citadel"))
        .passphrase(b"expression-index-cancel-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_terms ON docs (TO_TSVECTOR(body))")
        .unwrap();

    let token = citadel::CancelToken::new();
    db.set_cancel(Some(token.clone()));
    let _cancel = crate::fts::cancel_tokenize_after(token, 1);
    let error = conn
        .execute("INSERT INTO docs VALUES (1, 'several words to tokenize')")
        .expect_err("expression-index key evaluation discarded its cancellation token");

    assert!(matches!(
        error,
        SqlError::Storage(citadel_core::Error::Interrupted)
    ));
    db.set_cancel(None);
    let result = conn.query("SELECT COUNT(*) FROM docs").unwrap();
    assert_eq!(result.rows, vec![vec![Value::Integer(0)]]);
}

#[test]
fn partial_index_predicate_evaluation_propagates_cancellation() {
    use citadel::{Argon2Profile, DatabaseBuilder};

    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseBuilder::new(dir.path().join("partial-index-cancel.citadel"))
        .passphrase(b"partial-index-cancel-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute(
        "CREATE INDEX docs_nonempty ON docs (id) \
         WHERE TO_TSVECTOR(body) IS NOT NULL",
    )
    .unwrap();

    let token = citadel::CancelToken::new();
    db.set_cancel(Some(token.clone()));
    let _cancel = crate::fts::cancel_tokenize_after(token, 1);
    let error = conn
        .execute("INSERT INTO docs VALUES (1, 'several words to tokenize')")
        .expect_err("partial-index predicate evaluation discarded its cancellation token");

    assert!(matches!(
        error,
        SqlError::Storage(citadel_core::Error::Interrupted)
    ));
    db.set_cancel(None);
    let result = conn.query("SELECT COUNT(*) FROM docs").unwrap();
    assert_eq!(result.rows, vec![vec![Value::Integer(0)]]);
}

#[test]
fn expression_index_change_detection_uses_only_its_dependencies() {
    let table = schema(
        "users",
        cols(&[
            ("id", DataType::Integer),
            ("email", DataType::Text),
            ("note", DataType::Text),
        ]),
        vec![0],
    );
    let index = IndexDef {
        name: "users_lower_email".into(),
        keys: vec![IndexKey::Expr {
            expr: crate::parser::parse_sql_expr("LOWER(email)").unwrap(),
            original_sql: "LOWER(email)".into(),
        }],
        unique: false,
        predicate_sql: None,
        predicate_expr: None,
        kind: crate::types::IndexKind::BTree,
        ann_filter_cols: Vec::new(),
    };
    let old = vec![i(1), Value::Text("old@example.test".into()), Value::Null];
    let email_changed = vec![i(1), Value::Text("new@example.test".into()), Value::Null];
    let unrelated_changed = vec![
        i(1),
        Value::Text("old@example.test".into()),
        Value::Text("changed".into()),
    ];

    assert!(index_columns_changed(&index, &old, &email_changed, &table));
    assert!(!index_columns_changed(
        &index,
        &old,
        &unrelated_changed,
        &table
    ));
}

#[test]
fn build_output_columns_expands_all_columns() {
    let cs = cols(&[("a", DataType::Integer), ("b", DataType::Text)]);
    let out = build_output_columns(&[SelectColumn::AllColumns], &cs);
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].name, "a");
    assert_eq!(out[1].name, "b");
    assert_eq!(out[0].position, 0);
    assert_eq!(out[1].position, 1);
}

#[test]
fn build_output_columns_aliased_expr() {
    let cs = cols(&[("a", DataType::Integer)]);
    let out = build_output_columns(
        &[SelectColumn::Expr {
            expr: Expr::Column("a".into()),
            alias: Some("renamed".into()),
        }],
        &cs,
    );
    assert_eq!(out[0].name, "renamed");
    assert_eq!(out[0].data_type, DataType::Integer);
}

#[test]
fn fk_index_scan_budget_excludes_the_next_parent() {
    let db = citadel::DatabaseBuilder::new("")
        .passphrase(b"fk-prefix-budget")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE parent (id INTEGER NOT NULL PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE child (id INTEGER NOT NULL PRIMARY KEY, p INTEGER REFERENCES parent(id) ON DELETE CASCADE)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX child_parent ON child (p)")
        .unwrap();
    conn.execute("DROP INDEX __fk_child_0").unwrap();
    conn.execute("INSERT INTO parent VALUES (1), (2)").unwrap();
    conn.execute("INSERT INTO child VALUES (10, 1), (20, 2)")
        .unwrap();

    let schema = crate::schema::SchemaManager::load(&db).unwrap();
    let child = schema.get("child").unwrap();
    let reference =
        super::super::fk::ReferenceKey::new(schema.get("parent").unwrap(), &child.foreign_keys[0])
            .unwrap();
    let index = find_cascading_idx(child, &child.foreign_keys[0], &reference).unwrap();
    assert!(index.unique);
    let parent_key = encode_composite_key(&[i(1)]);
    let child_key = encode_composite_key(&[i(10)]);
    let mut wtx = db.begin_write().unwrap();

    // A UNIQUE FK index stores the child's primary key as its value. Only
    // this parent's matching value may consume the exact allowance.
    let budget = citadel_txn::ReadBudget::new(child_key.len(), child_key.len());
    wtx.set_read_budget(Some(budget.clone()));
    let mut hits = FkChildHits::default();
    scan_fk_index_keys(&mut wtx, child, index, &reference, &parent_key, &mut hits).unwrap();
    let entries = hits.entries().collect::<Vec<_>>();
    assert_eq!(entries, vec![(parent_key.as_slice(), child_key.as_slice())]);
    assert_eq!(budget.remaining(), 0);

    // A matching value remains subject to the budget.
    wtx.set_read_budget(Some(citadel_txn::ReadBudget::new(
        child_key.len(),
        child_key.len() - 1,
    )));
    assert!(matches!(
        scan_fk_index_keys(
            &mut wtx,
            child,
            index,
            &reference,
            &parent_key,
            &mut FkChildHits::default()
        ),
        Err(SqlError::Storage(
            citadel_core::Error::ReadBudgetExceeded { .. }
        ))
    ));

    // An absent prefix before both entries must spend nothing.
    wtx.set_read_budget(Some(citadel_txn::ReadBudget::new(0, 0)));
    let mut hits = FkChildHits::default();
    scan_fk_index_keys(
        &mut wtx,
        child,
        index,
        &reference,
        &encode_composite_key(&[i(0)]),
        &mut hits,
    )
    .unwrap();
    assert!(hits.is_empty());
}
