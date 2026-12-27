use super::*;
use crate::types::Collation;

fn roundtrip(input: &str) {
    let v: serde_json::Value = serde_json::from_str(input).unwrap();
    let mut buf = Vec::new();
    encode_canonical(&v, &mut buf).unwrap();
    let back = decode_to_serde(&buf).unwrap();
    let canonical = serde_json::to_string(&v).unwrap();
    let decoded = serde_json::to_string(&back).unwrap();
    assert_eq!(reorder(&canonical), reorder(&decoded), "input: {input}");
}

fn reorder(s: &str) -> String {
    let v: serde_json::Value = serde_json::from_str(s).unwrap();
    serde_json::to_string(&canonicalize(v)).unwrap()
}

fn canonicalize(v: serde_json::Value) -> serde_json::Value {
    match v {
        serde_json::Value::Object(m) => {
            let mut sorted: Vec<(String, serde_json::Value)> = m.into_iter().collect();
            sorted.sort_by(|a, b| a.0.cmp(&b.0));
            let map: serde_json::Map<String, serde_json::Value> = sorted
                .into_iter()
                .map(|(k, v)| (k, canonicalize(v)))
                .collect();
            serde_json::Value::Object(map)
        }
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.into_iter().map(canonicalize).collect())
        }
        other => other,
    }
}

#[test]
fn null_true_false() {
    roundtrip("null");
    roundtrip("true");
    roundtrip("false");
}

#[test]
fn integers() {
    roundtrip("0");
    roundtrip("42");
    roundtrip("-100");
    roundtrip("9223372036854775807");
    roundtrip("-9223372036854775808");
}

#[test]
fn strings() {
    roundtrip(r#""hello""#);
    roundtrip(r#""""#);
    roundtrip(r#""with \"quotes\" and \\ slash""#);
}

#[test]
fn arrays() {
    roundtrip("[]");
    roundtrip("[1, 2, 3]");
    roundtrip(r#"[null, true, false, "x", 1, 2.5]"#);
}

#[test]
fn objects() {
    roundtrip(r#"{}"#);
    roundtrip(r#"{"a": 1, "b": 2}"#);
    roundtrip(r#"{"z": [1, 2, {"x": "y"}], "a": null}"#);
}

#[test]
fn nested() {
    roundtrip(r#"{"a": {"b": {"c": [1, [2, [3, [4]]]]}}}"#);
}

#[test]
fn canonical_key_sort() {
    let v: serde_json::Value = serde_json::from_str(r#"{"z": 1, "a": 2, "m": 3}"#).unwrap();
    let mut buf1 = Vec::new();
    encode_canonical(&v, &mut buf1).unwrap();
    let v2: serde_json::Value = serde_json::from_str(r#"{"m": 3, "a": 2, "z": 1}"#).unwrap();
    let mut buf2 = Vec::new();
    encode_canonical(&v2, &mut buf2).unwrap();
    assert_eq!(buf1, buf2);
}

#[test]
fn large_string() {
    let big = "x".repeat(300);
    roundtrip(&format!(r#""{big}""#));
}

#[test]
fn very_large_string() {
    let big = "y".repeat(70_000);
    roundtrip(&format!(r#""{big}""#));
}

#[test]
fn extract_gin_entries_object_basic() {
    let v = text_to_jsonb(r#"{"role":"admin","city":"NYC"}"#).unwrap();
    let entries = extract_gin_entries(&v, crate::types::GinOpsClass::JsonbOps).unwrap();
    let has_key_entry = entries.iter().any(|e| e.starts_with(&[0x01]));
    let has_pair_entry = entries.iter().any(|e| e.starts_with(&[0x02]));
    assert!(has_key_entry, "expected at least one key entry");
    assert!(has_pair_entry, "expected at least one pair entry");
}

#[test]
fn extract_gin_entries_null_is_empty() {
    let entries = extract_gin_entries(&Value::Null, crate::types::GinOpsClass::JsonbOps).unwrap();
    assert!(entries.is_empty());
}

#[test]
fn jsonb_contains_bytes_top_pair_match() {
    let big = text_to_jsonb(r#"{"role":"admin","city":"NYC"}"#).unwrap();
    let probe = text_to_jsonb(r#"{"role":"admin"}"#).unwrap();
    let big_b = match &big {
        Value::Jsonb(b) => b.clone(),
        _ => panic!(),
    };
    let probe_b = match &probe {
        Value::Jsonb(b) => b.clone(),
        _ => panic!(),
    };
    assert!(jsonb_contains_bytes(&big_b, &probe_b).unwrap());
}

#[test]
fn jsonb_contains_bytes_missing_key_returns_false() {
    let big = text_to_jsonb(r#"{"role":"admin"}"#).unwrap();
    let probe = text_to_jsonb(r#"{"role":"member"}"#).unwrap();
    let big_b = match &big {
        Value::Jsonb(b) => b.clone(),
        _ => panic!(),
    };
    let probe_b = match &probe {
        Value::Jsonb(b) => b.clone(),
        _ => panic!(),
    };
    assert!(!jsonb_contains_bytes(&big_b, &probe_b).unwrap());
}

#[test]
fn containment_preserves_container_structure_on_all_paths() {
    let cases = [
        ("[1,2,3]", "[3,1,1]", true),
        ("[1,2,3]", "[]", true),
        ("[]", "[1]", false),
        ("[[1,2]]", "[1]", false),
        ("[1,2,[1,3]]", "[1,3]", false),
        ("[1,2,[1,3]]", "[[1,3]]", true),
        ("[[1,2]]", "[[2]]", true),
        ("[[[1]]]", "[[1]]", false),
        ("[[1]]", "[[[1]]]", false),
        ("[[1]]", "[[]]", true),
        ("[1]", "[[]]", false),
        (r#"[{"a":1}]"#, r#"{"a":1}"#, false),
        (r#"[{"a":1,"b":2}]"#, r#"{"a":1}"#, false),
        (r#"[{"a":1,"b":2}]"#, r#"[{"a":1}]"#, true),
        (r#"[{"a":1},{"b":2}]"#, r#"[{"a":1,"b":2}]"#, false),
        (r#"[[{"a":1}]]"#, r#"[{"a":1}]"#, false),
        (r#"[{"a":1}]"#, r#"[[{"a":1}]]"#, false),
        (r#"[{"a":1}]"#, "{}", false),
        (r#"[{"a":1}]"#, "[{}]", true),
        (r#"{"a":1}"#, "{}", true),
        (r#"{"a":1}"#, "[]", false),
        (r#"{"a":[1,2]}"#, r#"{"a":1}"#, false),
        (r#"{"a":[1,2]}"#, r#"{"a":[1]}"#, true),
        (r#"{"a":[{"b":1}]}"#, r#"{"a":{"b":1}}"#, false),
        (r#"{"a":[{"b":1}]}"#, r#"{"a":[{"b":1}]}"#, true),
        (r#"{"foo":{"bar":"baz"}}"#, r#"{"bar":"baz"}"#, false),
        (r#"{"foo":{"bar":"baz"}}"#, r#"{"foo":{}}"#, true),
        (r#"["foo","bar"]"#, r#""bar""#, true),
        (r#""bar""#, r#"["bar"]"#, false),
        (r#"[["bar"]]"#, r#""bar""#, false),
        ("[1,2]", "1", true),
        ("[[1,2]]", "1", false),
        ("[true,false]", "true", true),
        ("[[true]]", "true", false),
        ("[null]", "null", true),
        ("[[null]]", "null", false),
        ("null", "null", true),
        ("1", "1", true),
        ("1.5", "1.5", true),
        ("1", r#""1""#, false),
    ];
    let token = CancelToken::new();
    let mut failures = Vec::new();
    for (left, right, expected) in cases {
        let left_json = Value::Json(left.into());
        let right_json = Value::Json(right.into());
        let left_jsonb = text_to_jsonb(left).unwrap();
        let right_jsonb = text_to_jsonb(right).unwrap();
        for (lhs, rhs) in [
            (&left_json, &right_json),
            (&left_jsonb, &right_jsonb),
            (&left_json, &right_jsonb),
            (&left_jsonb, &right_json),
        ] {
            for cancel in [None, Some(&token)] {
                let actual = op_contains_with_cancel(lhs, rhs, cancel).unwrap();
                if actual != Value::Boolean(expected) {
                    failures.push(format!(
                        "{left} @> {right}: expected {expected}, got {actual:?} \
                         (lhs_jsonb={}, rhs_jsonb={}, cancel={})",
                        matches!(lhs, Value::Jsonb(_)),
                        matches!(rhs, Value::Jsonb(_)),
                        cancel.is_some(),
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert!(!token.is_cancelled());
}

#[test]
fn containment_array_scan_remains_cancellable() {
    let left = serde_json::json!(vec!["a"; 1024]);
    let right = serde_json::json!("missing");
    let mut left_bytes = Vec::new();
    let mut right_bytes = Vec::new();
    encode_canonical(&left, &mut left_bytes).unwrap();
    encode_canonical(&right, &mut right_bytes).unwrap();
    for encoded in [false, true] {
        let token = CancelToken::new();
        let _guard = cancel_json_after(token.clone(), 32);
        let result = if encoded {
            jsonb_contains_bytes_with_cancel(&left_bytes, &right_bytes, Some(&token))
        } else {
            run_json_work(Some(&token), |work| {
                json_contains_with_work(&left, &right, work)
            })
        };
        assert_interrupted(result);
        assert!(token.is_cancelled());
    }
}

#[test]
fn bytes_that_hold_no_document_have_a_place_in_the_order_too() {
    let document = |text: &str| {
        let mut bytes = Vec::new();
        encode_canonical(&serde_json::from_str(text).unwrap(), &mut bytes).unwrap();
        bytes
    };
    let mut one_cut = document("1");
    one_cut.pop();
    let in_order = [
        document("null"),
        document(r#""a""#),
        document("1"),
        document("1.0"),
        document("true"),
        document("[1]"),
        // An array of one element that has no type.
        vec![0x61, 0xF0],
        document(r#"{"a":1}"#),
        vec![],
        one_cut,
        vec![0xF0],
    ];
    for (i, left) in in_order.iter().enumerate() {
        for (j, right) in in_order.iter().enumerate() {
            let order = compare_documents(left, right);
            assert_eq!(order, i.cmp(&j), "{left:?} and {right:?}");
        }
    }
}

#[test]
fn find_object_key_streaming_returns_slice() {
    let v = text_to_jsonb(r#"{"role":"admin","name":"alice"}"#).unwrap();
    let bytes = match &v {
        Value::Jsonb(b) => b.clone(),
        _ => panic!(),
    };
    let slice = find_object_key(&bytes, "role").unwrap().unwrap();
    let (ty, _, _) = read_header(slice).unwrap();
    assert_eq!(ty, JsonbType::String);
}

#[test]
fn find_object_key_missing_returns_none() {
    let v = text_to_jsonb(r#"{"role":"admin"}"#).unwrap();
    let bytes = match &v {
        Value::Jsonb(b) => b.clone(),
        _ => panic!(),
    };
    assert!(find_object_key(&bytes, "missing").unwrap().is_none());
}

#[test]
fn parse_dollar_path_basic() {
    let segs = parse_dollar_path("$.foo.bar").unwrap();
    assert_eq!(segs.len(), 2);
    assert!(matches!(segs[0], PathSeg::Key(_)));
    assert!(matches!(segs[1], PathSeg::Key(_)));
}

#[test]
fn parse_dollar_path_array_index() {
    let segs = parse_dollar_path("$.items[3]").unwrap();
    assert_eq!(segs.len(), 2);
    assert!(matches!(segs[0], PathSeg::Key(_)));
    assert!(matches!(segs[1], PathSeg::Index(3)));
}

#[test]
fn parse_dollar_path_wildcard() {
    let segs = parse_dollar_path("$[*]").unwrap();
    assert_eq!(segs.len(), 1);
    assert!(matches!(segs[0], PathSeg::Wildcard));
}

fn assert_interrupted<T>(result: Result<T>) {
    assert!(
        matches!(
            result,
            Err(SqlError::Storage(citadel_core::Error::Interrupted))
        ),
        "expected an interrupted error"
    );
}

fn json_text(value: serde_json::Value) -> Value {
    Value::Json(serde_json::to_string(&value).unwrap().into())
}

#[test]
fn gin_extraction_can_cancel_after_traversal_starts() {
    let object = (0..512)
        .map(|i| (format!("key_{i}"), serde_json::Value::from(i)))
        .collect();
    let value = json_text(serde_json::Value::Object(object));
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 32);

    assert!(!token.is_cancelled());
    assert_interrupted(extract_gin_entries_with_cancel(
        &value,
        crate::types::GinOpsClass::JsonbOps,
        Some(&token),
    ));
    assert!(token.is_cancelled());
}

#[test]
fn gin_extraction_can_cancel_inside_one_large_scalar_copy() {
    let value = serde_json::Value::Array(vec![serde_json::Value::String("x".repeat(128 * 1024))]);
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 4);
    let mut work = JsonWork::new(Some(&token)).unwrap();
    let mut entries = Vec::new();

    assert!(!token.is_cancelled());
    assert_interrupted(extract_jsonb_ops_walk(&value, &mut entries, &mut work));
    assert!(token.is_cancelled());
}

#[test]
fn jsonb_decode_can_cancel_after_value_traversal_starts() {
    let value = json_text(serde_json::Value::Array(
        (0..512).map(serde_json::Value::from).collect(),
    ));
    let Value::Json(text) = value else {
        unreachable!();
    };
    let jsonb = text_to_jsonb(&text).unwrap();
    let Value::Jsonb(bytes) = jsonb else {
        unreachable!();
    };
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 32);

    assert!(!token.is_cancelled());
    assert_interrupted(decode_to_serde_with_cancel(&bytes, Some(&token)));
    assert!(token.is_cancelled());
}

#[test]
fn json_text_parse_can_cancel_after_bytes_are_consumed() {
    let value = Value::Json(
        serde_json::to_string(&(0..100_000).collect::<Vec<i64>>())
            .unwrap()
            .into(),
    );
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 4);

    assert!(!token.is_cancelled());
    assert_interrupted(value_to_serde_with_cancel(&value, Some(&token)));
    assert!(token.is_cancelled());
}

#[test]
fn json_table_can_cancel_during_row_materialization() {
    let source = json_text(serde_json::Value::Array(
        (0..512).map(serde_json::Value::from).collect(),
    ));
    let spec = crate::parser::JsonTableSpec {
        source: crate::parser::Expr::Literal(Value::Null),
        root_path: "$[*]".into(),
        columns: vec![crate::parser::JsonTableCol::Named {
            name: "value".into(),
            ty: crate::types::DataType::Integer,
            path: "$".into(),
            exists: false,
        }],
    };
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 32);

    assert!(!token.is_cancelled());
    assert_interrupted(materialize_json_table_with_cancel(
        &source,
        &spec,
        Some(&token),
    ));
    assert!(token.is_cancelled());
}

#[test]
fn json_srf_can_cancel_during_row_materialization() {
    let source = json_text(serde_json::Value::Array(
        (0..512).map(serde_json::Value::from).collect(),
    ));
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 32);

    assert!(!token.is_cancelled());
    assert_interrupted(dispatch_srf_with_cancel(
        "json_array_elements",
        &[source],
        Some(&token),
    ));
    assert!(token.is_cancelled());
}

#[test]
fn json_srf_can_cancel_inside_one_large_output_value() {
    let source =
        text_to_jsonb(&serde_json::to_string(&vec!["x".repeat(128 * 1024)]).unwrap()).unwrap();
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 24);

    assert!(!token.is_cancelled());
    assert_interrupted(dispatch_srf_with_cancel(
        "jsonb_array_elements",
        &[source],
        Some(&token),
    ));
    assert!(token.is_cancelled());
}

#[test]
fn populate_record_can_cancel_between_columns() {
    let object: serde_json::Map<String, serde_json::Value> = (0..64)
        .map(|i| (format!("col_{i}"), serde_json::Value::from(i)))
        .collect();
    let columns: Vec<crate::types::ColumnDef> = (0..64)
        .map(|i| crate::types::ColumnDef {
            name: format!("col_{i}"),
            data_type: crate::types::DataType::Integer,
            nullable: true,
            position: i,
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
        .collect();
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 8);

    assert!(!token.is_cancelled());
    assert_interrupted(populate_record_row_with_cancel(
        &object,
        &columns,
        Some(&token),
    ));
    assert!(token.is_cancelled());
}

#[test]
fn untripped_token_preserves_json_binary_operator_results() {
    let token = CancelToken::new();
    let json = Value::Json(r#"{"a":[1,2,3],"flag":true,"name":"citadel"}"#.into());
    let jsonb = text_to_jsonb(r#"{"a":[1,2,3],"flag":true,"name":"citadel"}"#).unwrap();
    let probe = text_to_jsonb(r#"{"flag":true}"#).unwrap();
    let key = Value::Text("name".into());
    let path = Value::Text("{a,1}".into());
    let keys = Value::Json(r#"["missing","flag"]"#.into());
    let all_keys = Value::Json(r#"["name","flag"]"#.into());
    let json_path = Value::Text("$.flag".into());

    assert_eq!(
        op_get(&jsonb, &key).unwrap(),
        op_get_with_cancel(&jsonb, &key, Some(&token)).unwrap()
    );
    assert_eq!(
        op_get_text(&jsonb, &key).unwrap(),
        op_get_text_with_cancel(&jsonb, &key, Some(&token)).unwrap()
    );
    assert_eq!(
        op_path(&json, &path).unwrap(),
        op_path_with_cancel(&json, &path, Some(&token)).unwrap()
    );
    assert_eq!(
        op_path_text(&jsonb, &path).unwrap(),
        op_path_text_with_cancel(&jsonb, &path, Some(&token)).unwrap()
    );
    assert_eq!(
        op_contains(&jsonb, &probe).unwrap(),
        op_contains_with_cancel(&jsonb, &probe, Some(&token)).unwrap()
    );
    assert_eq!(
        op_contained_by(&probe, &jsonb).unwrap(),
        op_contains(&jsonb, &probe).unwrap()
    );
    assert_eq!(
        op_has_key(&json, &key).unwrap(),
        op_has_key_with_cancel(&json, &key, Some(&token)).unwrap()
    );
    assert_eq!(
        op_has_any_key(&json, &keys).unwrap(),
        op_has_any_key_with_cancel(&json, &keys, Some(&token)).unwrap()
    );
    assert_eq!(
        op_has_all_keys(&json, &all_keys).unwrap(),
        op_has_all_keys_with_cancel(&json, &all_keys, Some(&token)).unwrap()
    );
    assert_eq!(
        op_delete_path(&jsonb, &path).unwrap(),
        op_delete_path_with_cancel(&jsonb, &path, Some(&token)).unwrap()
    );
    assert_eq!(
        op_delete_one(&json, &key).unwrap(),
        op_delete_one_with_cancel(&json, &key, Some(&token)).unwrap()
    );
    assert_eq!(
        op_concat(&json, &probe).unwrap(),
        op_concat_with_cancel(&json, &probe, Some(&token)).unwrap()
    );
    assert_eq!(
        op_path_exists(&json, &json_path).unwrap(),
        op_path_exists_with_cancel(&json, &json_path, Some(&token)).unwrap()
    );
    assert_eq!(
        op_path_match(&json, &json_path).unwrap(),
        op_path_match_with_cancel(&json, &json_path, Some(&token)).unwrap()
    );
    assert!(!token.is_cancelled());
}

#[test]
fn jsonb_get_text_can_cancel_inside_one_large_output_copy() {
    let source = text_to_jsonb(
        &serde_json::to_string(&serde_json::json!({ "payload": "x".repeat(256 * 1024) })).unwrap(),
    )
    .unwrap();
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 8);

    assert_interrupted(op_get_text_with_cancel(
        &source,
        &Value::Text("payload".into()),
        Some(&token),
    ));
    assert!(token.is_cancelled());
}

#[test]
fn evaluator_threads_cancellation_into_json_binary_operators() {
    let left =
        text_to_jsonb(&serde_json::to_string(&(0..2_048).collect::<Vec<i64>>()).unwrap()).unwrap();
    let right =
        text_to_jsonb(&serde_json::to_string(&(1_024..2_048).collect::<Vec<i64>>()).unwrap())
            .unwrap();
    let expression = crate::parser::Expr::BinaryOp {
        left: Box::new(crate::parser::Expr::Literal(left)),
        op: crate::parser::BinOp::JsonContains,
        right: Box::new(crate::parser::Expr::Literal(right)),
    };
    let columns = crate::eval::ColumnMap::new(&[]);
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 64);

    assert_interrupted(crate::eval::eval_expr(
        &expression,
        &crate::eval::EvalCtx::new(&columns, &[]).with_cancel(Some(&token)),
    ));
    assert!(token.is_cancelled());
}

#[test]
fn untripped_token_preserves_json_cast_results_and_errors() {
    use crate::parser::Expr;
    use crate::types::DataType;

    let columns = crate::eval::ColumnMap::new(&[]);
    let token = CancelToken::new();
    let evaluate = |value: Value, target| {
        let expression = Expr::Cast {
            expr: Box::new(Expr::Literal(value)),
            data_type: target,
        };
        let normal = crate::eval::eval_expr(&expression, &crate::eval::EvalCtx::new(&columns, &[]));
        let cancellable = crate::eval::eval_expr(
            &expression,
            &crate::eval::EvalCtx::new(&columns, &[]).with_cancel(Some(&token)),
        );
        (normal, cancellable)
    };

    let text = Value::Text(r#"{"items":[1,2,3]}"#.into());
    for target in [DataType::Json, DataType::Jsonb] {
        let (normal, cancellable) = evaluate(text.clone(), target);
        assert_eq!(normal.unwrap(), cancellable.unwrap());
    }
    let jsonb = text_to_jsonb(r#"{"items":[1,2,3]}"#).unwrap();
    for target in [DataType::Text, DataType::Json] {
        let (normal, cancellable) = evaluate(jsonb.clone(), target);
        assert_eq!(normal.unwrap(), cancellable.unwrap());
    }
    let (normal, cancellable) = evaluate(Value::Text("{".into()), DataType::Jsonb);
    assert_eq!(
        normal.unwrap_err().to_string(),
        cancellable.unwrap_err().to_string()
    );
    assert!(!token.is_cancelled());
}

#[test]
fn evaluator_can_cancel_inside_one_large_jsonb_cast() {
    let text = serde_json::to_string(&(0..100_000).collect::<Vec<i64>>()).unwrap();
    let expression = crate::parser::Expr::Cast {
        expr: Box::new(crate::parser::Expr::Literal(Value::Text(text.into()))),
        data_type: crate::types::DataType::Jsonb,
    };
    let columns = crate::eval::ColumnMap::new(&[]);
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 4);

    assert_interrupted(crate::eval::eval_expr(
        &expression,
        &crate::eval::EvalCtx::new(&columns, &[]).with_cancel(Some(&token)),
    ));
    assert!(token.is_cancelled());
}

#[test]
fn json_text_path_parsing_can_cancel_inside_one_large_segment() {
    let source = text_to_jsonb(r#"{"value":1}"#).unwrap();
    let path = Value::Text(format!("$.{}", "x".repeat(128 * 1024)).into());
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 16);

    assert_interrupted(op_path_with_cancel(&source, &path, Some(&token)));
    assert!(token.is_cancelled());
}

#[test]
fn json_aggregate_serialization_can_cancel_inside_one_large_value() {
    let values = vec![Value::Text("x".repeat(256 * 1024).into())];
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 16);

    assert_interrupted(agg_array_with_cancel(
        &values,
        crate::types::DataType::Jsonb,
        Some(&token),
    ));
    assert!(token.is_cancelled());
}

#[test]
fn untripped_token_preserves_json_aggregate_results() {
    let values = vec![Value::Integer(1), Value::Text("two".into())];
    let pairs = vec![
        (Value::Text("a".into()), Value::Integer(1)),
        (Value::Text("b".into()), Value::Text("two".into())),
    ];
    let token = CancelToken::new();

    assert_eq!(
        agg_array(&values, crate::types::DataType::Jsonb).unwrap(),
        agg_array_with_cancel(&values, crate::types::DataType::Jsonb, Some(&token)).unwrap()
    );
    assert_eq!(
        agg_object(&pairs, crate::types::DataType::Json).unwrap(),
        agg_object_with_cancel(&pairs, crate::types::DataType::Json, Some(&token)).unwrap()
    );
    assert!(!token.is_cancelled());
}

#[test]
fn evaluator_threads_cancellation_into_json_has_key_functions() {
    let object: serde_json::Map<String, serde_json::Value> = (0..1_024)
        .map(|index| (format!("key_{index:04}"), serde_json::Value::from(index)))
        .collect();
    let source = text_to_jsonb(&serde_json::to_string(&object).unwrap()).unwrap();
    let expression = crate::parser::Expr::Function {
        name: "JSONB_HAS_KEY".into(),
        args: vec![
            crate::parser::Expr::Literal(source),
            crate::parser::Expr::Literal(Value::Text("missing".into())),
        ],
        distinct: false,
        filter: None,
    };
    let columns = crate::eval::ColumnMap::new(&[]);
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 32);

    assert_interrupted(crate::eval::eval_expr(
        &expression,
        &crate::eval::EvalCtx::new(&columns, &[]).with_cancel(Some(&token)),
    ));
    assert!(token.is_cancelled());
}

fn assert_jsonb_public_header_error(bytes: &[u8], expected: &str) {
    type ReaderProbe = fn(&[u8]) -> Result<()>;
    let probes: [(&str, ReaderProbe); 4] = [
        ("header", |bytes| read_header(bytes).map(|_| ())),
        ("skip", |bytes| skip_value(bytes).map(|_| ())),
        ("scalar text", |bytes| read_scalar_text(bytes).map(|_| ())),
        ("full text", |bytes| decode_to_text(bytes).map(|_| ())),
    ];
    for (name, probe) in probes {
        let outcome = std::panic::catch_unwind(|| probe(bytes));
        assert!(outcome.is_ok(), "{name} panicked for header {bytes:?}");
        let error = outcome.unwrap().unwrap_err();
        assert!(
            matches!(error, SqlError::InvalidValue(message) if message == expected),
            "{name} returned the wrong error for {bytes:?}"
        );
    }
}

#[test]
fn jsonb_u64_payload_lengths_cannot_wrap_public_reader_bounds() {
    for kind in [JsonbType::String, JsonbType::Array, JsonbType::Object] {
        for declared in [u64::MAX, u64::MAX - 8, u64::MAX - 9, 1_u64 << 32] {
            let mut bytes = vec![header_byte(kind, SIZE_CLASS_U64)];
            bytes.extend_from_slice(&declared.to_le_bytes());
            assert_jsonb_public_header_error(&bytes, "JSONB payload truncated");
        }
    }
}

#[test]
fn jsonb_u64_payload_length_cannot_truncate_to_valid_32_bit_value() {
    // On 32-bit targets the old cast turns this into three and accepts it.
    // On 64-bit targets it is a normal oversized-payload rejection control.
    let mut bytes = vec![header_byte(JsonbType::String, SIZE_CLASS_U64)];
    bytes.extend_from_slice(&((1_u64 << 32) + 3).to_le_bytes());
    bytes.extend_from_slice(b"abc");
    assert_jsonb_public_header_error(&bytes, "JSONB payload truncated");
}

#[test]
fn jsonb_all_length_widths_preserve_exact_bounds_and_truncation_errors() {
    let headers = [
        vec![header_byte(JsonbType::String, 3)],
        vec![header_byte(JsonbType::String, SIZE_CLASS_U8), 3],
        vec![header_byte(JsonbType::String, SIZE_CLASS_U16), 3, 0],
        vec![header_byte(JsonbType::String, SIZE_CLASS_U32), 3, 0, 0, 0],
        vec![
            header_byte(JsonbType::String, SIZE_CLASS_U64),
            3,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
        ],
    ];
    for header in headers {
        let mut bytes = header.clone();
        bytes.extend_from_slice("雪".as_bytes());
        assert_eq!(
            read_header(&bytes).unwrap(),
            (JsonbType::String, header.len(), 3)
        );
        assert_eq!(skip_value(&bytes).unwrap(), bytes.len());
        assert_eq!(read_scalar_text(&bytes).unwrap().as_deref(), Some("雪"));
        assert_eq!(decode_to_text(&bytes).unwrap(), "\"雪\"");
        for length in 0..bytes.len() {
            let expected = if length == 0 {
                "empty JSONB"
            } else if length < header.len() {
                "truncated JSONB header"
            } else {
                "JSONB payload truncated"
            };
            assert_jsonb_public_header_error(&bytes[..length], expected);
        }
        let first_end = bytes.len();
        bytes.push(0xff);
        assert_eq!(skip_value(&bytes).unwrap(), first_end);
        assert_eq!(read_scalar_text(&bytes).unwrap().as_deref(), Some("雪"));
    }
}

#[test]
fn jsonb_fixed_payloads_ignore_declared_length_before_host_width_conversion() {
    for (kind, payload, text) in [
        (JsonbType::Null, Vec::new(), None),
        (JsonbType::True, Vec::new(), Some("true")),
        (JsonbType::False, Vec::new(), Some("false")),
        (
            JsonbType::Integer,
            42_i64.to_le_bytes().to_vec(),
            Some("42"),
        ),
        (JsonbType::Real, 2.5_f64.to_le_bytes().to_vec(), Some("2.5")),
    ] {
        // This noncanonical length field was always ignored for fixed types.
        // Rejecting it before the override would change valid public behavior.
        let mut bytes = vec![header_byte(kind, SIZE_CLASS_U64)];
        bytes.extend_from_slice(&u64::MAX.to_le_bytes());
        bytes.extend_from_slice(&payload);
        assert_eq!(read_header(&bytes).unwrap(), (kind, 9, payload.len()));
        assert_eq!(skip_value(&bytes).unwrap(), bytes.len());
        assert_eq!(read_scalar_text(&bytes).unwrap().as_deref(), text);
    }
}

#[test]
fn scalar_text_borrows_decoded_string_payloads_and_keeps_owned_public_results() {
    for text in [
        String::new(),
        "user_99999".to_owned(),
        "quotes \" slash \\ newline\n café 東京 😀".to_owned(),
        "large 雪".repeat(4096),
    ] {
        // Encoding stores the already-unescaped string. Borrow exactly those
        // UTF-8 bytes, including long strings; never borrow a temporary render.
        let json_text = serde_json::to_string(&text).unwrap();
        let Value::Jsonb(bytes) = text_to_jsonb(&json_text).unwrap() else {
            panic!("expected JSONB");
        };
        let (_, start, length) = read_header(&bytes).unwrap();
        let borrowed = read_scalar_text_cow(&bytes).unwrap().unwrap();
        let Cow::Borrowed(value) = borrowed else {
            panic!("string payload was copied");
        };
        assert_eq!(value, text);
        assert_eq!(value.as_ptr(), bytes[start..start + length].as_ptr());
        let owned = read_scalar_text(&bytes).unwrap().unwrap();
        drop(bytes);
        assert_eq!(owned, text);
    }

    let Value::Jsonb(bytes) = text_to_jsonb(r#""\u96ea\n\"\\\ud83d\ude00""#).unwrap() else {
        panic!("expected JSONB");
    };
    assert_eq!(
        read_scalar_text_cow(&bytes).unwrap().as_deref(),
        Some("雪\n\"\\😀")
    );
}

#[test]
fn scalar_text_borrowed_and_owned_branches_preserve_every_json_representation() {
    for (input, expected, borrowed) in [
        ("null", None, false),
        ("true", Some("true"), true),
        ("false", Some("false"), true),
        ("-9223372036854775808", Some("-9223372036854775808"), false),
        ("9223372036854775807", Some("9223372036854775807"), false),
        ("2.5", Some("2.5"), false),
        ("-0.0", Some("-0.0"), false),
        (
            r#"[true,null,"line\n雪",2.5]"#,
            Some(r#"[true,null,"line\n雪",2.5]"#),
            false,
        ),
        (
            r#"{"z":2,"a":"quoted\""}"#,
            Some(r#"{"a":"quoted\"","z":2}"#),
            false,
        ),
    ] {
        let Value::Jsonb(bytes) = text_to_jsonb(input).unwrap() else {
            panic!("expected JSONB");
        };
        let output = read_scalar_text_cow(&bytes).unwrap();
        assert_eq!(output.as_deref(), expected, "{input}");
        if let Some(output) = &output {
            assert_eq!(matches!(output, Cow::Borrowed(_)), borrowed, "{input}");
        }
        assert_eq!(
            read_scalar_text(&bytes).unwrap().as_deref(),
            expected,
            "{input}"
        );
        let token = CancelToken::new();
        let with_token = run_json_work(Some(&token), |work| {
            read_scalar_text_with_work(&bytes, work)
        })
        .unwrap();
        assert_eq!(with_token.as_deref(), expected, "{input}");
    }
}

#[test]
fn scalar_text_shared_decoder_preserves_malformed_errors_and_trailing_scalar_behavior() {
    let mut nonfinite = vec![header_byte(JsonbType::Real, 0)];
    nonfinite.extend_from_slice(&f64::INFINITY.to_le_bytes());
    for (bytes, expected) in [
        (Vec::new(), "empty JSONB"),
        (vec![0xf0], "invalid JSONB type tag"),
        (
            vec![header_byte(JsonbType::String, SIZE_CLASS_U16), 1],
            "truncated JSONB header",
        ),
        (
            vec![header_byte(JsonbType::String, 2), b'a'],
            "JSONB payload truncated",
        ),
        (
            vec![header_byte(JsonbType::String, 1), 0xff],
            "JSONB string not UTF-8",
        ),
        (
            vec![header_byte(JsonbType::Integer, 0), 0],
            "JSONB payload truncated",
        ),
        (nonfinite, "non-finite JSONB number"),
        (
            vec![header_byte(JsonbType::Array, 1), 0xf0],
            "invalid JSONB type tag",
        ),
    ] {
        for error in [
            read_scalar_text_cow(&bytes).unwrap_err(),
            read_scalar_text(&bytes).unwrap_err(),
        ] {
            assert!(matches!(error, SqlError::InvalidValue(message) if message == expected));
        }
    }
    // Existing scalar readers accept trailing bytes beyond the first payload;
    // this optimization must not silently strengthen that public contract.
    let bytes = [header_byte(JsonbType::String, 1), b'x', 0xff];
    assert_eq!(read_scalar_text_cow(&bytes).unwrap().as_deref(), Some("x"));
    assert_eq!(read_scalar_text(&bytes).unwrap().as_deref(), Some("x"));
}

#[test]
fn document_keys_render_the_binary_number_and_object_order() {
    for text in [
        "-0",
        "0",
        "-0.0",
        "0.0",
        "1.0",
        "1.00",
        "12e-2",
        "1.0000000000000002",
        "9223372036854775807",
        "9223372036854775808",
        "18446744073709551615",
        r#"{"z":1, "a":[{"y":0,"x":1.0},null,"α"]}"#,
        r#"{"a":2,"a":1}"#,
        r#""\u03b1""#,
    ] {
        let binary = text_to_jsonb(text).unwrap();
        let expected = document_key(&binary).unwrap();
        for value in [Value::Json(text.into()), Value::Text(text.into())] {
            assert_eq!(document_key(&value).unwrap(), expected, "{text}");
        }
    }
    let escaped = r#""\u0000""#;
    let held = Value::Json(escaped.into());
    assert_eq!(document_key(&held), Some(held));
    assert!(document_key(&Value::Text(escaped.into())).is_none());
}

#[test]
fn document_member_names_never_select_a_numeric_type() {
    let cancel = CancelToken::new();
    let key = "$serde_json::private::Number";
    for (text, canonical) in [
        (
            r#"{"$serde_json::private::Number":"1"}"#,
            r#"{"$serde_json::private::Number":"1"}"#,
        ),
        (
            r#"{"\u0024serde_json::private::Number":true}"#,
            r#"{"$serde_json::private::Number":true}"#,
        ),
        (
            r#"{"$serde_json::private::Number":"abc","z":3}"#,
            r#"{"$serde_json::private::Number":"abc","z":3}"#,
        ),
        (
            r#"{"$serde_json::private::RawValue":"null"}"#,
            r#"{"$serde_json::private::RawValue":"null"}"#,
        ),
        (
            r#"[{"$serde_json::private::Number":"1.0"}]"#,
            r#"[{"$serde_json::private::Number":"1.0"}]"#,
        ),
        (
            r#"{"a":{"$serde_json::private::Number":1}}"#,
            r#"{"a":{"$serde_json::private::Number":1}}"#,
        ),
        (
            r#"{"$serde_json::private::Number":1,"$serde_json::private::Number":2}"#,
            r#"{"$serde_json::private::Number":2}"#,
        ),
    ] {
        validate_text(text).unwrap();
        validate_text_with_cancel(text, Some(&cancel)).unwrap();
        let doc = text_to_jsonb(text).unwrap();
        assert_eq!(doc, text_to_jsonb_with_cancel(text, Some(&cancel)).unwrap());
        let Value::Jsonb(bytes) = &doc else {
            panic!("expected JSONB")
        };
        assert_eq!(decode_to_text(bytes).unwrap(), canonical);
    }
    let json = Value::Json(format!(r#"{{"{key}":"1"}}"#).into());
    assert_eq!(
        op_get(&json, &Value::Text(key.into())).unwrap(),
        Value::Json(r#""1""#.into())
    );
    assert!(compare_texts(&format!(r#"{{"{key}":"1"}}"#), "1").is_gt());
}

#[test]
fn document_numbers_keep_precision_and_invalid_json_still_fails() {
    let cancel = CancelToken::new();
    let text = "[null,true,false,-2,1,1.0,0.10652952532030622,9223372036854775808,1.25e+20]";
    let doc = Value::Json(text.into());
    let value = value_to_serde(&doc).unwrap();
    assert_eq!(
        value,
        serde_json::from_str::<serde_json::Value>(text).unwrap()
    );
    let bytes = text_to_jsonb(text).unwrap();
    assert_eq!(
        bytes,
        text_to_jsonb_with_cancel(text, Some(&cancel)).unwrap()
    );
    let Value::Jsonb(payload) = &bytes else {
        panic!("expected JSONB")
    };
    assert_eq!(
        text_to_jsonb(&decode_to_text(payload).unwrap()).unwrap(),
        bytes
    );
    for invalid in [
        "1 2",
        "01",
        "1.e5",
        "[0,]",
        r#"{"\ud800":1}"#,
        r#"{"$serde_json::private::Number":1,}"#,
    ] {
        assert!(validate_text(invalid).is_err(), "{invalid}");
        assert!(
            validate_text_with_cancel(invalid, Some(&cancel)).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn typed_json_parameters_allow_cancellation_during_binary_validation() {
    let value = text_to_jsonb(&format!("[{}0]", "0,".repeat(4096))).unwrap();
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 32);
    assert_interrupted(validate_parameters(
        std::slice::from_ref(&value),
        Some(&token),
    ));
    assert!(token.is_cancelled());
    validate_parameters(&[value], None).unwrap();
}

#[test]
fn typed_json_parameters_reject_excessive_binary_nesting() {
    let mut data = vec![0];
    for depth in 1..=128 {
        let mut outer = Vec::new();
        write_header_with_len(JsonbType::Array, data.len(), &mut outer);
        outer.extend_from_slice(&data);
        data = outer;
        if depth >= 127 {
            let result = validate_parameters(&[Value::Jsonb(data.clone().into())], None);
            assert_eq!(result.is_ok(), depth == 127);
        }
    }
}

#[test]
fn json_validation_checks_every_key_and_value() {
    let token = CancelToken::new();
    let check = |text: &str, valid: bool| {
        assert_eq!(parse_text(text).is_ok(), valid, "{text}");
        for result in [
            validate_text(text),
            validate_text_with_cancel(text, Some(&token)),
        ] {
            if valid {
                result.unwrap();
            } else {
                assert!(matches!(result, Err(SqlError::InvalidValue(_))), "{text}");
            }
        }
    };
    for text in [
        r#"{"\ud800\udc00":["\udbff\udfff", true, null, -42]}"#,
        r#"{"$serde_json::private::Number":[1.0,0,1e400]}"#,
        r#"{"a":"\u0000","a":1}"#,
    ] {
        check(text, true);
    }
    for text in [
        r#"{"a":1,"\ud800":2}"#,
        r#"["\udc00"]"#,
        r#"{"a":"\ud800","a":1}"#,
        r#"["\u0000", bad]"#,
        "[1e400,]",
        "1e400 null",
    ] {
        check(text, false);
    }
    for depth in [127, 128] {
        let nested = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
        check(&nested, depth == 127);
    }
}

#[test]
fn json_validation_can_stop_inside_a_string_and_retry() {
    let text = format!(r#""{}""#, "x".repeat(4 * JSON_READ_CHUNK));
    let token = CancelToken::new();
    let _guard = cancel_json_after(token.clone(), 3);
    assert_interrupted(validate_text_with_cancel(&text, Some(&token)));
    assert!(token.is_cancelled());
    validate_text_with_cancel(&text, Some(&CancelToken::new())).unwrap();
}

#[test]
fn document_key_components_match_the_binary_codec() {
    use crate::encoding::{encode_index_key_component, encode_key_value_into};
    use crate::types::KeyEncoding;

    let check = |input: &Value, expected: &Value| {
        let mut actual_key = crate::encoding::encode_key_value(&Value::Integer(17));
        let mut expected_key = actual_key.clone();
        encode_index_key_component(input, KeyEncoding::ByValue, &mut actual_key);
        encode_key_value_into(expected, &mut expected_key);
        assert_eq!(actual_key, expected_key, "{input:?}");
    };
    for text in [
        r#"{"b":2, "a":[-0,1.0,1e0,-0.0,9007199254740993,9223372036854775808]}"#,
        r#"{"a":"\u0000","a":1}"#,
        r#"{"a":1e400,"\u0061":1}"#,
        r#"{"\u0024serde_json::private::Number":"1"}"#,
        r#"["\ud83d\ude80","\n","\\","\""]"#,
    ] {
        let binary = text_to_jsonb(text).unwrap();
        let Value::Jsonb(bytes) = &binary else {
            panic!("expected JSONB")
        };
        let expected = Value::Json(decode_to_text(bytes).unwrap().into());
        check(&Value::Json(text.into()), &expected);
        check(&binary, &expected);
    }

    // A document outside the JSONB domain retains its original encoding.
    for text in [r#"{"x": "\u0000"}"#, r#"{"\u0000":1}"#, " 1e400 "] {
        let original = Value::Json(text.into());
        check(&original, &original);
    }
    let mut bytes = Vec::new();
    encode_canonical(&serde_json::Value::String("\0".into()), &mut bytes).unwrap();
    let original = Value::Jsonb(bytes.into());
    check(&original, &original);
}
