use super::*;
use crate::parser::Statement;
use crate::schema::SchemaManager;
use crate::types::cache_size::value_fits;
use crate::types::{Collation, ColumnDef, DataType, QueryResult, TableSchema};

fn parse_query(sql: &str) -> crate::parser::SelectQuery {
    match crate::parser::parse_sql(sql).unwrap() {
        Statement::Select(q) => *q,
        other => panic!("expected select, got {other:?}"),
    }
}

fn schema_with_t() -> SchemaManager {
    let mut s = SchemaManager::empty();
    let mut id = ColumnDef {
        name: "id".into(),
        data_type: DataType::Integer,
        nullable: false,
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
    };
    let mut v = id.clone();
    id.name = "id".into();
    v.name = "v".into();
    v.nullable = true;
    v.position = 1;
    s.register(TableSchema::new(
        "t".into(),
        vec![id, v],
        vec![0],
        vec![],
        vec![],
        vec![],
    ));
    s
}

fn cacheable(schema: &SchemaManager, sql: &str) -> bool {
    is_result_cacheable(schema, &parse_query(sql))
}

#[test]
fn cacheable_accepts_pure_reads() {
    let s = schema_with_t();
    assert!(cacheable(&s, "SELECT 1"));
    assert!(cacheable(&s, "SELECT SUM(v) FROM t"));
    assert!(cacheable(&s, "SELECT SUM(v) FILTER (WHERE v > 1) FROM t"));
    assert!(cacheable(
        &s,
        "SELECT v FROM t WHERE v > $1 ORDER BY v LIMIT 3"
    ));
    assert!(cacheable(
        &s,
        "WITH big AS (SELECT v FROM t WHERE v > 10) SELECT COUNT(*) FROM big"
    ));
    assert!(cacheable(&s, "SELECT DATE('2024-01-01')"));
    assert!(cacheable(&s, "SELECT v FROM t UNION SELECT v FROM t"));
}

#[test]
fn cacheable_refuses_volatile_and_unknown() {
    let s = schema_with_t();
    for sql in [
        "SELECT RANDOM()",
        "SELECT NOW()",
        "SELECT CLOCK_TIMESTAMP()",
        "SELECT DATE('now')",
        "SELECT DATE(v) FROM t",
        "SELECT v FROM missing_table",
        "SELECT v FROM t WHERE v > RANDOM()",
        "SELECT v FROM t WHERE v BETWEEN 1 AND RANDOM()",
        "SELECT v FROM t WHERE v = (SELECT RANDOM())",
        "SELECT v FROM t WHERE v IN (SELECT RANDOM())",
        "SELECT v FROM t WHERE v = ANY (SELECT RANDOM())",
        "SELECT v FROM t WHERE EXISTS (SELECT 1 FROM t WHERE v > RANDOM())",
        "SELECT v FROM t ORDER BY RANDOM()",
        "SELECT v FROM t LIMIT RANDOM()",
        "SELECT v FROM t UNION SELECT 1 LIMIT RANDOM()",
        "SELECT COUNT(*) FILTER (WHERE v > RANDOM()) FROM t",
        "SELECT ROW_NUMBER() OVER (ORDER BY RANDOM()) FROM t",
        "SELECT ROW_NUMBER() OVER (PARTITION BY RANDOM() ORDER BY v) FROM t",
        "WITH x AS (SELECT NOW() AS n) SELECT n FROM x",
        "SELECT v <-> v FROM t",
        "SELECT v <#> v FROM t",
        "SELECT v <=> v FROM t",
    ] {
        assert!(!cacheable(&s, sql), "{sql}");
    }
}

#[test]
fn jsonpath_cacheability_is_path_aware() {
    let s = schema_with_t();
    assert!(cacheable(
        &s,
        r#"SELECT JSONB_PATH_QUERY_FIRST('{"profile":{"id":1}}'::JSONB, '$.profile')"#
    ));
    assert!(cacheable(
        &s,
        r#"SELECT '{"active":true}'::JSONB @? '$.active'"#
    ));
    assert!(cacheable(
        &s,
        r#"SELECT JSONB_PATH_MATCH('{"priority":1}'::JSONB, '$.priority == 1')"#
    ));
    assert!(cacheable(
        &s,
        r#"SELECT '{"priority":1}'::JSONB @@ '$.priority == 1'"#
    ));
    assert!(cacheable(
        &s,
        r#"SELECT JSONB_PATH_QUERY_FIRST('"2024-01-01"'::JSONB, '$.date()')"#
    ));
    assert!(cacheable(
        &s,
        r#"SELECT JSONB_PATH_MATCH('{"a":"2024-01-01","b":"2024-01-02"}'::JSONB, '$.a.date() < $.b.date()')"#
    ));
    assert!(cacheable(
        &s,
        r#"SELECT JSONB_PATH_MATCH('{"priority":1}'::JSONB, '$.priority == $minimum', '{"minimum":1}'::JSONB)"#
    ));

    // TimestampTz-to-TimeTz is the one cast that reads session context even
    // through a standard entry point.
    assert!(!cacheable(
        &s,
        r#"SELECT JSONB_PATH_QUERY_FIRST('"2024-01-01T00:00:00+00:00"'::JSONB, '$.time_tz()')"#
    ));
    // `_TZ` entry points and paths supplied at runtime always fail closed.
    assert!(!cacheable(
        &s,
        r#"SELECT JSONB_PATH_EXISTS_TZ('{"active":true}'::JSONB, '$.active')"#
    ));
    assert!(!cacheable(
        &s,
        r#"SELECT JSONB_PATH_EXISTS('{"active":true}'::JSONB, $1)"#
    ));
}

#[test]
fn text_search_overloads_are_cacheable_without_treating_queries_as_json_paths() {
    let s = schema_with_t();
    for constructor in [
        "TO_TSQUERY",
        "PLAINTO_TSQUERY",
        "PHRASETO_TSQUERY",
        "WEBSEARCH_TO_TSQUERY",
    ] {
        for sql in [
            format!("SELECT id FROM t WHERE v @@ {constructor}($1)"),
            format!("SELECT {constructor}('rust') @@ TO_TSVECTOR('rust')"),
            format!("SELECT id FROM t WHERE v @@ {constructor}('english', $1)"),
        ] {
            assert!(cacheable(&s, &sql), "{sql}");
        }
    }
    for sql in [
        "SELECT id, TS_RANK(v, TO_TSQUERY('rust & database')) AS r FROM t \
         WHERE v @@ TO_TSQUERY('rust & database') ORDER BY r DESC LIMIT 10",
        "SELECT id FROM t WHERE TO_TSVECTOR('rust database') @@ $1",
        "SELECT id FROM t WHERE 'rust database' @@ $1",
        "SELECT id FROM t WHERE CAST(v AS TEXT) @@ $1",
        "SELECT id FROM t WHERE CAST(v AS TSVECTOR) @@ $1",
        "SELECT id FROM t WHERE v @@ CAST($1 AS TSQUERY)",
        "SELECT id FROM t WHERE v @@ (TO_TSQUERY($1) COLLATE BINARY)",
        "SELECT id FROM t WHERE (CAST(v AS TEXT) COLLATE BINARY) @@ $1",
    ] {
        assert!(cacheable(&s, sql), "{sql}");
    }
}

#[test]
fn text_search_type_proofs_preserve_jsonpath_and_child_volatility_guards() {
    let s = schema_with_t();
    for sql in [
        "SELECT id FROM t WHERE v @@ $1",
        "SELECT id FROM t WHERE CAST(v AS JSONB) @@ $1",
        "SELECT id FROM t WHERE (CAST(v AS JSONB) COLLATE BINARY) @@ $1",
        "SELECT id FROM t WHERE v @@ CAST(TO_TSQUERY('rust') AS TEXT)",
        "SELECT id FROM t WHERE CAST(v AS JSONB) @@ CAST(TO_TSQUERY('rust') AS TEXT)",
        "SELECT id FROM t WHERE CAST(v AS JSONB) @? CAST(TO_TSQUERY('rust') AS TEXT)",
        r#"SELECT id FROM t WHERE CAST(v AS JSONB) @@ '$.time_tz().string() == "17:04:56+10:00"'"#,
        "SELECT id FROM t WHERE v @@ TO_TSQUERY(CAST(RANDOM() AS TEXT))",
        "SELECT id FROM t WHERE TO_TSVECTOR(CAST(NOW() AS TEXT)) @@ $1",
        "SELECT id FROM t WHERE v @@ TO_TSQUERY(CAST(\
         JSONB_PATH_QUERY_FIRST_TZ(CAST(v AS JSONB), '$.time().string()') AS TEXT))",
        "SELECT id FROM t WHERE v @@ CAST(\
         JSONB_PATH_QUERY_FIRST_TZ(CAST(v AS JSONB), '$.time().string()') AS TSQUERY)",
    ] {
        assert!(!cacheable(&s, sql), "{sql}");
    }
}

#[test]
fn params_match_is_bit_exact() {
    assert!(params_match(
        &[Value::Real(1.5), Value::Integer(2)],
        &[Value::Real(1.5), Value::Integer(2)]
    ));
    // -0.0 == 0.0 numerically, but results can differ textually.
    assert!(!params_match(&[Value::Real(0.0)], &[Value::Real(-0.0)]));
    // NaN != NaN numerically, but identical bits are the same param.
    assert!(params_match(
        &[Value::Real(f64::NAN)],
        &[Value::Real(f64::NAN)]
    ));
    // Cross-type numeric equality must not conflate keys.
    assert!(!params_match(&[Value::Integer(1)], &[Value::Real(1.0)]));
    assert!(!params_match(&[Value::Integer(1)], &[]));
}

fn one_row(value: Value) -> QueryResult {
    QueryResult {
        columns: vec!["n".into()],
        rows: vec![vec![value]],
    }
}

#[test]
fn slot_serves_only_same_generation_and_params() {
    let slot = ResultCacheSlot::new();
    let result = one_row(Value::Integer(42));
    for _ in 0..2 {
        slot.store(7, &[Value::Integer(1)], &result);
    }

    assert_eq!(
        slot.lookup(7, &[Value::Integer(1)]).map(|q| q.rows),
        Some(vec![vec![Value::Integer(42)]])
    );
    assert!(slot.lookup(8, &[Value::Integer(1)]).is_none());
    assert!(slot.lookup(7, &[Value::Integer(2)]).is_none());
}

#[test]
fn a_result_is_kept_once_its_execution_comes_twice_in_a_row() {
    let slot = ResultCacheSlot::new();
    let result = one_row(Value::Integer(42));
    let kept = |commit_gen, param| slot.lookup(commit_gen, &[Value::Integer(param)]).is_some();
    let execute = |commit_gen, param| {
        slot.store(commit_gen, &[Value::Integer(param)], &result);
        kept(commit_gen, param)
    };
    assert_eq!([execute(7, 1), execute(7, 2), execute(7, 1)], [false; 3]);
    assert_eq!([execute(8, 1), execute(7, 1)], [false; 2]);
    assert!(execute(7, 1));
    // One execution with other params leaves what is kept.
    assert!(!execute(7, 2) && kept(7, 1));
    assert!(execute(7, 2) && !kept(7, 1));
}

#[test]
fn oversized_results_and_params_are_not_stored() {
    let slot = ResultCacheSlot::new();
    let big = Value::Text("x".repeat(RESULT_CACHE_MAX_BYTES + 1).into());
    for (commit_gen, params, result) in [
        (1, vec![], one_row(big.clone())),
        (2, vec![big], one_row(Value::Integer(1))),
    ] {
        for _ in 0..2 {
            slot.store(commit_gen, &params, &result);
        }
        assert!(slot.lookup(commit_gen, &params).is_none());
    }
}

#[test]
fn shared_arrays_keep_their_spare_capacity_when_cached() {
    let mut items = Vec::with_capacity(RESULT_CACHE_MAX_BYTES / size_of::<Value>() + 1);
    items.push(Value::Integer(1));
    let value = Value::Array(items.into());
    let result = one_row(Value::Integer(1));
    let slot = ResultCacheSlot::new();
    let params = std::slice::from_ref(&value);
    for _ in 0..2 {
        slot.store(1, params, &result);
    }
    assert!(slot.lookup(1, params).is_none());
    assert!(!within_cap(&[], &one_row(value)));
}

#[test]
fn shared_arrays_retain_the_allocations_of_their_members() {
    let mut text = compact_str::CompactString::with_capacity(RESULT_CACHE_MAX_BYTES + 1);
    text.push('x');
    let mut blob = Vec::with_capacity(RESULT_CACHE_MAX_BYTES + 1);
    blob.push(1);
    for member in [Value::Blob(blob), Value::Text(text)] {
        let value = Value::Array(vec![member].into());
        assert!(!within_cap(&[], &one_row(value)));
    }
}

#[test]
fn the_cache_cap_includes_the_parameter_and_row_slots() {
    let overhead = size_of::<String>() + 1 + size_of::<Vec<Value>>() + 2 * size_of::<Value>();
    let params = [Value::Integer(1)];
    let fits = |bytes| within_cap(&params, &one_row(Value::Blob(vec![0; bytes])));
    assert!(fits(RESULT_CACHE_MAX_BYTES - overhead));
    assert!(!fits(RESULT_CACHE_MAX_BYTES - overhead + 1));
}

#[test]
fn oversized_arrays_are_rejected_by_the_budgeted_walk() {
    let too_many_inline_values =
        Value::Array(vec![Value::Null; RESULT_CACHE_MAX_BYTES / size_of::<Value>() + 1].into());
    let result = QueryResult {
        columns: vec!["a".into()],
        rows: vec![vec![too_many_inline_values]],
    };

    assert!(!within_cap(&[], &result));
}

#[test]
fn cache_budget_counts_nested_array_contents_at_the_boundary() {
    let text = compact_str::CompactString::from("x".repeat(25));
    assert!(text.is_heap_allocated());
    // Three shared vectors own five slots, a blob and the text buffer.
    let required = 3 * size_of::<Vec<Value>>() + 5 * size_of::<Value>() + 7 + text.capacity();
    let value = Value::Array(
        vec![
            Value::Integer(7),
            Value::Array(vec![Value::Blob(vec![0; 7]), Value::Text(text)].into()),
            Value::Array(Vec::new().into()),
        ]
        .into(),
    );
    let mut exact = required;
    assert!(value_fits(&value, &mut exact));
    assert_eq!(exact, 0);

    let mut short = required - 1;
    assert!(!value_fits(&value, &mut short));
}

#[test]
fn cacheability_includes_lazy_schema_defaults() {
    for (expression, expected) in [
        ("42", true),
        ("$1", false),
        ("COALESCE($1, 42)", false),
        ("DATE('2024-01-01')", true),
        ("CURRENT_DATE", false),
        ("CLOCK_TIMESTAMP()", false),
        ("DATE(CAST('now' AS TEXT))", false),
        ("DATE($1)", false),
        ("RANDOM()", false),
        (
            r#"JSONB_PATH_QUERY_FIRST_TZ('"12:00:00"'::JSONB, '$.time_tz()')"#,
            false,
        ),
        (
            r#"JSONB_PATH_QUERY_FIRST('"2023-08-15T12:34:56+05:30"'::JSONB, '$.time_tz()')"#,
            false,
        ),
        (r#"JSONB_PATH_QUERY_FIRST('{"n":1}'::JSONB, '$.n')"#, true),
    ] {
        let mut schema = schema_with_t();
        let mut table = schema.get("t").unwrap().clone();
        let query = parse_query(&format!("SELECT {expression}"));
        let crate::parser::QueryBody::Select(select) = query.body else {
            unreachable!()
        };
        let crate::parser::SelectColumn::Expr { expr, .. } = &select.columns[0] else {
            unreachable!()
        };
        table.columns[1].default_expr = Some(expr.clone());
        schema.register(table);
        assert_eq!(
            cacheable(&schema, "SELECT v FROM t"),
            expected,
            "{expression}"
        );
    }
}

#[test]
fn self_referencing_schema_default_is_not_recursed_during_cache_admission() {
    let mut schema = schema_with_t();
    let mut table = schema.get("t").unwrap().clone();
    let query = parse_query("SELECT ((SELECT v FROM t) COLLATE BINARY)");
    let crate::parser::QueryBody::Select(select) = query.body else {
        unreachable!()
    };
    let crate::parser::SelectColumn::Expr { expr, .. } = &select.columns[0] else {
        unreachable!()
    };
    table.columns[1].default_expr = Some(expr.clone());
    schema.register(table);
    assert!(!cacheable(&schema, "SELECT v FROM t"));
}

#[test]
fn cacheability_keeps_cte_names_in_their_query_scope() {
    let mut schema = schema_with_t();
    let mut table = schema.get("t").unwrap().clone();
    table.columns[1].default_expr = Some(crate::parser::parse_sql_expr("CURRENT_DATE").unwrap());
    schema.register(table);
    for sql in [
        "SELECT t.v FROM (WITH t AS (SELECT 1 AS id) SELECT id FROM t) a JOIN t ON a.id=t.id",
        "WITH t AS (SELECT v FROM t) SELECT v FROM t",
        "WITH RECURSIVE t(v) AS (SELECT v FROM t UNION ALL SELECT v FROM t WHERE 0) SELECT v FROM t",
        "SELECT t.v FROM (WITH t AS (SELECT 1 AS id) SELECT id FROM t) a, t",
    ] {
        assert!(!cacheable(&schema, sql), "{sql}");
    }
    for sql in [
        "WITH t AS (SELECT 1 AS v) SELECT v FROM t",
        "WITH t AS (SELECT 1 AS v) SELECT a.v FROM (WITH t AS (SELECT 2 AS v) SELECT v FROM t) a JOIN t ON a.v=t.v",
        "WITH RECURSIVE t(v) AS (SELECT 1 UNION ALL SELECT v+1 FROM t WHERE v<3) SELECT v FROM t",
    ] {
        assert!(cacheable(&schema, sql), "{sql}");
    }
}

#[test]
fn cacheability_resolves_views_without_the_callers_cte_namespace() {
    let mut schema = schema_with_t();
    let mut table = schema.get("t").unwrap().clone();
    table.columns[1].default_expr = Some(crate::parser::parse_sql_expr("CURRENT_DATE").unwrap());
    schema.register(table);
    schema.register_view(crate::types::ViewDef {
        name: "contextual_view".into(),
        sql: "SELECT id, v FROM t".into(),
        column_aliases: Vec::new(),
    });
    assert!(!cacheable(
        &schema,
        "WITH t AS (SELECT 1 AS id) SELECT v FROM contextual_view"
    ));
    schema.register_view(crate::types::ViewDef {
        name: "pure_view".into(),
        sql: "SELECT 1 AS x".into(),
        column_aliases: Vec::new(),
    });
    assert!(cacheable(
        &schema,
        "WITH t AS (SELECT 1 AS v) SELECT a.x, t.v FROM pure_view a JOIN t ON a.x=t.v"
    ));
}

#[test]
fn compiled_select_context_proof_includes_fallbacks_and_hidden_dependencies() {
    let capability = |schema: &SchemaManager, sql: &str| {
        let stmt = crate::parser::parse_sql(sql).unwrap();
        super::super::compile::compile(schema, &stmt).is_some_and(|plan| {
            // Pure read proof never permits skipping parameter binding.
            assert!(plan.uses_scoped_params());
            plan.can_skip_session_context()
        })
    };
    let schema = schema_with_t();
    for sql in [
        "SELECT v FROM t WHERE id = $1",
        "SELECT SUM(v) FROM t WHERE v > $1",
        "WITH x AS (SELECT v FROM t) SELECT v FROM x UNION SELECT $1",
        "SELECT v FROM t WHERE EXISTS (SELECT 1 FROM t AS i WHERE i.id = t.id)",
    ] {
        assert!(capability(&schema, sql), "{sql}");
    }
    for sql in [
        "SELECT CURRENT_DATE FROM t",
        "SELECT v FROM t WHERE v > RANDOM()",
        "WITH x AS (SELECT CURRENT_DATE AS d) SELECT d FROM x",
        "SELECT v FROM t ORDER BY CLOCK_TIMESTAMP()",
        "SELECT ROW_NUMBER() OVER (ORDER BY NOW()) FROM t",
        r#"SELECT JSONB_PATH_QUERY_FIRST('"2024-01-01T00:00:00+00:00"'::JSONB, '$.time_tz()')"#,
    ] {
        assert!(!capability(&schema, sql), "{sql}");
    }
    for generated in [false, true] {
        let mut schema = schema_with_t();
        let mut table = schema.get("t").unwrap().clone();
        let expr = crate::parser::parse_sql_expr("CURRENT_DATE").unwrap();
        if generated {
            table.columns[1].generated_expr = Some(expr);
        } else {
            table.columns[1].default_expr = Some(expr);
        }
        schema.register(table);
        assert!(!capability(&schema, "SELECT v FROM t"));
        assert!(!capability(
            &schema,
            "WITH x AS (SELECT v FROM t) SELECT v FROM x"
        ));
    }
}

#[test]
fn joined_function_sources_are_not_admitted_as_same_named_tables_or_ctes() {
    let mut schema = schema_with_t();
    let mut table = schema.get("t").unwrap().clone();
    table.name = "json_array_elements".into();
    schema.register(table);
    for sql in [
        "SELECT t.id FROM t JOIN json_array_elements(JSON_ARRAY(CURRENT_DATE)) j ON true",
        "WITH json_array_elements AS (SELECT 1 AS id) SELECT t.id FROM t JOIN json_array_elements(JSON_ARRAY(CURRENT_DATE)) j ON true",
    ] {
        let query = parse_query(sql);
        let QueryBody::Select(select) = &query.body else { unreachable!() };
        assert!(select.joins[0].table.args.is_some());
        assert!(!is_result_cacheable(&schema, &query), "{sql}");
        let plan = super::super::compile::compile(&schema, &Statement::Select(Box::new(query)));
        assert!(!plan.is_some_and(|plan| plan.can_skip_session_context()), "{sql}");
    }
}
