use citadel::DatabaseBuilder;
use citadel_sql::planner::{plan_select, ScanPlan};
use citadel_sql::types::Collation;
use citadel_sql::{Connection, ReadBudget, SqlError, Value};

fn database() -> citadel::Database {
    DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

fn setup(conn: &Connection<'_>) {
    conn.execute(
        "CREATE TABLE edges (src INTEGER, dst INTEGER, kind TEXT, payload TEXT, \
         PRIMARY KEY (src, dst, kind))",
    )
    .unwrap();
    conn.execute("BEGIN").unwrap();
    for src in 0..64 {
        for dst in 0..16 {
            conn.execute_params(
                "INSERT INTO edges VALUES ($1, $2, 'edge', 'small')",
                &[Value::Integer(src), Value::Integer(dst)],
            )
            .unwrap();
        }
    }
    conn.execute("COMMIT").unwrap();
}

/// Checks that `statement` answers `expected` and reads `scanned` rows, alone and inside a
/// read or a write transaction, plain and prepared.
fn assert_reads(db: &citadel::Database, statement: &str, expected: &[Vec<i64>], scanned: u64) {
    let expected: Vec<Vec<Value>> = expected
        .iter()
        .map(|row| row.iter().copied().map(Value::Integer).collect())
        .collect();
    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        for prepared in [false, true] {
            let conn = Connection::open(db).unwrap();
            if let Some(begin) = begin {
                conn.execute(begin).unwrap();
            }
            let prepared_statement = prepared.then(|| conn.prepare(statement).unwrap());
            let measurement = db.measure_scans();
            let rows = match &prepared_statement {
                Some(prepared_statement) => prepared_statement.query_collect(&[]).unwrap().rows,
                None => conn.query(statement).unwrap().rows,
            };
            assert_eq!(
                rows, expected,
                "{statement}, {begin:?}, prepared={prepared}"
            );
            assert_eq!(
                measurement.rows_scanned(),
                scanned,
                "{statement}, {begin:?}, prepared={prepared}"
            );
            drop(measurement);
            if begin.is_some() {
                conn.execute("ROLLBACK").unwrap();
            }
        }
    }
}

/// The `(src, dst)` rows of `edges` whose `src` lies in `srcs` and `dst` in `dsts`.
fn edges_in(srcs: std::ops::Range<i64>, dsts: std::ops::Range<i64>) -> Vec<Vec<i64>> {
    srcs.flat_map(|src| dsts.clone().map(move |dst| vec![src, dst]))
        .collect()
}

#[test]
fn a_range_after_a_key_prefix_reads_its_own_rows() {
    let db = database();
    setup(&Connection::open(&db).unwrap());
    // A condition, the `dst` values of its rows, and the rows read.
    for (condition, dsts, scanned) in [
        ("src = 42 AND dst >= 4 AND dst < 8", 4..8, 4),
        ("src = 42 AND dst > 11", 12..16, 4),
        ("src = 42 AND dst <= 2", 0..3, 3),
        ("src = 42 AND dst BETWEEN 5 AND 6", 5..7, 2),
        ("dst < 8 AND 42 = src AND 4 <= dst", 4..8, 4),
        ("src = 42 AND dst > 20", 0..0, 0),
        ("src = 42 AND dst >= 4 AND dst < 4", 0..0, 0),
        // A bound the key column's type converts.
        ("src = 42 AND dst > 3.5 AND dst < 6", 4..6, 2),
        // The rest of the condition is tested on the range's rows.
        (
            "src = 42 AND dst >= 4 AND dst < 8 AND payload = 'small'",
            4..8,
            4,
        ),
        (
            "src = 42 AND dst >= 4 AND dst < 8 AND payload = 'none'",
            0..0,
            4,
        ),
    ] {
        let statement = format!("SELECT src, dst FROM edges WHERE {condition}");
        assert_reads(&db, &statement, &edges_in(42..43, dsts), scanned);
    }
    // A prefix of two columns and a bound on the third.
    let statement = "SELECT src, dst FROM edges WHERE src = 42 AND dst = 3 AND kind >= 'a'";
    assert_reads(&db, statement, &edges_in(42..43, 3..4), 1);
    let statement = "SELECT src, dst FROM edges WHERE src = 42 AND dst = 3 AND kind > 'edge'";
    assert_reads(&db, statement, &[], 0);
}

#[test]
fn a_range_of_the_first_column_of_a_composite_key_reads_its_own_rows() {
    let db = database();
    setup(&Connection::open(&db).unwrap());
    for (condition, srcs) in [
        ("src >= 62", 62..64),
        ("src > 10 AND src < 12", 11..12),
        ("src < 1", 0..1),
        ("src BETWEEN 3 AND 4", 3..5),
        ("src > 63", 0..0),
    ] {
        let rows = edges_in(srcs, 0..16);
        let statement = format!("SELECT src, dst FROM edges WHERE {condition}");
        assert_reads(&db, &statement, &rows, rows.len() as u64);
    }
}

#[test]
fn a_ranged_prefix_is_read_from_either_end_and_no_further_than_asked() {
    let db = database();
    setup(&Connection::open(&db).unwrap());
    let statements: [(&str, Vec<Vec<i64>>, u64); 7] = [
        (
            "SELECT dst FROM edges WHERE src = 42 AND dst >= 4 ORDER BY dst LIMIT 2",
            vec![vec![4], vec![5]],
            2,
        ),
        (
            "SELECT dst FROM edges WHERE src = 42 AND dst < 8 ORDER BY dst DESC LIMIT 2",
            vec![vec![7], vec![6]],
            2,
        ),
        // A row of each `src` passes the rest of the condition: its last, read first.
        (
            "SELECT src FROM edges WHERE src < 3 AND dst = 15 ORDER BY src DESC LIMIT 2",
            vec![vec![2], vec![1]],
            17,
        ),
        (
            "SELECT MAX(dst) FROM edges WHERE src = 42 AND dst < 8",
            vec![vec![7]],
            1,
        ),
        (
            "SELECT MIN(dst) FROM edges WHERE src = 42 AND dst > 11",
            vec![vec![12]],
            1,
        ),
        (
            "SELECT MIN(src), MAX(src) FROM edges WHERE src >= 10 AND src < 20",
            vec![vec![10, 19]],
            2,
        ),
        (
            "SELECT COUNT(*) FROM edges WHERE src = 42 AND dst >= 4 AND dst < 8",
            vec![vec![4]],
            4,
        ),
    ];
    for (statement, rows, scanned) in statements {
        assert_reads(&db, statement, &rows, scanned);
    }
}

#[test]
fn a_write_under_a_ranged_prefix_reads_and_changes_its_own_rows() {
    // A write, the `dst` values of the four rows it changes, and the rows it leaves.
    for (write, changed, left) in [
        (
            "UPDATE edges SET payload = 'changed' WHERE src = 42 AND dst >= 4 AND dst < 8",
            4..8,
            1_024,
        ),
        (
            "DELETE FROM edges WHERE src = 42 AND dst > 11",
            12..16,
            1_020,
        ),
    ] {
        for (prepared, in_transaction) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let db = database();
            let conn = Connection::open(&db).unwrap();
            setup(&conn);
            if in_transaction {
                conn.execute("BEGIN").unwrap();
            }
            let measurement = db.measure_scans();
            let affected = if prepared {
                conn.prepare(write).unwrap().execute(&[]).unwrap()
            } else {
                match conn.execute(write).unwrap() {
                    citadel_sql::ExecutionResult::RowsAffected(count) => count,
                    other => panic!("expected an affected row count: {other:?}"),
                }
            };
            assert_eq!(affected, 4, "{write}, prepared={prepared}");
            assert_eq!(
                measurement.rows_scanned(),
                4,
                "{write}, prepared={prepared}, in_transaction={in_transaction}"
            );
            drop(measurement);
            // These conditions name the columns in expressions, which no key plan reads.
            let integers = |sql: &str| conn.query(sql).unwrap().rows;
            let unchanged: Vec<Vec<Value>> = (0..16)
                .filter(|dst| !changed.contains(dst))
                .map(|dst| vec![Value::Integer(dst)])
                .collect();
            assert_eq!(
                integers(
                    "SELECT dst FROM edges WHERE payload = 'small' AND src + 0 = 42 ORDER BY dst"
                ),
                unchanged,
                "{write}"
            );
            assert_eq!(
                integers("SELECT COUNT(*) FROM edges WHERE payload = 'small' AND src + 0 <> 42"),
                vec![vec![Value::Integer(63 * 16)]],
                "{write}"
            );
            assert_eq!(
                integers("SELECT COUNT(*) FROM edges"),
                vec![vec![Value::Integer(left)]],
                "{write}"
            );
        }
    }
}

#[test]
fn a_prefix_plan_takes_the_bounds_of_the_key_column_after_its_prefix() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let schema = conn.table_schema("edges").unwrap();
    let plan_of = |condition: &str| {
        let predicate = citadel_sql::parser::parse_sql_expr(condition).unwrap();
        plan_select(&schema, &Some(predicate))
    };
    for (condition, described) in [
        (
            "src = 42 AND dst >= 4 AND dst < 8",
            "USING PRIMARY KEY PREFIX (src = 42, dst >= 4, dst < 8)",
        ),
        (
            "src = 42 AND dst BETWEEN 5 AND 6",
            "USING PRIMARY KEY PREFIX (src = 42, dst >= 5, dst <= 6)",
        ),
        (
            "src = 42 AND dst = 3 AND kind > 'a'",
            "USING PRIMARY KEY PREFIX (src = 42, dst = 3, kind > 'a')",
        ),
        ("src >= 62", "USING PRIMARY KEY RANGE (src >= 62)"),
        (
            "src > 10 AND dst = 3 AND src < 12",
            "USING PRIMARY KEY RANGE (src > 10, src < 12)",
        ),
        (
            "src = '42' AND dst > '3.5'",
            "USING PRIMARY KEY PREFIX (src = 42, dst > 3)",
        ),
        // A bound that is none of the keys stays with the rest of the condition.
        (
            "src = 42 AND dst > 'x' AND dst < 8",
            "USING PRIMARY KEY PREFIX (src = 42, dst < 8)",
        ),
        // A bound on a later key column bounds nothing under this prefix.
        (
            "src = 42 AND kind > 'a'",
            "USING PRIMARY KEY PREFIX (src = 42)",
        ),
    ] {
        let plan = plan_of(condition);
        assert!(
            matches!(plan, ScanPlan::PkPrefixScan { .. }),
            "{condition}: {plan:?}"
        );
        assert!(!plan.covers_where(), "{condition}");
        assert_eq!(
            citadel_sql::planner::describe_plan(&plan, &schema),
            described,
            "{condition}"
        );
    }
    for condition in ["dst > 3", "kind > 'a'", "src + 0 > 3"] {
        let plan = plan_of(condition);
        assert!(matches!(plan, ScanPlan::SeqScan), "{condition}: {plan:?}");
    }
    // No row passes, so none is read.
    for condition in [
        "src > NULL",
        "src = 42 AND dst > NULL",
        "src = 42.5",
        "dst = 'x'",
        "kind = NULL AND src > 3",
    ] {
        let plan = plan_of(condition);
        assert!(
            matches!(&plan, ScanPlan::PkInList { keys, .. } if keys.is_empty()),
            "{condition}: {plan:?}"
        );
        assert!(plan.covers_where(), "{condition}");
    }
}

#[test]
fn a_prefix_plan_leaves_the_bounds_of_a_column_whose_collation_is_not_binary() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE tags (id INTEGER, tag TEXT COLLATE NOCASE, PRIMARY KEY (id, tag))")
        .unwrap();
    conn.execute("INSERT INTO tags VALUES (1, 'A'), (1, 'b'), (1, 'C'), (1, 'd'), (2, 'B')")
        .unwrap();
    // The bytes of 'C' sort before those of 'a', which it follows in this collation.
    for (condition, tags) in [
        ("id = 1 AND tag > 'a'", vec!["b", "C", "d"]),
        ("id = 1 AND tag <= 'B'", vec!["A", "b"]),
        ("id = 1 AND tag BETWEEN 'b' AND 'c'", vec!["b", "C"]),
    ] {
        let schema = conn.table_schema("tags").unwrap();
        let predicate = Some(citadel_sql::parser::parse_sql_expr(condition).unwrap());
        let described =
            citadel_sql::planner::describe_plan(&plan_select(&schema, &predicate), &schema);
        assert!(
            !(described.contains("PRIMARY KEY") && described.contains("tag")),
            "{condition}: {described}"
        );
        let rows = conn
            .query(&format!(
                "SELECT tag FROM tags WHERE {condition} ORDER BY tag"
            ))
            .unwrap()
            .rows;
        let expected: Vec<Vec<Value>> = tags
            .into_iter()
            .map(|tag| vec![Value::Text(tag.into())])
            .collect();
        assert_eq!(rows, expected, "{condition}");
    }
}

#[test]
fn a_range_under_a_text_prefix_keeps_to_the_keys_that_hold_the_prefix() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE items (a TEXT, b INTEGER, PRIMARY KEY (a, b))")
        .unwrap();
    // The key of a text that goes on past a zero byte begins with the whole key of the
    // shorter text. The texts stand here in the order of their keys.
    let texts = ["", "a", "a\0", "a\0x", "aa", "b"];
    for text in texts {
        for b in 0..3 {
            conn.execute_params(
                "INSERT INTO items VALUES ($1, $2)",
                &[Value::Text(text.into()), Value::Integer(b)],
            )
            .unwrap();
        }
    }
    /// Whether a row's `a` and `b` pass a condition on them and the bound `$1`.
    type Passes = fn(&str, i64, &str) -> bool;
    let conditions: [(&str, Passes); 7] = [
        ("a = $1 AND b >= 1", |a, b, bound| a == bound && b >= 1),
        ("a = $1 AND b < 2", |a, b, bound| a == bound && b < 2),
        ("a >= $1", |a, _, bound| a >= bound),
        ("a > $1", |a, _, bound| a > bound),
        ("a <= $1", |a, _, bound| a <= bound),
        ("a < $1", |a, _, bound| a < bound),
        ("a > $1 AND a <= 'aa'", |a, _, bound| a > bound && a <= "aa"),
    ];
    for bound in texts {
        for (condition, passes) in conditions {
            let expected: Vec<Vec<Value>> = texts
                .iter()
                .flat_map(|&a| (0..3).map(move |b| (a, b)))
                .filter(|&(a, b)| passes(a, b, bound))
                .map(|(a, b)| vec![Value::Text(a.into()), Value::Integer(b)])
                .collect();
            let measurement = db.measure_scans();
            let rows = conn
                .query_params(
                    &format!("SELECT a, b FROM items WHERE {condition}"),
                    &[Value::Text(bound.into())],
                )
                .unwrap()
                .rows;
            assert_eq!(rows, expected, "{condition}, {bound:?}");
            assert_eq!(
                measurement.rows_scanned(),
                expected.len() as u64,
                "{condition}, {bound:?}: every row read is a row of the range"
            );
        }
    }
}

#[test]
fn composite_prefix_seeks_and_stops_at_limit_in_read_and_write_transactions() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (mode, begin) in [None, Some("BEGIN READ ONLY"), Some("BEGIN")]
        .into_iter()
        .enumerate()
    {
        if let Some(begin) = begin {
            conn.execute(begin).unwrap();
        }
        let measurement = db.measure_scans();
        let rows = conn
            .query_params(
                "SELECT dst FROM edges WHERE src = $1 LIMIT 3",
                &[Value::Integer(42 + mode as i64)],
            )
            .unwrap()
            .rows;
        assert_eq!(
            rows,
            vec![
                vec![Value::Integer(0)],
                vec![Value::Integer(1)],
                vec![Value::Integer(2)]
            ]
        );
        assert_eq!(measurement.rows_scanned(), 3, "transaction mode: {begin:?}");
        drop(measurement);
        if begin.is_some() {
            conn.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn prefix_scan_rechecks_residuals_and_preserves_order_offset_and_empty_limit() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for tail in [
        "AND dst > 11 LIMIT 2",
        "AND dst > 4 ORDER BY dst DESC LIMIT 3 OFFSET 2",
        "AND dst > 4 ORDER BY dst LIMIT 3 OFFSET 2",
        "AND src = 41",
        "LIMIT 0",
    ] {
        let prefix = conn
            .query(&format!("SELECT dst FROM edges WHERE src = 42 {tail}"))
            .unwrap();
        let reference = conn
            .query(&format!("SELECT dst FROM edges WHERE src + 0 = 42 {tail}"))
            .unwrap();
        assert_eq!(prefix.rows, reference.rows, "{tail}");
    }
}

#[test]
fn prefix_scans_keep_write_and_savepoint_visibility() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute("BEGIN").unwrap();
    conn.execute("UPDATE edges SET payload = 'changed' WHERE src = 42 AND dst = 3")
        .unwrap();
    conn.execute("SAVEPOINT before_more").unwrap();
    conn.execute("INSERT INTO edges VALUES (42, 99, 'edge', 'new')")
        .unwrap();
    conn.execute("DELETE FROM edges WHERE src = 42 AND dst = 2")
        .unwrap();
    let rows = conn
        .query("SELECT dst FROM edges WHERE src = 42 AND dst IN (2, 99) ORDER BY dst")
        .unwrap();
    assert_eq!(rows.rows, vec![vec![Value::Integer(99)]]);
    conn.execute("ROLLBACK TO before_more").unwrap();
    let rows = conn
        .query("SELECT dst FROM edges WHERE src = 42 AND dst IN (2, 99) ORDER BY dst")
        .unwrap();
    assert_eq!(rows.rows, vec![vec![Value::Integer(2)]]);
    assert_eq!(
        conn.query("SELECT payload FROM edges WHERE src = 42 AND dst = 3")
            .unwrap()
            .rows,
        vec![vec![Value::Text("changed".into())]]
    );
    assert_eq!(
        conn.query("SELECT payload FROM edges WHERE src = 41 AND dst = 3")
            .unwrap()
            .rows,
        vec![vec![Value::Text("small".into())]]
    );
    conn.execute("COMMIT").unwrap();
}

#[test]
fn prefix_scan_does_not_materialize_a_following_overflow_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE items (a INTEGER, b INTEGER, body TEXT, PRIMARY KEY (a,b))")
        .unwrap();
    conn.execute("INSERT INTO items VALUES (1,1,'small')")
        .unwrap();
    conn.execute_params(
        "INSERT INTO items VALUES (2,1,$1)",
        &[Value::Text("x".repeat(32_768).into())],
    )
    .unwrap();
    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        if let Some(begin) = begin {
            conn.execute(begin).unwrap();
        }
        let rows = conn
            .query_params_bounded(
                "SELECT body FROM items WHERE a = 1",
                &[],
                &ReadBudget::new(128, 128),
            )
            .unwrap();
        assert_eq!(rows.rows, vec![vec![Value::Text("small".into())]]);
        if begin.is_some() {
            conn.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn prefix_scan_rejects_oversized_matching_rows_and_cancellation() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE items (a INTEGER, b INTEGER, body TEXT, PRIMARY KEY (a,b))")
        .unwrap();
    conn.execute_params(
        "INSERT INTO items VALUES (1,1,$1)",
        &[Value::Text("x".repeat(32_768).into())],
    )
    .unwrap();
    let error = conn
        .query_params_bounded(
            "SELECT body FROM items WHERE a = 1",
            &[],
            &ReadBudget::new(128, 128),
        )
        .unwrap_err();
    assert!(matches!(
        error,
        SqlError::Storage(citadel_core::Error::ReadBudgetExceeded { .. })
    ));
    let token = citadel::CancelToken::new();
    db.set_cancel(Some(token.clone()));
    token.cancel();
    let error = conn
        .query("SELECT body FROM items WHERE a = 1")
        .unwrap_err();
    assert!(matches!(
        error,
        SqlError::Storage(citadel_core::Error::Interrupted)
    ));
}

#[test]
fn binary_text_prefixes_keep_component_boundaries() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE items (a TEXT, b INTEGER, PRIMARY KEY (a,b))")
        .unwrap();
    for (index, value) in ["a", "a\0", "a\0x", "aa", ""].iter().enumerate() {
        conn.execute_params(
            "INSERT INTO items VALUES ($1,$2)",
            &[Value::Text((*value).into()), Value::Integer(index as i64)],
        )
        .unwrap();
    }
    for (index, value) in ["a", "a\0", "a\0x", "aa", ""].iter().enumerate() {
        let rows = conn
            .query_params(
                "SELECT b FROM items WHERE a = $1",
                &[Value::Text((*value).into())],
            )
            .unwrap();
        assert_eq!(rows.rows, vec![vec![Value::Integer(index as i64)]]);
    }
}

#[test]
fn prefix_planning_refuses_collations_and_volatile_bounds() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE items (a INTEGER, b INTEGER, PRIMARY KEY (a,b))")
        .unwrap();
    let schema = conn.table_schema("items").unwrap();
    let plan_of = |condition: &str| {
        let predicate = citadel_sql::parser::parse_sql_expr(condition).unwrap();
        plan_select(&schema, &Some(predicate))
    };
    for condition in [
        "a = RANDOM()",
        "a = ABS(RANDOM())",
        "a = CAST(RANDOM() AS INTEGER)",
        "b = 1",
    ] {
        let plan = plan_of(condition);
        assert!(matches!(plan, ScanPlan::SeqScan), "{condition}: {plan:?}");
    }
    for condition in ["a = 1", "a = 1.0", "a = '1'"] {
        let plan = plan_of(condition);
        assert!(!plan.covers_where(), "{condition}");
        assert_eq!(
            citadel_sql::planner::describe_plan(&plan, &schema),
            "USING PRIMARY KEY PREFIX (a = 1)",
            "{condition}"
        );
    }

    conn.execute("CREATE TABLE names (a TEXT COLLATE NOCASE, b INTEGER, PRIMARY KEY (a,b))")
        .unwrap();
    let schema = conn.table_schema("names").unwrap();
    let predicate = Some(citadel_sql::parser::parse_sql_expr("a = 'x'").unwrap());
    // The logical equality index supports NOCASE; the raw primary tree does not.
    assert_eq!(schema.indices.len(), 1);
    let index = &schema.indices[0];
    assert!(index.unique && index.is_full_column_btree(&schema.primary_key_columns));
    assert_eq!(index.collation_at(0), Collation::NoCase);
    let logical_index = &index.name;
    let plan = plan_select(&schema, &predicate);
    assert!(matches!(
        &plan,
        ScanPlan::IndexScan { index_name, .. } if index_name == logical_index
    ));
    let mut without_equality_index = schema.clone();
    without_equality_index.indices.clear();
    assert!(matches!(
        plan_select(&without_equality_index, &predicate),
        ScanPlan::SeqScan
    ));
}

#[test]
fn two_column_prefix_rechecks_a_missing_middle_component() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for predicate in [
        "src = 42 AND dst = 5",
        "src = 42 AND kind = 'other'",
        "src = 42 AND kind = 'edge'",
    ] {
        let rows = conn
            .query(&format!(
                "SELECT dst FROM edges WHERE {predicate} ORDER BY dst"
            ))
            .unwrap();
        let reference = conn
            .query(&format!(
                "SELECT dst FROM edges WHERE {} ORDER BY dst",
                predicate.replace("src =", "src + 0 =")
            ))
            .unwrap();
        assert_eq!(rows.rows, reference.rows, "{predicate}");
    }
}

#[test]
fn selective_unique_index_precedes_a_primary_key_prefix() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE accounts (tenant INTEGER, id INTEGER, email TEXT, \
         PRIMARY KEY (tenant, id))",
    )
    .unwrap();
    conn.execute("CREATE UNIQUE INDEX accounts_email ON accounts (email)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for id in 0..256 {
        conn.execute_params(
            "INSERT INTO accounts VALUES (1, $1, $2)",
            &[
                Value::Integer(id),
                Value::Text(format!("user{id:03}@example.test").into()),
            ],
        )
        .unwrap();
    }
    conn.execute("INSERT INTO accounts VALUES (2, 0, 'neighbor@example.test')")
        .unwrap();
    conn.execute("COMMIT").unwrap();

    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        if let Some(begin) = begin {
            conn.execute(begin).unwrap();
        }
        let measurement = db.measure_scans();
        let rows = conn
            .query(
                "SELECT id FROM accounts \
                 WHERE tenant = 1 AND email = 'user255@example.test'",
            )
            .unwrap()
            .rows;
        assert_eq!(rows, vec![vec![Value::Integer(255)]]);
        assert!(
            measurement.rows_scanned() <= 2,
            "selective lookup scanned {} rows",
            measurement.rows_scanned()
        );
        drop(measurement);
        assert!(conn
            .query(
                "SELECT id FROM accounts \
                 WHERE tenant = 1 AND email = 'neighbor@example.test'",
            )
            .unwrap()
            .rows
            .is_empty());
        let schema = conn.table_schema("accounts").unwrap();
        let predicate = Some(
            citadel_sql::parser::parse_sql_expr("tenant = 1 AND email = 'user255@example.test'")
                .unwrap(),
        );
        assert!(matches!(
            plan_select(&schema, &predicate),
            ScanPlan::IndexScan { index_name, is_unique: true, .. }
                if index_name == "accounts_email"
        ));
        if begin.is_some() {
            conn.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn fully_covered_primary_key_prefix_keeps_limits_bounded_with_redundant_indexes() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute("CREATE INDEX edges_src ON edges (src)")
        .unwrap();
    conn.execute("CREATE INDEX edges_src_dst ON edges (src, dst)")
        .unwrap();
    for (mode, begin) in [None, Some("BEGIN READ ONLY"), Some("BEGIN")]
        .into_iter()
        .enumerate()
    {
        let src = 42 + mode;
        if let Some(begin) = begin {
            conn.execute(begin).unwrap();
        }
        for (condition, expected) in [
            (format!("src = {src}"), vec![0, 1, 2]),
            (format!("src = {src} AND dst = 5"), vec![5]),
            (format!("5 = dst AND {src} = src"), vec![5]),
        ] {
            let measurement = db.measure_scans();
            let rows = conn
                .query(&format!("SELECT dst FROM edges WHERE {condition} LIMIT 3"))
                .unwrap()
                .rows;
            assert_eq!(
                rows,
                expected
                    .iter()
                    .map(|id| vec![Value::Integer(*id)])
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                measurement.rows_scanned(),
                expected.len() as u64,
                "transaction mode: {begin:?}; predicate: {condition}"
            );
            drop(measurement);
            let schema = conn.table_schema("edges").unwrap();
            let predicate = Some(citadel_sql::parser::parse_sql_expr(&condition).unwrap());
            let plan = plan_select(&schema, &predicate);
            assert!(matches!(plan, ScanPlan::PkPrefixScan { .. }));
            assert!(!plan.covers_where());
        }
        if begin.is_some() {
            conn.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn residual_or_duplicate_conjuncts_do_not_promote_primary_key_prefixes() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE items (tenant INTEGER, id INTEGER, seq INTEGER, body TEXT, \
         PRIMARY KEY (tenant, id, seq))",
    )
    .unwrap();
    conn.execute("CREATE INDEX items_tenant ON items (tenant)")
        .unwrap();
    conn.execute("CREATE INDEX items_tenant_id ON items (tenant, id)")
        .unwrap();
    let schema = conn.table_schema("items").unwrap();
    for condition in [
        "tenant = 1 AND tenant = 1",
        "tenant = 1 AND tenant = 2",
        "tenant = 1 AND id = 7 AND id = 7",
        "tenant = 1 AND body = 'selected'",
        "tenant = 1 AND id > 3 AND body = 'selected'",
        "tenant = 1 AND seq > 2",
        "tenant = 1 AND TRUE",
    ] {
        let predicate = Some(citadel_sql::parser::parse_sql_expr(condition).unwrap());
        assert!(
            matches!(plan_select(&schema, &predicate), ScanPlan::IndexScan { .. }),
            "{condition}"
        );
    }
    // A bound on the key column after the prefix is no residual, and neither is an equality
    // with a computed constant: the prefix holds them, and with them the whole condition.
    for (condition, described) in [
        (
            "tenant = CAST(1 AS INTEGER)",
            "USING PRIMARY KEY PREFIX (tenant = 1)",
        ),
        (
            "tenant = 1 AND id = ABS(7)",
            "USING PRIMARY KEY PREFIX (tenant = 1, id = 7)",
        ),
        (
            "tenant = 1 AND id = 7 AND seq > 2",
            "USING PRIMARY KEY PREFIX (tenant = 1, id = 7, seq > 2)",
        ),
        (
            "tenant = 1 AND id > 3",
            "USING PRIMARY KEY PREFIX (tenant = 1, id > 3)",
        ),
    ] {
        let predicate = Some(citadel_sql::parser::parse_sql_expr(condition).unwrap());
        let plan = plan_select(&schema, &predicate);
        assert_eq!(
            citadel_sql::planner::describe_plan(&plan, &schema),
            described,
            "{condition}"
        );
    }
}

#[test]
fn repeated_primary_key_columns_do_not_hide_residual_predicates() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE items (a INTEGER, z INTEGER, email TEXT, PRIMARY KEY (a, z))")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX items_email ON items (email)")
        .unwrap();
    let mut schema = conn.table_schema("items").unwrap();
    schema.primary_key_columns = vec![0, 0, 1];
    let predicate = Some(
        citadel_sql::parser::parse_sql_expr("a = 1 AND email = 'selected@example.test'").unwrap(),
    );
    assert!(matches!(
        plan_select(&schema, &predicate),
        ScanPlan::IndexScan { index_name, .. } if index_name == "items_email"
    ));
}

fn setup_prefix_mutation(conn: &Connection<'_>) {
    conn.execute(
        "CREATE TABLE items (tenant INTEGER, id INTEGER, enabled BOOLEAN, body TEXT, \
         PRIMARY KEY (tenant, id))",
    )
    .unwrap();
    conn.execute("BEGIN").unwrap();
    for tenant in 0..3 {
        for id in 0..4 {
            conn.execute_params(
                "INSERT INTO items VALUES ($1, $2, $3, 'original')",
                &[
                    Value::Integer(tenant),
                    Value::Integer(id),
                    Value::Boolean(id % 2 == 1),
                ],
            )
            .unwrap();
        }
    }
    conn.execute("COMMIT").unwrap();
}

fn mutation_rows(conn: &Connection<'_>) -> Vec<Vec<Value>> {
    conn.query("SELECT tenant, id, enabled, body FROM items ORDER BY tenant, id")
        .unwrap()
        .rows
}

fn assert_prefix_mutation_plan(conn: &Connection<'_>, statement: &str) {
    let schema = conn.table_schema("items").unwrap();
    let predicate =
        Some(citadel_sql::parser::parse_sql_expr("tenant = 1 AND enabled = TRUE").unwrap());
    let plan = plan_select(&schema, &predicate);
    assert!(matches!(plan, ScanPlan::PkPrefixScan { .. }));
    assert!(!plan.covers_where());
    let rows = conn.query(&format!("EXPLAIN {statement}")).unwrap().rows;
    assert!(matches!(
        &rows[0][0],
        Value::Text(line) if line.contains("USING PRIMARY KEY PREFIX (tenant = 1)")
    ));
}

#[test]
fn partial_primary_key_updates_recheck_residuals_and_preserve_neighboring_keys() {
    for explicit_transaction in [false, true] {
        let db = database();
        let conn = Connection::open(&db).unwrap();
        setup_prefix_mutation(&conn);
        let original = mutation_rows(&conn);
        if explicit_transaction {
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO items VALUES (1, 5, TRUE, 'original')")
                .unwrap();
            conn.execute("SAVEPOINT before_update").unwrap();
        }
        let before_update = mutation_rows(&conn);
        let statement = "UPDATE items SET id = id + 10, body = 'updated' \
                         WHERE tenant = 1 AND enabled = TRUE \
                         RETURNING tenant, id, enabled, body";
        assert_prefix_mutation_plan(&conn, statement);
        let mut expected = before_update.clone();
        let mut returned = Vec::new();
        for row in &mut expected {
            if row[0] == Value::Integer(1) && row[2] == Value::Boolean(true) {
                let Value::Integer(id) = &mut row[1] else {
                    panic!("expected integer primary key");
                };
                *id += 10;
                row[3] = Value::Text("updated".into());
                returned.push(row.clone());
            }
        }
        expected.sort_by_key(|row| match (&row[0], &row[1]) {
            (Value::Integer(tenant), Value::Integer(id)) => (*tenant, *id),
            _ => panic!("expected integer primary key"),
        });
        let measurement = db.measure_scans();
        assert_eq!(conn.query(statement).unwrap().rows, returned);
        assert_eq!(
            measurement.rows_scanned(),
            before_update
                .iter()
                .filter(|row| row[0] == Value::Integer(1))
                .count() as u64
        );
        drop(measurement);
        assert_eq!(mutation_rows(&conn), expected);
        if explicit_transaction {
            conn.execute("ROLLBACK TO before_update").unwrap();
            assert_eq!(mutation_rows(&conn), before_update);
            conn.execute("ROLLBACK").unwrap();
            assert_eq!(mutation_rows(&conn), original);
        } else {
            assert_eq!(mutation_rows(&Connection::open(&db).unwrap()), expected);
        }
    }
}

#[test]
fn partial_primary_key_deletes_recheck_residuals_and_preserve_neighboring_keys() {
    for explicit_transaction in [false, true] {
        let db = database();
        let conn = Connection::open(&db).unwrap();
        setup_prefix_mutation(&conn);
        let original = mutation_rows(&conn);
        if explicit_transaction {
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO items VALUES (1, 5, TRUE, 'original')")
                .unwrap();
            conn.execute("SAVEPOINT before_delete").unwrap();
        }
        let before_delete = mutation_rows(&conn);
        let statement = "DELETE FROM items WHERE tenant = 1 AND enabled = TRUE \
                         RETURNING tenant, id, enabled, body";
        assert_prefix_mutation_plan(&conn, statement);
        let (returned, expected): (Vec<_>, Vec<_>) = before_delete
            .iter()
            .cloned()
            .partition(|row| row[0] == Value::Integer(1) && row[2] == Value::Boolean(true));
        let measurement = db.measure_scans();
        assert_eq!(conn.query(statement).unwrap().rows, returned);
        assert_eq!(
            measurement.rows_scanned(),
            before_delete
                .iter()
                .filter(|row| row[0] == Value::Integer(1))
                .count() as u64
        );
        drop(measurement);
        assert_eq!(mutation_rows(&conn), expected);
        if explicit_transaction {
            conn.execute("ROLLBACK TO before_delete").unwrap();
            assert_eq!(mutation_rows(&conn), before_delete);
            conn.execute("ROLLBACK").unwrap();
            assert_eq!(mutation_rows(&conn), original);
        } else {
            assert_eq!(mutation_rows(&Connection::open(&db).unwrap()), expected);
        }
    }
}

#[test]
fn prefix_result_cache_is_snapshot_bound_and_never_reused_by_writers() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let sql = "SELECT dst FROM edges WHERE src = $1 LIMIT 3";
    let params = [Value::Integer(42)];
    // The second execution is the one whose result is kept.
    let [_, expected] = std::array::from_fn(|_| {
        let cold = db.measure_scans();
        let rows = conn.query_params(sql, &params).unwrap().rows;
        assert_eq!(cold.rows_scanned(), 3);
        rows
    });
    for begin in [None, Some("BEGIN READ ONLY")] {
        if let Some(begin) = begin {
            conn.execute(begin).unwrap();
        }
        let hit = db.measure_scans();
        assert_eq!(conn.query_params(sql, &params).unwrap().rows, expected);
        assert_eq!(
            hit.rows_scanned(),
            0,
            "same read snapshot should reuse its result"
        );
        drop(hit);
        if begin.is_some() {
            conn.execute("COMMIT").unwrap();
        }
    }
    conn.execute("BEGIN").unwrap();
    let writer = db.measure_scans();
    assert_eq!(conn.query_params(sql, &params).unwrap().rows, expected);
    assert_eq!(
        writer.rows_scanned(),
        3,
        "writer must evaluate its own visible rows"
    );
    drop(writer);
    conn.execute("INSERT INTO edges VALUES (42,-1,'edge','new')")
        .unwrap();
    let writer = db.measure_scans();
    assert_eq!(
        conn.query_params(sql, &params).unwrap().rows,
        vec![
            vec![Value::Integer(-1)],
            vec![Value::Integer(0)],
            vec![Value::Integer(1)]
        ]
    );
    assert_eq!(writer.rows_scanned(), 3);
    drop(writer);
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(conn.query_params(sql, &params).unwrap().rows, expected);
}
