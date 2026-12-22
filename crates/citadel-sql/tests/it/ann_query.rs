use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, ExecutionResult, SqlError, Value};

fn create_db(dir: &std::path::Path) -> citadel::Database {
    let db_path = dir.join("test.db");
    DatabaseBuilder::new(db_path)
        .passphrase(b"test-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap()
}

fn seed(conn: &Connection<'_>) {
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(3))")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, '[1.0, 0.0, 0.0]'::VECTOR(3))")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (2, '[0.0, 1.0, 0.0]'::VECTOR(3))")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (3, '[0.0, 0.0, 1.0]'::VECTOR(3))")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (4, '[0.9, 0.1, 0.0]'::VECTOR(3))")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (5, '[1.0, 1.0, 1.0]'::VECTOR(3))")
        .unwrap();
}

#[test]
fn vector_topk_materializes_referenced_virtual_columns_for_hits_and_tail() {
    for indexed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE t (
                id INTEGER PRIMARY KEY,
                category INTEGER,
                a INTEGER,
                v VECTOR(2),
                g INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL,
                h INTEGER GENERATED ALWAYS AS (id + category) VIRTUAL
            )",
        )
        .unwrap();
        if indexed {
            conn.execute(
                "CREATE INDEX ix_v ON t USING ann (v)
                 WITH (metric = 'l2', filters = 'category')",
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO t (id, category, a, v) VALUES
             (1, 1, 9223372036854775807, '[0, 0]'::VECTOR(2)),
             (2, 1, 9223372036854775807, '[1, 0]'::VECTOR(2)),
             (3, 1, 9223372036854775807, '[2, 0]'::VECTOR(2)),
             (4, 1, 9223372036854775807, '[3, 0]'::VECTOR(2))",
        )
        .unwrap();

        for (tail, expected) in [(false, [2, 3]), (true, [5, 6])] {
            if tail {
                conn.execute(
                    "INSERT INTO t (id, category, a, v) VALUES
                     (5, 1, 9223372036854775807, '[0.25, 0]'::VECTOR(2))",
                )
                .unwrap();
                if indexed {
                    assert!(conn.ann_cache_status("t", "v").unwrap().is_some());
                }
            }
            for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
                if let Some(begin) = begin {
                    conn.execute(begin).unwrap();
                }
                let sql = "SELECT id, h FROM t WHERE category = 1 AND h > 2
                           ORDER BY v <-> '[0, 0]'::VECTOR(2) LIMIT 1";
                let expected = vec![expected.map(Value::Integer).to_vec()];
                assert_eq!(conn.query(sql).unwrap().rows, expected);
                assert_eq!(
                    conn.prepare(sql).unwrap().query_collect(&[]).unwrap().rows,
                    expected
                );
                if indexed && begin.is_none() {
                    assert!(conn.ann_cache_status("t", "v").unwrap().is_some());
                }
                let empty = "SELECT id FROM t WHERE category = 1 AND h < 0
                             ORDER BY v <-> '[0, 0]'::VECTOR(2) LIMIT 1";
                assert!(conn.query(empty).unwrap().rows.is_empty());
                let demanded = "SELECT g FROM t WHERE category = 1
                                ORDER BY v <-> '[0, 0]'::VECTOR(2) LIMIT 1";
                assert!(matches!(
                    conn.query(demanded),
                    Err(SqlError::IntegerOverflow)
                ));
                assert!(matches!(
                    conn.prepare(demanded).unwrap().query_collect(&[]),
                    Err(SqlError::IntegerOverflow)
                ));
                if begin.is_some() {
                    conn.execute("ROLLBACK").unwrap();
                }
            }
        }
    }
}

#[test]
fn ann_orders_float32_score_ties_by_the_sql_distance() {
    for (metric, operator, query, farther, closer) in [
        ("l2", "<->", "[0,0]", "[1,0.001]", "[1,0.00099]"),
        ("inner", "<#>", "[1,1]", "[1,0]", "[1,0.00000001]"),
        ("cosine", "<=>", "[1,0]", "[0.00000001,1]", "[0.00000002,1]"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(2), category INTEGER)")
            .unwrap();
        // A large tied prefix precedes the actual nearest row. Include one
        // distracting row for the pushed filter and another for the residual.
        for id in 1..=9 {
            let vector = if id >= 7 { closer } else { farther };
            let category = if id == 8 { 0 } else { 1 };
            conn.execute(&format!(
                "INSERT INTO t VALUES ({id}, '{vector}'::VECTOR(2), {category})"
            ))
            .unwrap();
        }
        let distance = format!("v {operator} '{query}'::VECTOR(2)");
        let statements: Vec<_> = ["", "WHERE category=1 AND id<>7"]
            .iter()
            .flat_map(|predicate| {
                ["LIMIT 1", "LIMIT 2 OFFSET 1", "LIMIT 9"].map(|limit| {
                    format!("SELECT id, {distance} FROM t {predicate} ORDER BY {distance} {limit}")
                })
            })
            .collect();
        let expected: Vec<_> = statements
            .iter()
            .map(|sql| conn.query(sql).unwrap().rows)
            .collect();
        assert_eq!(expected[0][0][0], Value::Integer(7));
        assert_eq!(expected[3][0][0], Value::Integer(9));
        conn.execute(&format!(
            "CREATE INDEX ix ON t USING ann (v) WITH (metric='{metric}', filters='category')"
        ))
        .unwrap();
        for (sql, rows) in statements.iter().zip(expected) {
            assert_eq!(conn.query(sql).unwrap().rows, rows, "{sql}");
        }
        assert!(conn.ann_cache_status("t", "v").unwrap().is_some());
    }
}

#[test]
fn ann_rechecks_distinct_scores_that_can_reverse_sql_order() {
    for (metric, op, dim, query, vectors, winner) in [
        (
            "l2",
            "<->",
            7,
            "[0,0,0,0,0,0,0]",
            // The third row sorts beyond the first two index candidates.
            // The L2 kernel loses low-order squared terms on the first two rows.
            [
                "[1,0.00022,0.00022,0.00022,0.00022,0.00022,0.00022]",
                "[0.00045,0,1,0.00022,0.00022,0.00022,0.00022]",
                "[0.00045,0,0,0,0,0,1]",
            ],
            3,
        ),
        (
            "cosine",
            "<=>",
            3,
            "[1,0.45,0.72]",
            // Normalizing the original f32 vectors changes the order of these
            // two distinct (non-tied) index scores.
            [
                "[0.30412063,0.13381341,0.21896668]",
                "[1.1155032,0.4908228,0.80316234]",
                "[0,1,0]",
            ],
            2,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        conn.execute(&format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR({dim}))"
        ))
        .unwrap();
        for (i, vector) in vectors.iter().enumerate() {
            conn.execute(&format!(
                "INSERT INTO t VALUES ({}, '{vector}'::VECTOR({dim}))",
                i + 1
            ))
            .unwrap();
        }
        let distance = format!("v {op} '{query}'::VECTOR({dim})");
        let queries = ["", "WHERE id <> 99"].map(|predicate| {
            format!("SELECT id, {distance} FROM t {predicate} ORDER BY {distance} LIMIT 1")
        });
        let references = queries.each_ref().map(|q| conn.query(q).unwrap().rows);
        assert_eq!(references[0][0][0], Value::Integer(winner));
        conn.execute(&format!(
            "CREATE INDEX ix ON t USING ann(v) WITH (metric='{metric}')"
        ))
        .unwrap();
        for (q, expected) in queries.iter().zip(references) {
            assert_eq!(conn.query(q).unwrap().rows, expected, "{q}");
        }
    }
}

#[test]
fn ann_merges_snapshot_and_tail_using_the_same_sql_precision() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(2))")
        .unwrap();
    conn.execute(
        "INSERT INTO t VALUES (1,'[1,0.001]'::VECTOR(2)), (2,'[2,2]'::VECTOR(2)),
        (3,'[3,3]'::VECTOR(2)), (4,'[4,4]'::VECTOR(2))",
    )
    .unwrap();
    conn.execute("CREATE INDEX ix ON t USING ann (v) WITH (metric='l2')")
        .unwrap();
    let sql =
        "SELECT id, v <-> '[0,0]'::VECTOR(2) FROM t ORDER BY v <-> '[0,0]'::VECTOR(2) LIMIT 2";
    assert_eq!(conn.query(sql).unwrap().rows[0][0], Value::Integer(1));
    conn.execute("INSERT INTO t VALUES (5,'[1,0.00099]'::VECTOR(2))")
        .unwrap();
    assert!(conn.ann_cache_status("t", "v").unwrap().is_some());
    let ranked = conn.query(sql).unwrap().rows;
    // Force ordinary SQL sorting to provide an independent f64 oracle.
    let exact = conn
        .query(&sql.replace(" LIMIT 2", ", id LIMIT 2"))
        .unwrap()
        .rows;
    assert_eq!(exact[0][0], Value::Integer(5));
    assert_eq!(ranked, exact);
}

#[test]
fn order_by_l2_limit_returns_top_k() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn);
    let qr = match conn
        .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 3")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!("expected query result"),
    };
    let ids: Vec<i64> = qr
        .rows
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("expected Integer, got {other:?}"),
        })
        .collect();
    assert_eq!(ids[0], 1, "closest to [1,0,0] is itself (id=1)");
    assert_eq!(ids[1], 4, "next closest is [0.9, 0.1, 0]");
    assert_eq!(ids.len(), 3);
}

#[test]
fn order_by_cosine_limit_returns_top_k() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn);
    let qr = match conn
        .execute("SELECT id FROM t ORDER BY v <=> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 2")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    let ids: Vec<i64> = qr
        .rows
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            _ => panic!(),
        })
        .collect();
    assert_eq!(ids[0], 1);
    assert_eq!(ids[1], 4);
}

#[test]
fn order_by_inner_product_limit_returns_top_k() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn);
    let qr = match conn
        .execute("SELECT id FROM t ORDER BY v <#> '[1.0, 1.0, 1.0]'::VECTOR(3) LIMIT 1")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    let ids: Vec<i64> = qr
        .rows
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            _ => panic!(),
        })
        .collect();
    assert_eq!(ids[0], 5, "highest IP with [1,1,1] is [1,1,1] itself");
}

#[test]
fn select_distance_column_returns_real() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn);
    let qr = match conn
        .execute("SELECT id, v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) AS d FROM t ORDER BY d LIMIT 2")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    assert_eq!(qr.rows.len(), 2);
    let d0 = match &qr.rows[0][1] {
        Value::Real(r) => *r,
        other => panic!("expected Real, got {other:?}"),
    };
    assert!(d0 < 0.5, "closest distance should be small, got {d0}");
}

#[test]
fn order_by_distance_works_without_ann_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn);
    let qr = match conn
        .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 5")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    assert_eq!(qr.rows.len(), 5);
}

#[test]
fn insert_after_index_build_is_served_by_tail_merge() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn);
    conn.execute("CREATE INDEX ix_v ON t USING ann (v) WITH (metric = 'l2')")
        .unwrap();

    let _ = conn
        .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 1")
        .unwrap();
    assert!(
        conn.ann_cache_status("t", "v").unwrap().is_some(),
        "cache should be populated"
    );

    // A pure append (99 > seeded max) is retained, then served by the tail merge.
    conn.execute("INSERT INTO t VALUES (99, '[1.0, 0.0, 0.0]'::VECTOR(3))")
        .unwrap();
    assert!(
        conn.ann_cache_status("t", "v").unwrap().is_some(),
        "auto-commit append should retain the ANN cache for the tail merge"
    );

    let qr = match conn
        .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 2")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    let ids: Vec<i64> = qr
        .rows
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            _ => panic!(),
        })
        .collect();
    assert!(
        ids.contains(&99),
        "tail merge must surface the post-INSERT row (got {ids:?})"
    );
}

#[test]
fn ann_in_write_txn_scans_live_view_not_stale_cache() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(3))")
        .unwrap();
    conn.execute("CREATE INDEX ix_v ON t USING ann (v) WITH (metric = 'l2')")
        .unwrap();
    for (id, vec) in [
        (1, "[1.0, 0.0, 0.0]"),
        (2, "[0.0, 1.0, 0.0]"),
        (3, "[0.0, 0.0, 1.0]"),
        (4, "[0.9, 0.1, 0.0]"),
        (5, "[1.0, 1.0, 1.0]"),
    ] {
        conn.execute(&format!("INSERT INTO t VALUES ({id}, '{vec}'::VECTOR(3))"))
            .unwrap();
    }

    // Prime the cache via the read path.
    let _ = conn
        .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 1")
        .unwrap();
    assert!(
        conn.ann_cache_status("t", "v").unwrap().is_some(),
        "read-path query caches the index"
    );

    conn.execute("BEGIN").unwrap();
    // Uncommitted closest row: ANN must stream the live view, not the stale cache.
    conn.execute("INSERT INTO t VALUES (6, '[0.99, 0.0, 0.0]'::VECTOR(3))")
        .unwrap();
    let qr = match conn
        .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 3")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    conn.execute("COMMIT").unwrap();

    let ids: Vec<i64> = qr
        .rows
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            _ => panic!(),
        })
        .collect();
    assert_eq!(
        ids,
        vec![1, 6, 4],
        "in-txn ANN sees uncommitted id=6 in distance order"
    );
}

#[test]
fn rollback_keeps_cache_intact() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn);
    conn.execute("CREATE INDEX ix_v ON t USING ann (v) WITH (metric = 'l2')")
        .unwrap();
    let _ = conn
        .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 1")
        .unwrap();
    assert!(conn.ann_cache_status("t", "v").unwrap().is_some());

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES (99, '[0.5, 0.5, 0.0]'::VECTOR(3))")
        .unwrap();
    conn.execute("DELETE FROM t WHERE id = 1").unwrap();
    conn.execute("ROLLBACK").unwrap();
    // The next commit invalidates the caches of the tables that are marked as changed.
    conn.execute("CREATE TABLE other (id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO other VALUES (1)").unwrap();
    assert!(
        conn.ann_cache_status("t", "v").unwrap().is_some(),
        "rolled-back DML must not invalidate the cache"
    );
}

#[test]
fn explicit_commit_append_is_retained_for_tail_merge() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn);
    conn.execute("CREATE INDEX ix_v ON t USING ann (v) WITH (metric = 'l2')")
        .unwrap();
    let _ = conn
        .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 1")
        .unwrap();
    assert!(conn.ann_cache_status("t", "v").unwrap().is_some());

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES (99, '[1.0, 0.0, 0.0]'::VECTOR(3))")
        .unwrap();
    conn.execute("COMMIT").unwrap();
    assert!(
        conn.ann_cache_status("t", "v").unwrap().is_some(),
        "a committed pure append is retained (served by the tail merge), not evicted"
    );

    // The retained cache must still surface the appended row via the tail merge.
    let qr = match conn
        .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 2")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    let ids: Vec<i64> = qr
        .rows
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            _ => panic!(),
        })
        .collect();
    assert!(
        ids.contains(&99),
        "appended row must be visible (got {ids:?})"
    );
}

#[test]
fn ann_query_survives_close_and_reopen_with_passphrase() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");

    let initial_ids: Vec<i64> = {
        let db = DatabaseBuilder::new(&db_path)
            .passphrase(b"test-passphrase")
            .argon2_profile(Argon2Profile::Iot)
            .create()
            .unwrap();
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(3))")
            .unwrap();
        for (id, vec) in [
            (1, "[1.0, 0.0, 0.0]"),
            (2, "[0.0, 1.0, 0.0]"),
            (3, "[0.0, 0.0, 1.0]"),
            (4, "[0.9, 0.1, 0.0]"),
            (5, "[1.0, 1.0, 1.0]"),
            (6, "[0.95, 0.05, 0.0]"),
        ] {
            conn.execute(&format!("INSERT INTO t VALUES ({id}, '{vec}'::VECTOR(3))"))
                .unwrap();
        }
        conn.execute("CREATE INDEX ix_v ON t USING ann (v) WITH (metric = 'l2')")
            .unwrap();

        let qr = match conn
            .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 3")
            .unwrap()
        {
            ExecutionResult::Query(qr) => qr,
            _ => panic!(),
        };
        qr.rows
            .iter()
            .map(|r| match &r[0] {
                Value::Integer(i) => *i,
                _ => panic!(),
            })
            .collect()
    };

    let db = DatabaseBuilder::new(&db_path)
        .passphrase(b"test-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .open()
        .unwrap();
    assert_eq!(
        db.sql_cache_len(),
        0,
        "freshly-reopened DB starts with an empty shared cache"
    );

    let conn = Connection::open(&db).unwrap();
    let qr = match conn
        .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 3")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    let reopened_ids: Vec<i64> = qr
        .rows
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            _ => panic!(),
        })
        .collect();
    assert_eq!(
        reopened_ids, initial_ids,
        "ANN top-k must be stable across encrypted close/reopen"
    );
    assert_eq!(
        db.sql_cache_len(),
        1,
        "first query after reopen rebuilds the cache"
    );
}

#[test]
fn ann_rejects_wrong_passphrase_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    {
        let db = DatabaseBuilder::new(&db_path)
            .passphrase(b"correct-passphrase")
            .argon2_profile(Argon2Profile::Iot)
            .create()
            .unwrap();
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(2))")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, '[1.0, 0.0]'::VECTOR(2))")
            .unwrap();
    }
    let err = DatabaseBuilder::new(&db_path)
        .passphrase(b"wrong-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .open()
        .expect_err("wrong passphrase must fail to open");
    let lower = format!("{err:?}").to_ascii_lowercase();
    assert!(
        lower.contains("keyfileintegrity")
            || lower.contains("badpassphrase")
            || lower.contains("mac"),
        "expected key-file MAC failure, got {err:?}"
    );
}

#[test]
fn ann_query_on_empty_table_returns_no_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(3))")
        .unwrap();
    conn.execute("CREATE INDEX ix_v ON t USING ann (v) WITH (metric = 'l2')")
        .unwrap();
    // Empty table must return [], not error.
    let qr = match conn
        .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 5")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    assert!(qr.rows.is_empty());
}

#[test]
fn order_by_distance_works_with_ann_index_present() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    seed(&conn);
    conn.execute("CREATE INDEX ix_v ON t USING ann (v) WITH (metric = 'l2')")
        .unwrap();
    let qr = match conn
        .execute("SELECT id FROM t ORDER BY v <-> '[1.0, 0.0, 0.0]'::VECTOR(3) LIMIT 3")
        .unwrap()
    {
        ExecutionResult::Query(qr) => qr,
        _ => panic!(),
    };
    let ids: Vec<i64> = qr
        .rows
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            _ => panic!(),
        })
        .collect();
    assert_eq!(ids[0], 1);
    assert_eq!(ids[1], 4);
}
