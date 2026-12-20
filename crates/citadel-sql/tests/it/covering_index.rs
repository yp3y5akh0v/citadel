use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, ReadBudget, Value};

fn create_db(dir: &std::path::Path) -> citadel::Database {
    let db_path = dir.join("test.db");
    DatabaseBuilder::new(db_path)
        .passphrase(b"test-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap()
}

#[test]
fn covered_projection_round_trips_types() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, val INTEGER, tag TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX t_vt ON t (val, tag)").unwrap();
    conn.execute(&format!(
        "INSERT INTO t VALUES (1, {}, 'alpha'), (2, {}, 'beta'), (3, 7, 'gamma')",
        i64::MAX,
        i64::MIN
    ))
    .unwrap();

    let stmt = conn
        .prepare("SELECT val, tag, id FROM t WHERE val = $1")
        .unwrap();
    let qr = stmt.query_collect(&[Value::Integer(i64::MAX)]).unwrap();
    assert_eq!(
        qr.rows,
        vec![vec![
            Value::Integer(i64::MAX),
            Value::Text("alpha".into()),
            Value::Integer(1),
        ]]
    );
    let qr = stmt.query_collect(&[Value::Integer(i64::MIN)]).unwrap();
    assert_eq!(
        qr.rows,
        vec![vec![
            Value::Integer(i64::MIN),
            Value::Text("beta".into()),
            Value::Integer(2),
        ]]
    );
}

#[test]
fn covered_range_with_rotating_params() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, val INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX t_val ON t (val)").unwrap();
    for id in 1..=20 {
        conn.execute(&format!("INSERT INTO t VALUES ({id}, {})", id * 10))
            .unwrap();
    }

    let stmt = conn
        .prepare("SELECT id FROM t WHERE val >= $1 AND val < $2")
        .unwrap();
    for lo in [30i64, 100, 150] {
        let qr = stmt
            .query_collect(&[Value::Integer(lo), Value::Integer(lo + 30)])
            .unwrap();
        let expect: Vec<i64> = (1..=20)
            .filter(|id| id * 10 >= lo && id * 10 < lo + 30)
            .collect();
        let got: Vec<i64> = qr
            .rows
            .iter()
            .map(|r| match r[0] {
                Value::Integer(v) => v,
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(got, expect);
    }
}

#[test]
fn nocase_component_not_served_folded() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, name TEXT COLLATE NOCASE)")
        .unwrap();
    conn.execute("CREATE INDEX t_name ON t (name)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'MixedCase'), (2, 'lower')")
        .unwrap();

    let stmt = conn.prepare("SELECT name FROM t WHERE name = $1").unwrap();
    let qr = stmt
        .query_collect(&[Value::Text("mixedcase".into())])
        .unwrap();
    // Original casing proves the value came from the base row, not folded key bytes.
    assert_eq!(qr.rows, vec![vec![Value::Text("MixedCase".into())]]);
}

#[test]
fn covered_unique_index_pk_from_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, code TEXT)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX t_code ON t (code)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (10, 'a'), (20, 'b')")
        .unwrap();

    let stmt = conn
        .prepare("SELECT id, code FROM t WHERE code = $1")
        .unwrap();
    let qr = stmt.query_collect(&[Value::Text("b".into())]).unwrap();
    assert_eq!(
        qr.rows,
        vec![vec![Value::Integer(20), Value::Text("b".into())]]
    );
}

#[test]
fn covered_null_component() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, val INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX t_val ON t (val)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, NULL), (2, 5)")
        .unwrap();

    let stmt = conn
        .prepare("SELECT id, val FROM t WHERE val >= $1")
        .unwrap();
    let qr = stmt.query_collect(&[Value::Integer(0)]).unwrap();
    assert_eq!(qr.rows, vec![vec![Value::Integer(2), Value::Integer(5)]]);
}

#[test]
fn covered_sees_dml_between_executes() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, val INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX t_val ON t (val)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 5)").unwrap();

    let stmt = conn.prepare("SELECT id FROM t WHERE val = $1").unwrap();
    assert_eq!(
        stmt.query_collect(&[Value::Integer(5)]).unwrap().rows.len(),
        1
    );
    conn.execute("INSERT INTO t VALUES (2, 5)").unwrap();
    assert_eq!(
        stmt.query_collect(&[Value::Integer(5)]).unwrap().rows.len(),
        2
    );
    conn.execute("UPDATE t SET val = 6 WHERE id = 1").unwrap();
    assert_eq!(
        stmt.query_collect(&[Value::Integer(5)]).unwrap().rows.len(),
        1
    );
    conn.execute("DELETE FROM t WHERE id = 2").unwrap();
    assert_eq!(
        stmt.query_collect(&[Value::Integer(5)]).unwrap().rows.len(),
        0
    );
}

#[test]
fn covered_drop_index_falls_back() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, val INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX t_val ON t (val)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 5), (2, 6)").unwrap();

    let stmt = conn.prepare("SELECT id FROM t WHERE val = $1").unwrap();
    assert_eq!(
        stmt.query_collect(&[Value::Integer(6)]).unwrap().rows.len(),
        1
    );
    conn.execute("DROP INDEX t_val").unwrap();
    assert_eq!(
        stmt.query_collect(&[Value::Integer(6)]).unwrap().rows.len(),
        1
    );
}

#[test]
fn residual_on_non_covered_column_uses_base_path() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, val INTEGER, extra TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX t_val ON t (val)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 5, 'keep'), (2, 5, 'drop')")
        .unwrap();

    let stmt = conn
        .prepare("SELECT id FROM t WHERE val = $1 AND extra = 'keep'")
        .unwrap();
    let qr = stmt.query_collect(&[Value::Integer(5)]).unwrap();
    assert_eq!(qr.rows, vec![vec![Value::Integer(1)]]);
}

#[test]
fn covered_composite_pk_suffix() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE t (a INTEGER NOT NULL, b TEXT NOT NULL, val INTEGER, PRIMARY KEY (a, b))",
    )
    .unwrap();
    conn.execute("CREATE INDEX t_val ON t (val)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'x', 5), (2, 'y', 5), (3, 'z', 6)")
        .unwrap();

    let stmt = conn.prepare("SELECT a, b FROM t WHERE val = $1").unwrap();
    let qr = stmt.query_collect(&[Value::Integer(5)]).unwrap();
    assert_eq!(
        qr.rows,
        vec![
            vec![Value::Integer(1), Value::Text("x".into())],
            vec![Value::Integer(2), Value::Text("y".into())],
        ]
    );
}

#[test]
fn an_index_that_begins_with_an_expression_serves_the_plain_columns_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE people (id INTEGER NOT NULL PRIMARY KEY, name TEXT, age INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO people VALUES (1, 'Ann', 30), (2, 'ANN', 41), (3, 'Bob', 52)")
        .unwrap();
    // Every column a lookup names is the row's key or a plain column of the index, so the
    // index's entries alone answer it.
    let lookups: [(&str, Vec<Vec<Value>>); 4] = [
        (
            "SELECT id, name FROM people WHERE LOWER(name) = 'ann'",
            vec![
                vec![Value::Integer(1), Value::Text("Ann".into())],
                vec![Value::Integer(2), Value::Text("ANN".into())],
            ],
        ),
        (
            "SELECT name, id FROM people WHERE LOWER(name) = 'bob'",
            vec![vec![Value::Text("Bob".into()), Value::Integer(3)]],
        ),
        (
            "SELECT name FROM people WHERE LOWER(name) = 'bob'",
            vec![vec![Value::Text("Bob".into())]],
        ),
        ("SELECT id FROM people WHERE LOWER(name) = 'cat'", vec![]),
    ];
    for unique in ["", "UNIQUE "] {
        conn.execute(&format!(
            "CREATE {unique}INDEX people_name ON people (LOWER(name), name)"
        ))
        .unwrap();
        for (lookup, expected) in &lookups {
            for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
                for prepared in [false, true] {
                    if let Some(begin) = begin {
                        conn.execute(begin).unwrap();
                    }
                    let mut rows = if prepared {
                        conn.prepare(lookup)
                            .unwrap()
                            .query_collect(&[])
                            .unwrap()
                            .rows
                    } else {
                        conn.query(lookup).unwrap().rows
                    };
                    // Entries of one lowered name come in the order of the name's bytes.
                    rows.sort_by_key(|row| format!("{row:?}"));
                    let mut expected = expected.clone();
                    expected.sort_by_key(|row| format!("{row:?}"));
                    assert_eq!(
                        rows, expected,
                        "{lookup}, {unique}index, {begin:?}, prepared={prepared}"
                    );
                    if begin.is_some() {
                        conn.execute("ROLLBACK").unwrap();
                    }
                }
            }
        }
        conn.execute("DROP INDEX people_name").unwrap();
    }
}

#[test]
fn partial_index_not_served_covered() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, val INTEGER, live INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX t_val ON t (val) WHERE live = 1")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 5, 1), (2, 5, 0)")
        .unwrap();

    let stmt = conn
        .prepare("SELECT id FROM t WHERE val = $1 AND live = 1")
        .unwrap();
    let qr = stmt.query_collect(&[Value::Integer(5)]).unwrap();
    assert_eq!(qr.rows, vec![vec![Value::Integer(1)]]);
}

#[test]
fn covered_count_matches_base_semantics() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, val INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX t_val ON t (val)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 5), (2, 5), (3, 6), (4, NULL)")
        .unwrap();

    let stmt = conn
        .prepare("SELECT COUNT(*) FROM t WHERE val = $1")
        .unwrap();
    let qr = stmt.query_collect(&[Value::Integer(5)]).unwrap();
    assert_eq!(qr.rows, vec![vec![Value::Integer(2)]]);

    let stmt = conn
        .prepare("SELECT COUNT(*) FROM t WHERE val >= $1")
        .unwrap();
    let qr = stmt.query_collect(&[Value::Integer(5)]).unwrap();
    assert_eq!(qr.rows, vec![vec![Value::Integer(3)]]);

    let stmt = conn
        .prepare("SELECT COUNT(*) FROM t WHERE val < $1")
        .unwrap();
    let qr = stmt.query_collect(&[Value::Integer(7)]).unwrap();
    assert_eq!(qr.rows, vec![vec![Value::Integer(3)]]);
}

#[test]
fn covered_count_residual_and_error_parity() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, k INTEGER, x INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX t_k ON t (k)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 1, 0), (2, 2, 1)")
        .unwrap();

    let qr = conn
        .query("SELECT COUNT(*) FROM t WHERE k >= 1 AND x = 1")
        .unwrap();
    assert_eq!(qr.rows, vec![vec![Value::Integer(1)]]);

    let err = conn
        .query("SELECT COUNT(*) FROM t WHERE k >= 1 AND 1 / (k - 1) = 0")
        .unwrap_err();
    let _ = err;
}

#[test]
fn covered_count_dup_eq_conjunct_stays_correct() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, k INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX t_k ON t (k)").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 1), (2, 2)").unwrap();

    let qr = conn
        .query("SELECT COUNT(*) FROM t WHERE k = 1 AND k = 2")
        .unwrap();
    assert_eq!(qr.rows, vec![vec![Value::Integer(0)]]);

    let qr = conn.query("SELECT COUNT(*) FROM t WHERE k = NULL").unwrap();
    assert_eq!(qr.rows, vec![vec![Value::Integer(0)]]);
}

#[test]
fn explain_marks_covering_scans() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, val INTEGER, extra TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX t_val ON t (val)").unwrap();

    let qr = conn
        .query("EXPLAIN SELECT id FROM t WHERE val = 5")
        .unwrap();
    let text = format!("{:?}", qr.rows);
    assert!(text.contains("COVERING"), "expected marker in {text}");

    let qr = conn
        .query("EXPLAIN SELECT extra FROM t WHERE val = 5")
        .unwrap();
    let text = format!("{:?}", qr.rows);
    assert!(!text.contains("COVERING"), "unexpected marker in {text}");
}

/// The key of a text or a blob that goes on past a zero byte begins with the whole key of
/// the shorter one. An index answers for each of them alone, in a count, in rows read from
/// its entries and in rows fetched from the table.
#[test]
fn an_index_tells_a_value_from_the_one_that_continues_it_past_a_zero_byte() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, name TEXT, raw BLOB, n INTEGER)",
    )
    .unwrap();
    conn.execute("CREATE INDEX t_name ON t (name)").unwrap();
    conn.execute("CREATE INDEX t_raw ON t (raw)").unwrap();
    let insert = conn
        .prepare("INSERT INTO t VALUES ($1, $2, $3, 0)")
        .unwrap();
    let stored: [(i64, &str, &[u8]); 4] = [
        (1, "a", &[0x0A]),
        (2, "ab", &[0xAB]),
        (3, "ab\0c", &[0xAB, 0x00, 0xCD]),
        (4, "abc", &[0xAB, 0xCD]),
    ];
    for (id, name, raw) in stored {
        insert
            .execute(&[
                Value::Integer(id),
                Value::Text(name.into()),
                Value::Blob(raw.to_vec()),
            ])
            .unwrap();
    }

    // The ids each comparison with the second row's value accepts, in the values' order.
    let accepted: [(&str, &[i64]); 5] = [
        ("=", &[2]),
        ("<=", &[1, 2]),
        ("<", &[1]),
        (">", &[3, 4]),
        (">=", &[2, 3, 4]),
    ];
    let bounds = [
        ("name", Value::Text("ab".into())),
        ("raw", Value::Blob(vec![0xAB])),
    ];
    for (column, bound) in &bounds {
        for (comparison, ids) in accepted {
            let condition = format!("{column} {comparison} $1");
            let found = |select: &str| {
                let statement = conn
                    .prepare(&format!("SELECT {select} FROM t WHERE {condition}"))
                    .unwrap();
                let mut found: Vec<Value> = statement
                    .query_collect(std::slice::from_ref(bound))
                    .unwrap()
                    .rows
                    .into_iter()
                    .map(|mut row| row.swap_remove(0))
                    .collect();
                found.sort();
                found
            };
            let expected: Vec<Value> = ids.iter().map(|&id| Value::Integer(id)).collect();
            assert_eq!(
                found("COUNT(*)"),
                [Value::Integer(ids.len() as i64)],
                "counted, {condition}"
            );
            assert_eq!(found("id"), expected, "from the index, {condition}");
            assert_eq!(found("id + n"), expected, "from the table, {condition}");
        }
    }
}

/// A read for one value, through an index or along the first column of a key, ends where
/// the entries of that value end: it does not go on into a longer value that begins alike.
#[test]
fn a_read_for_a_value_ends_before_the_one_that_continues_it_past_a_zero_byte() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, name TEXT, n INTEGER)",
        "CREATE INDEX t_name ON t (name)",
        "CREATE TABLE parts (name TEXT NOT NULL, part INTEGER NOT NULL, n INTEGER, \
         PRIMARY KEY (name, part))",
    ] {
        conn.execute(sql).unwrap();
    }
    let named = conn.prepare("INSERT INTO t VALUES ($1, $2, 0)").unwrap();
    let part = conn
        .prepare("INSERT INTO parts VALUES ($1, $2, 0)")
        .unwrap();
    for (id, name) in [(1, "a"), (2, "ab"), (3, "ab\0c"), (4, "ab\0d"), (5, "abc")] {
        named
            .execute(&[Value::Integer(id), Value::Text(name.into())])
            .unwrap();
    }
    for (name, number) in [("ab", 1), ("ab", 2), ("ab\0c", 1), ("ab\0c", 2), ("abc", 1)] {
        part.execute(&[Value::Text(name.into()), Value::Integer(number)])
            .unwrap();
    }
    // The statement after a write reloads the catalog; that scan is no query's.
    conn.query("SELECT id FROM t WHERE id = 1").unwrap();

    // The index read visits the entry of 'ab' and the first entry after it, where it ends.
    // The read along the key takes the range of the keys that hold 'ab' and visits no other.
    for (sql, rows, visited) in [
        ("SELECT id + n FROM t WHERE name = $1", 1, 2),
        ("SELECT part + n FROM parts WHERE name = $1", 2, 2),
    ] {
        let statement = conn.prepare(sql).unwrap();
        let scans = db.measure_scans();
        let found = statement
            .query_collect(&[Value::Text("ab".into())])
            .unwrap();
        assert_eq!(found.rows.len(), rows, "{sql}");
        assert_eq!(scans.rows_scanned(), visited, "{sql}");
    }
}

/// A page in the order of an index whose entries hold every column the statement reads is
/// built from the entries: a budget no row of the table fits in lets it through.
#[test]
fn a_page_in_the_order_of_an_index_that_holds_its_columns_reads_no_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE notes (id INTEGER NOT NULL PRIMARY KEY, rank INTEGER NOT NULL, body TEXT, \
         twice INTEGER GENERATED ALWAYS AS (rank * 2) VIRTUAL)",
    )
    .unwrap();
    conn.execute("CREATE INDEX notes_rank ON notes (rank)")
        .unwrap();
    // The note of id `n` has the rank `100 - n` and a body no read below can afford.
    for id in 1..=20 {
        let note = [
            Value::Integer(id),
            Value::Integer(100 - id),
            Value::Text("x".repeat(32_768).into()),
        ];
        conn.execute_params(
            "INSERT INTO notes (id, rank, body) VALUES ($1, $2, $3)",
            &note,
        )
        .unwrap();
    }
    let page = |sql: &str| conn.query_params_bounded(sql, &[], &ReadBudget::new(128, 128));
    let ranked = |ranks: &[i64]| -> Vec<Vec<Value>> {
        ranks
            .iter()
            .map(|&rank| vec![Value::Integer(100 - rank), Value::Integer(rank)])
            .collect()
    };
    for (tail, ranks) in [
        ("rank >= 85 ORDER BY rank LIMIT 3", [85, 86, 87]),
        ("rank >= 85 ORDER BY rank LIMIT 3 OFFSET 2", [87, 88, 89]),
        // The rest of a condition is tested on what the entries hold.
        (
            "rank > 80 AND id % 2 = 0 ORDER BY rank LIMIT 3",
            [82, 84, 86],
        ),
        ("rank >= 85 ORDER BY rank DESC LIMIT 3", [99, 98, 97]),
    ] {
        let sql = format!("SELECT id, rank FROM notes WHERE {tail}");
        assert_eq!(page(&sql).unwrap().rows, ranked(&ranks), "{tail}");
    }
    // A column the index lacks, stored or computed, sends the page to the table's rows.
    for column in ["body", "twice"] {
        let sql = format!("SELECT {column} FROM notes WHERE rank >= 85 ORDER BY rank LIMIT 1");
        assert!(page(&sql).is_err(), "{column}");
    }
}

#[test]
fn explain_marks_a_page_read_from_its_index_alone() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, val INTEGER, extra TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX t_val ON t (val)").unwrap();
    for (page, covering) in [
        ("SELECT id FROM t WHERE val >= 5 ORDER BY val LIMIT 3", true),
        (
            "SELECT id FROM t WHERE val >= 5 ORDER BY val DESC LIMIT 3",
            true,
        ),
        (
            "SELECT extra FROM t WHERE val >= 5 ORDER BY val LIMIT 3",
            false,
        ),
        // Sorted by another column, the page is every row the index names.
        (
            "SELECT val FROM t WHERE val >= 5 ORDER BY id LIMIT 3",
            false,
        ),
    ] {
        let plan = conn.query(&format!("EXPLAIN {page}")).unwrap();
        let text = format!("{:?}", plan.rows);
        assert_eq!(text.contains("COVERING"), covering, "{page}: {text}");
    }
}

/// How a statement with a subquery reads is settled only once the subquery is resolved, so
/// none is said to read its index alone.
#[test]
fn explain_marks_no_statement_with_a_subquery_as_covering() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, val INTEGER, extra TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX t_val ON t (val)").unwrap();
    let extra = Value::Text("x".repeat(32_768).into());
    conn.execute_params("INSERT INTO t VALUES (1, 5, $1)", &[extra])
        .unwrap();
    for statement in [
        "SELECT id FROM t WHERE val = 5 AND id > (SELECT 0)",
        "SELECT id, (SELECT COUNT(*) FROM t AS u WHERE u.val = t.val) FROM t \
         WHERE val >= 5 ORDER BY val LIMIT 3",
    ] {
        let plan = conn.query(&format!("EXPLAIN {statement}")).unwrap();
        let text = format!("{:?}", plan.rows);
        assert!(!text.contains("COVERING"), "{statement}: {text}");
        // Each reads the row its index entry names, which no such budget affords.
        let read = conn.query_params_bounded(statement, &[], &ReadBudget::new(128, 128));
        assert!(read.is_err(), "{statement}");
    }
}
