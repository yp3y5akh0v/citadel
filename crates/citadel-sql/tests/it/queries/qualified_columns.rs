//! A qualified column must name a source of its query or of a query around
//! it. An aliased table is visible only by its alias.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{executor, parser, schema::SchemaManager, Connection, SqlError, Value};

fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"qualified-columns")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// t: (1, 10), (2, 20); u: (1, 100).
fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, a INTEGER)",
        "CREATE TABLE u (id INTEGER NOT NULL PRIMARY KEY, b INTEGER)",
        "INSERT INTO t VALUES (1, 10), (2, 20)",
        "INSERT INTO u VALUES (1, 100)",
    ] {
        conn.execute(sql).unwrap();
    }
}

fn ints(rows: &[&[i64]]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|row| row.iter().map(|&value| Value::Integer(value)).collect())
        .collect()
}

#[test]
fn a_qualifier_that_names_no_source_is_rejected_on_every_path() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "SELECT nope.a FROM t",
        "SELECT t.a FROM t AS x",
        "SELECT id FROM t WHERE nope.a = 1",
        "SELECT id FROM t ORDER BY nope.id",
        "SELECT a, COUNT(*) FROM t GROUP BY nope.a",
        "SELECT (SELECT nope.b FROM u) FROM t",
        "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.b = nope.a)",
        "SELECT t.a FROM t JOIN u AS x ON t.id = x.id WHERE u.b > 0",
        "UPDATE t SET a = nope.a",
        "DELETE FROM t WHERE nope.a = 1",
        "INSERT INTO t SELECT nope.id, 1 FROM u",
        "CREATE VIEW v AS SELECT nope.a FROM t",
    ] {
        for (path, result) in [
            ("execute", conn.execute(sql).map(drop)),
            ("prepare", conn.prepare(sql).map(drop)),
            ("batch", conn.execute_batch(sql).map(drop)),
        ] {
            assert!(
                matches!(&result, Err(SqlError::ColumnNotFound(name)) if name.contains('.')),
                "{path}: {sql}: {result:?}"
            );
        }
    }
    assert_eq!(
        conn.query("SELECT id, a FROM t ORDER BY id").unwrap().rows,
        ints(&[&[1, 10], &[2, 20]])
    );
}

#[test]
fn a_qualifier_is_checked_in_every_part_of_an_expression() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let window = |argument: &str, partition: &str, order: &str, start: &str, end: &str| {
        format!(
            "SUM({argument}) OVER (PARTITION BY {partition} ORDER BY {order} \
             ROWS BETWEEN {start} PRECEDING AND {end} FOLLOWING)"
        )
    };
    for expr in [
        "nope.a + 1",
        "1 + nope.a",
        "-nope.a",
        "nope.a IS NULL",
        "nope.a IS NOT NULL",
        "nope.a IS DISTINCT FROM 1",
        "1 IS DISTINCT FROM nope.a",
        "CAST(nope.a AS TEXT)",
        "nope.a COLLATE NOCASE",
        "ABS(nope.a)",
        "SUM(a) FILTER (WHERE nope.a > 0)",
        "COALESCE(nope.a, 1)",
        "COALESCE(a, nope.a)",
        "ARRAY[nope.a]",
        "ARRAY[a, nope.a]",
        "nope.a IN (1, 2)",
        "a IN (nope.a, 2)",
        "a IN (1, nope.a)",
        "nope.a BETWEEN 1 AND 2",
        "a BETWEEN nope.a AND 2",
        "a BETWEEN 1 AND nope.a",
        "nope.a LIKE 'x'",
        "'x' LIKE nope.a",
        "CASE nope.a WHEN 1 THEN 2 ELSE 3 END",
        "CASE a WHEN nope.a THEN 2 ELSE 3 END",
        "CASE a WHEN 1 THEN nope.a ELSE 3 END",
        "CASE a WHEN 1 THEN 2 ELSE nope.a END",
        window("nope.a", "a", "id", "1", "1").as_str(),
        window("a", "nope.a", "id", "1", "1").as_str(),
        window("a", "a", "nope.a", "1", "1").as_str(),
        window("a", "a", "id", "nope.a", "1").as_str(),
        window("a", "a", "id", "1", "nope.a").as_str(),
        "nope.a = ANY (ARRAY[1])",
        "a = ANY (ARRAY[nope.a])",
        "nope.a = ANY (SELECT b FROM u)",
        "a = ANY (SELECT nope.b FROM u)",
        "nope.a IN (SELECT b FROM u)",
        "a IN (SELECT nope.b FROM u)",
        "EXISTS (SELECT 1 FROM u WHERE nope.b = 1)",
        "(SELECT nope.b FROM u)",
    ] {
        let sql = format!("SELECT {expr} FROM t");
        let result = conn.query(&sql);
        assert!(
            matches!(&result, Err(SqlError::ColumnNotFound(name)) if name.starts_with("nope.")),
            "{sql}: {result:?}"
        );
    }
}

#[test]
fn qualifiers_of_every_visible_source_resolve() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (sql, expected) in [
        ("SELECT t.a FROM t ORDER BY 1", ints(&[&[10], &[20]])),
        ("SELECT x.a FROM t AS x ORDER BY 1", ints(&[&[10], &[20]])),
        (
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id)",
            ints(&[&[1]]),
        ),
        (
            "SELECT d.a FROM (SELECT a FROM t) AS d ORDER BY 1",
            ints(&[&[10], &[20]]),
        ),
        (
            "WITH c AS (SELECT id, a FROM t) SELECT c.a FROM c WHERE c.id = 2",
            ints(&[&[20]]),
        ),
        (
            "SELECT t.a, u.b FROM t JOIN u ON t.id = u.id",
            ints(&[&[10, 100]]),
        ),
        (
            "SELECT tables.table_name IS NOT NULL FROM information_schema.tables \
             WHERE table_name = 't'",
            vec![vec![Value::Boolean(true)]],
        ),
    ] {
        assert_eq!(conn.query(sql).unwrap().rows, expected, "{sql}");
    }
    assert_eq!(
        conn.query("UPDATE t SET a = t.a + 1 WHERE t.id = 1 RETURNING old.a, new.a")
            .unwrap()
            .rows,
        ints(&[&[10, 11]])
    );
    assert_eq!(
        conn.query(
            "INSERT INTO t VALUES (2, 5) ON CONFLICT (id) DO UPDATE \
             SET a = t.a + excluded.a RETURNING t.a"
        )
        .unwrap()
        .rows,
        ints(&[&[25]])
    );
    conn.execute("CREATE TABLE log (id INTEGER NOT NULL PRIMARY KEY, a INTEGER)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER logged AFTER UPDATE ON t FOR EACH ROW \
         BEGIN INSERT INTO log VALUES (NEW.id, NEW.a - OLD.a); END",
    )
    .unwrap();
    conn.execute("UPDATE t SET a = a + 3 WHERE id = 1").unwrap();
    assert_eq!(
        conn.query("SELECT id, a FROM log").unwrap().rows,
        ints(&[&[1, 3]])
    );
}

#[test]
fn a_join_condition_names_its_own_join_and_the_ones_before_it() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    // w: (1, 20), (2, 10). t, which is joined before w, has a column `a` too.
    conn.execute("CREATE TABLE w (id INTEGER NOT NULL PRIMARY KEY, a INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO w VALUES (1, 20), (2, 10)")
        .unwrap();
    for sql in [
        "SELECT t.id FROM t JOIN u ON u.id = t.id AND w.a = 20 JOIN w ON w.id = u.id",
        "SELECT t.id FROM t LEFT JOIN u ON u.id = w.id JOIN w ON w.id = t.id",
        "CREATE VIEW v AS SELECT t.id FROM t JOIN u ON u.id = t.id AND w.a = 20 \
         JOIN w ON w.id = u.id",
    ] {
        for (path, result) in [
            ("execute", conn.execute(sql).map(drop)),
            ("prepare", conn.prepare(sql).map(drop)),
            ("batch", conn.execute_batch(sql).map(drop)),
        ] {
            assert!(
                matches!(&result, Err(SqlError::ColumnNotFound(name)) if name.starts_with("w.")),
                "{path}: {sql}: {result:?}"
            );
        }
    }
    // A source joined earlier stays visible in every later condition.
    assert_eq!(
        conn.query(
            "SELECT t.id, w.a FROM t JOIN u ON u.id = t.id JOIN w ON w.id = u.id AND t.a = 10"
        )
        .unwrap()
        .rows,
        ints(&[&[1, 20]])
    );
}

#[test]
fn a_multi_part_name_keeps_its_qualifier() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    assert_eq!(
        conn.query(
            "SELECT information_schema.tables.table_name FROM information_schema.tables \
             WHERE information_schema.tables.table_name = 't'"
        )
        .unwrap()
        .rows,
        vec![vec![Value::Text("t".into())]]
    );
    for sql in [
        "SELECT nope.t.a FROM t",
        "SELECT x.t.a FROM t AS x",
        "SELECT id FROM t WHERE nope.t.a = 10",
    ] {
        let result = conn.query(sql);
        assert!(
            matches!(&result, Err(SqlError::ColumnNotFound(name)) if name.contains('.')),
            "{sql}: {result:?}"
        );
    }
}

#[test]
fn a_dotted_source_is_visible_by_its_last_part_from_a_subquery() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    // The subquery's own source has a table_name column too.
    conn.execute("CREATE TABLE names (id INTEGER NOT NULL PRIMARY KEY, table_name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO names VALUES (1, 'other')")
        .unwrap();
    for sql in [
        "SELECT (SELECT COUNT(*) FROM names WHERE tables.table_name = 't') \
         FROM information_schema.tables WHERE table_name = 't'",
        "SELECT (SELECT COUNT(*) FROM names \
         WHERE information_schema.tables.table_name = 't') \
         FROM information_schema.tables WHERE table_name = 't'",
    ] {
        assert_eq!(conn.query(sql).unwrap().rows, ints(&[&[1]]), "{sql}");
    }
}

#[test]
fn a_dotted_table_reads_the_same_through_either_name() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "CREATE TABLE s.t (id INTEGER NOT NULL PRIMARY KEY, a INTEGER, k INTEGER)",
        "INSERT INTO s.t VALUES (1, 10, 1), (2, 20, 1), (3, 30, 2)",
        // Shares a column name with s.t, so a misread qualifier reads it.
        "CREATE TABLE names (id INTEGER NOT NULL PRIMARY KEY, a INTEGER)",
        "INSERT INTO names VALUES (1, 99)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, expected) in [
        (
            "SELECT t.a, names.a FROM s.t JOIN names ON names.id = t.id",
            ints(&[&[10, 99]]),
        ),
        (
            "SELECT id FROM s.t WHERE EXISTS \
             (SELECT 1 FROM names WHERE names.id = t.id) ORDER BY id",
            ints(&[&[1]]),
        ),
        (
            "SELECT (SELECT COUNT(*) FROM names WHERE names.id = 1 AND t.a = 10) \
             FROM s.t ORDER BY id",
            ints(&[&[1], &[0], &[0]]),
        ),
        (
            "SELECT (SELECT COUNT(*) FROM names WHERE s.t.a = 10) FROM s.t ORDER BY id",
            ints(&[&[1], &[0], &[0]]),
        ),
        // An equality on an outer-only column plus a filter on the outer row.
        (
            "SELECT id FROM s.t WHERE EXISTS \
             (SELECT 1 FROM names WHERE names.id = k AND t.a > 15) ORDER BY id",
            ints(&[&[2]]),
        ),
    ] {
        assert_eq!(conn.query(sql).unwrap().rows, expected, "{sql}");
    }
    let written = conn.query("SELECT t.a FROM s.t ORDER BY t.a").unwrap();
    assert_eq!(written.columns, ["t.a"]);
    assert_eq!(written.rows, ints(&[&[10], &[20], &[30]]));

    conn.execute(
        "CREATE VIEW matched AS SELECT id FROM s.t \
         WHERE EXISTS (SELECT 1 FROM names WHERE names.id = t.id)",
    )
    .unwrap();
    assert_eq!(
        conn.query("SELECT id FROM matched").unwrap().rows,
        ints(&[&[1]])
    );
    conn.execute("UPDATE s.t SET a = (SELECT names.a FROM names WHERE names.id = t.id)")
        .unwrap();
    assert_eq!(
        conn.query("SELECT id, a FROM s.t WHERE a IS NOT NULL")
            .unwrap()
            .rows,
        ints(&[&[1, 99]])
    );

    let ambiguous = conn.query("SELECT t.a FROM t, s.t");
    assert!(
        matches!(&ambiguous, Err(SqlError::AmbiguousColumn(name)) if name == "t.a"),
        "{ambiguous:?}"
    );
}

/// Runs a definition through the executor directly, as a database written
/// before the check could hold it.
fn store_unchecked(db: &Database, sql: &str) {
    let mut schema = SchemaManager::load(db).unwrap();
    let mut txn = db.begin_write().unwrap();
    let definition = parser::parse_sql(sql).unwrap();
    executor::execute_in_txn(&mut txn, &mut schema, &definition, &[]).unwrap();
    txn.commit().unwrap();
}

#[test]
fn a_view_stored_before_the_check_keeps_reading() {
    let db = database();
    setup(&Connection::open(&db).unwrap());
    // A table named in spite of its alias; from a subquery it is the outer row's.
    for (name, query, expected) in [
        ("plain", "SELECT t.a FROM t AS x", &[10, 20][..]),
        (
            "joined",
            "SELECT t.id FROM t AS x JOIN u AS y ON u.id = t.id",
            &[1],
        ),
        (
            "matched",
            "SELECT x.id FROM t AS x WHERE EXISTS (SELECT 1 FROM u AS y WHERE y.id = t.id)",
            &[1],
        ),
        (
            "last",
            "SELECT x.id FROM t AS x WHERE NOT EXISTS (SELECT 1 FROM t AS y WHERE y.id > t.id)",
            &[2],
        ),
        (
            "counted",
            "SELECT (SELECT COUNT(*) FROM t AS y WHERE y.id >= t.id) FROM t AS x",
            &[1, 2],
        ),
    ] {
        store_unchecked(&db, &format!("CREATE VIEW {name} AS {query}"));
        let conn = Connection::open(&db).unwrap();
        for begin in ["BEGIN READ ONLY", "BEGIN"] {
            conn.execute(begin).unwrap();
            let shown = conn
                .query(&format!("SELECT * FROM {name} ORDER BY 1"))
                .unwrap();
            let expected: Vec<&[i64]> = expected.chunks(1).collect();
            assert_eq!(shown.rows, ints(&expected), "{begin}: {query}");
            conn.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn a_view_stored_with_a_later_table_in_a_join_condition_keeps_reading() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute("CREATE TABLE w (id INTEGER NOT NULL PRIMARY KEY, a INTEGER)")
        .unwrap();
    store_unchecked(
        &db,
        "CREATE VIEW legacy_join AS SELECT t.id FROM t \
         JOIN u ON u.id = t.id AND w.a = 20 JOIN w ON w.id = u.id",
    );
    let conn = Connection::open(&db).unwrap();
    let answer = conn.query("SELECT id FROM legacy_join");
    assert!(answer.is_ok(), "{answer:?}");
}
