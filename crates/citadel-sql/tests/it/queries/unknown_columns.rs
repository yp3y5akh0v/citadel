//! A column that no source has is an error before the statement runs, also when no row would
//! read it.

use citadel_sql::{Connection, SqlError};

use crate::answers::database;

/// Empty tables, and a view of one of them.
const TABLES: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)",
    "CREATE TABLE u (id INTEGER PRIMARY KEY, b INTEGER)",
    "CREATE VIEW v AS SELECT id AS k, a FROM t",
];

/// Statements and the name in each that nothing has.
const UNKNOWN: &[(&str, &str)] = &[
    ("SELECT nosuch", "nosuch"),
    ("SELECT nosuch FROM t", "nosuch"),
    ("SELECT a FROM t WHERE nosuch = 1", "nosuch"),
    ("SELECT a FROM t WHERE a = 1 AND nosuch = 1", "nosuch"),
    ("SELECT COUNT(*) FROM t GROUP BY nosuch", "nosuch"),
    ("SELECT COUNT(*) FROM t HAVING nosuch > 1", "nosuch"),
    ("SELECT a FROM t ORDER BY nosuch", "nosuch"),
    (
        "SELECT CASE WHEN a = 1 THEN 1 ELSE nosuch END FROM t",
        "nosuch",
    ),
    ("SELECT SUM(a) OVER (ORDER BY nosuch) FROM t", "nosuch"),
    ("SELECT t.nosuch FROM t", "t.nosuch"),
    ("SELECT x.nosuch FROM t x", "x.nosuch"),
    ("SELECT a FROM t JOIN u ON t.a = u.nosuch", "u.nosuch"),
    (
        "SELECT a FROM t JOIN u ON t.id = u.id ORDER BY nosuch",
        "nosuch",
    ),
    // Another source has the column.
    ("SELECT u.a FROM t JOIN u ON t.id = u.id", "u.a"),
    ("SELECT (SELECT nosuch FROM u) FROM t", "nosuch"),
    (
        "SELECT a FROM t WHERE a IN (SELECT nosuch FROM u)",
        "nosuch",
    ),
    (
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE b = nosuch)",
        "nosuch",
    ),
    (
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE t.b = u.b)",
        "t.b",
    ),
    ("SELECT n FROM (SELECT a AS n FROM t) d WHERE a = 1", "a"),
    (
        "SELECT n FROM (SELECT a AS n FROM t WHERE nosuch = 1) d",
        "nosuch",
    ),
    ("WITH c AS (SELECT a FROM t) SELECT b FROM c", "b"),
    ("WITH c(n) AS (SELECT a FROM t) SELECT a FROM c", "a"),
    ("WITH c AS (SELECT nosuch FROM t) SELECT 1", "nosuch"),
    ("SELECT id FROM v", "id"),
    (
        "SELECT value FROM json_each(CAST('{\"n\": 1}' AS JSON)) WHERE nosuch = 1",
        "nosuch",
    ),
    ("SELECT a FROM t UNION ALL SELECT a FROM u", "a"),
    ("SELECT a FROM t UNION ALL SELECT b FROM u ORDER BY b", "b"),
    ("INSERT INTO t VALUES (1, nosuch)", "nosuch"),
    ("INSERT INTO t SELECT id, a FROM u", "a"),
    ("INSERT INTO t (id, nosuch) SELECT id, b FROM u", "nosuch"),
    (
        "INSERT INTO t SELECT id, b FROM u WHERE b > 1 ON CONFLICT (nosuch) DO NOTHING",
        "nosuch",
    ),
    (
        "INSERT INTO t VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET a = excluded.b",
        "excluded.b",
    ),
    (
        "INSERT INTO t VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET nosuch = 1",
        "nosuch",
    ),
    ("UPDATE t SET a = nosuch", "nosuch"),
    ("UPDATE t SET nosuch = 1", "nosuch"),
    ("UPDATE t SET a = 1 WHERE nosuch = 1", "nosuch"),
    ("UPDATE t SET a = 1 RETURNING old.b", "old.b"),
    ("DELETE FROM t WHERE nosuch = 1", "nosuch"),
    ("DELETE FROM t RETURNING nosuch", "nosuch"),
];

/// Definitions and the name in each that nothing has.
const DEFINITIONS: &[(&str, &str)] = &[
    ("CREATE VIEW w AS SELECT nosuch FROM t", "nosuch"),
    (
        "CREATE MATERIALIZED VIEW w AS SELECT id, nosuch FROM t",
        "nosuch",
    ),
    (
        "CREATE TRIGGER g AFTER INSERT ON t FOR EACH ROW WHEN nosuch > 1 \
         BEGIN DELETE FROM u; END",
        "nosuch",
    ),
    (
        "CREATE TRIGGER g AFTER INSERT ON t FOR EACH ROW \
         BEGIN INSERT INTO u VALUES (NEW.id, NEW.b); END",
        "new.b",
    ),
    (
        "CREATE TRIGGER g AFTER INSERT ON t FOR EACH ROW BEGIN DELETE FROM u WHERE a = 1; END",
        "a",
    ),
];

/// Statements in which every name stands for something.
const KNOWN: &[&str] = &[
    "SELECT A, T.a, t.A FROM t",
    "SELECT a AS n, COUNT(*) AS c FROM t GROUP BY a HAVING c > 1 ORDER BY n, c",
    "SELECT a + 1 AS n FROM t ORDER BY n",
    "SELECT x.a, y.a, b FROM t x JOIN t y ON x.id = y.a LEFT JOIN u ON u.id = y.id",
    "SELECT t.id FROM t JOIN u ON t.id = u.id ORDER BY id",
    "SELECT a FROM t WHERE a IN (SELECT b FROM u WHERE u.id = t.id AND b > a)",
    "SELECT (SELECT MAX(b) FROM u WHERE b < a) FROM t",
    "SELECT d.n, m FROM (SELECT a AS n FROM t) d \
     JOIN LATERAL (SELECT d.n + b AS m FROM u) e ON TRUE",
    "SELECT \"t.a\", d.a FROM (SELECT t.a FROM t) d",
    "SELECT k, a FROM v WHERE v.k = 1",
    "WITH c(n) AS (SELECT a FROM t) SELECT n, c.n FROM c",
    "WITH t AS (SELECT a AS n FROM t) SELECT n FROM t",
    "SELECT n, a FROM (WITH t AS (SELECT a AS n FROM t) SELECT n FROM t) d JOIN t ON TRUE",
    "WITH d AS (DELETE FROM t RETURNING *) SELECT id, a FROM d",
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
    "SELECT key, value FROM json_each(CAST('{\"n\": 1}' AS JSON))",
    "SELECT a FROM t UNION ALL SELECT b FROM u ORDER BY a",
    "SELECT t.a FROM t UNION ALL SELECT u.b FROM u ORDER BY t.a",
    "INSERT INTO t VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET a = excluded.a + t.a + a",
    "UPDATE t SET a = a + 1 WHERE t.id = 1 RETURNING old.a, new.a, a, t.a",
    "DELETE FROM t WHERE t.a = id RETURNING old.a, id",
    "CREATE TRIGGER g AFTER INSERT ON t FOR EACH ROW WHEN a > 1 AND NEW.a > 1 \
     BEGIN UPDATE u SET b = b + NEW.a WHERE u.id = NEW.id; END",
];

fn setup(conn: &Connection<'_>) {
    for table in TABLES {
        conn.execute(table).unwrap();
    }
}

fn assert_unknown(result: Result<(), SqlError>, name: &str, sql: &str) {
    assert!(
        matches!(&result, Err(SqlError::ColumnNotFound(found)) if found == name),
        "{sql}: {result:?}"
    );
}

#[test]
fn an_unknown_column_is_an_error_without_a_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for &(sql, name) in UNKNOWN.iter().chain(DEFINITIONS) {
        assert_unknown(conn.execute(sql).map(drop), name, sql);
        assert_unknown(conn.prepare(sql).map(drop), name, sql);
    }
    for &(sql, name) in UNKNOWN {
        let sql = format!("EXPLAIN {sql}");
        assert_unknown(conn.execute(&sql).map(drop), name, &sql);
    }
}

#[test]
fn a_script_and_a_batch_know_the_tables_that_they_make() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    let script = "CREATE TABLE s (id INTEGER PRIMARY KEY); SELECT id FROM s; SELECT nosuch FROM s";
    let run = conn.execute_script(script);
    assert_eq!(run.completed.len(), 2, "{:?}", run.error);
    assert_unknown(run.error.map_or(Ok(()), Err), "nosuch", script);
    conn.execute("DROP TABLE s").unwrap();
    assert_unknown(conn.execute_batch(script).map(drop), "nosuch", script);
}

#[test]
fn a_name_that_two_sources_have_is_ambiguous_without_a_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "SELECT id FROM t JOIN u ON t.id = u.id",
        "SELECT a FROM t JOIN u ON id = b",
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u JOIN u w ON TRUE WHERE b = a)",
    ] {
        let error = conn.prepare(sql).map(drop).unwrap_err();
        assert!(
            matches!(error, SqlError::AmbiguousColumn(_)),
            "{sql}: {error}"
        );
    }
}

#[test]
fn every_way_to_name_a_column_is_known() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in KNOWN {
        let prepared = conn.prepare(sql).map(drop);
        prepared.unwrap_or_else(|error| panic!("{sql}: {error}"));
        let executed = conn.execute(sql).map(drop);
        executed.unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}
