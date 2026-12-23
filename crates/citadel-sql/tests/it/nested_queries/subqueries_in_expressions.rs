//! A subquery runs wherever an expression can hold it, in each clause that has expressions.

use crate::answers::{database, shown};
use citadel_sql::Connection;

fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE u (id INTEGER NOT NULL PRIMARY KEY, k INTEGER, x INTEGER)",
        "INSERT INTO u VALUES (1, 1, 10), (2, 2, 20), (3, 2, 30)",
    ] {
        conn.execute(sql).unwrap();
    }
}

/// Statements whose last one gives the rows for which a condition holds.
type Way = &'static [&'static str];

const READS: [Way; 4] = [
    &["SELECT id FROM u WHERE {} ORDER BY id"],
    &["SELECT id FROM (SELECT id, {} AS holds FROM u) AS d WHERE holds ORDER BY id"],
    &["SELECT id FROM u GROUP BY id, x HAVING {} ORDER BY id"],
    &["WITH w AS (SELECT * FROM u) SELECT id FROM w AS u WHERE {} ORDER BY id"],
];

const WRITES: [Way; 4] = [
    &[
        "UPDATE u SET k = 9 WHERE {}",
        "SELECT id FROM u WHERE k = 9 ORDER BY id",
    ],
    &[
        "UPDATE u SET k = CASE WHEN {} THEN 9 ELSE 0 END",
        "SELECT id FROM u WHERE k = 9 ORDER BY id",
    ],
    &[
        "DELETE FROM u WHERE NOT ({})",
        "SELECT id FROM u ORDER BY id",
    ],
    &[
        "CREATE TABLE copy (id INTEGER NOT NULL PRIMARY KEY)",
        "INSERT INTO copy SELECT id FROM u WHERE {}",
        "SELECT id FROM copy ORDER BY id",
    ],
];

const JOIN: Way = &["SELECT u.id FROM u JOIN (SELECT 1 AS one) AS o ON {} ORDER BY u.id"];

fn check<'a>(conditions: &[(&str, &[&str])], ways: impl Iterator<Item = &'a Way> + Clone) {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for &(condition, expected) in conditions {
        for way in ways.clone() {
            let (query, writes) = way.split_last().unwrap();
            let query = query.replace("{}", condition);
            // In a transaction that can write, a query takes another path through the engine.
            conn.execute("BEGIN").unwrap();
            for sql in writes {
                let sql = sql.replace("{}", condition);
                conn.execute(&sql)
                    .unwrap_or_else(|error| panic!("{sql}: {error}"));
            }
            assert_eq!(shown(&conn, &query), expected, "{writes:?} {query}");
            conn.execute("ROLLBACK").unwrap();
            if writes.is_empty() {
                assert_eq!(shown(&conn, &query), expected, "{query}");
            }
        }
    }
}

#[test]
fn a_subquery_of_its_own_runs_in_every_kind_of_expression() {
    check(
        &[
            ("x = (SELECT MAX(x) FROM u)", &["3"]),
            ("(SELECT 10) + 10 = x", &["2"]),
            ("-(SELECT 10) = -x", &["1"]),
            ("x = ANY (SELECT MAX(x) FROM u)", &["3"]),
            ("x = ANY (ARRAY[(SELECT MAX(x) FROM u), 10])", &["1", "3"]),
            ("x > ALL (ARRAY[(SELECT 10), 5])", &["2", "3"]),
            ("(SELECT 20) = ANY (ARRAY[x, 1])", &["2"]),
            ("x IN (10, (SELECT MAX(x) FROM u))", &["1", "3"]),
            ("(SELECT 20) IN (x, 1)", &["2"]),
            ("x IN (SELECT 20) OR (SELECT 1) = id", &["1", "2"]),
            ("x BETWEEN (SELECT 15) AND (SELECT 25)", &["2"]),
            ("(SELECT 25) BETWEEN x AND 100", &["1", "2"]),
            ("CAST(x AS TEXT) LIKE (SELECT '1%')", &["1"]),
            ("(SELECT 'a_') LIKE 'a!_' ESCAPE '!' AND id = 1", &["1"]),
            ("x IS DISTINCT FROM (SELECT 20)", &["1", "3"]),
            ("(SELECT NULL) IS NULL AND id = 2", &["2"]),
            ("(SELECT 1) IS NOT NULL AND id = 2", &["2"]),
            ("CAST((SELECT '20') AS INTEGER) = x", &["2"]),
            ("(SELECT 'A') COLLATE NOCASE = 'a' AND id = 2", &["2"]),
            ("ABS((SELECT -30)) = x", &["3"]),
            ("COALESCE((SELECT NULL), x) = 10", &["1"]),
            ("CASE (SELECT 1) WHEN 1 THEN x END = 30", &["3"]),
            ("CASE WHEN id = 1 THEN (SELECT 1) ELSE 0 END = 1", &["1"]),
        ],
        READS.iter().chain(&WRITES).chain([&JOIN]),
    );
}

#[test]
fn a_subquery_that_reads_the_row_runs_in_every_kind_of_expression() {
    check(
        &[
            (
                "x = (SELECT MAX(v.x) FROM u v WHERE v.k = u.k)",
                &["1", "3"],
            ),
            (
                "20 = ANY (ARRAY[(SELECT v.x FROM u v WHERE v.id = u.id), 1])",
                &["2"],
            ),
            (
                "(SELECT v.x FROM u v WHERE v.id = u.id) = ANY (ARRAY[(SELECT 10), 30])",
                &["1", "3"],
            ),
            (
                "15 BETWEEN 1 AND (SELECT v.x FROM u v WHERE v.id = u.id)",
                &["2", "3"],
            ),
            (
                "(SELECT v.k FROM u v WHERE v.id = u.id) IN (3, (SELECT 2))",
                &["2", "3"],
            ),
        ],
        READS.iter().chain(&WRITES),
    );
}

#[test]
fn a_subquery_keeps_each_of_its_conditions_on_the_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (condition, expected) in [
        ("v.k = u.k", ["1|1", "2|2", "3|2"]),
        ("v.k = u.k AND v.x > u.x", ["1|0", "2|1", "3|0"]),
        ("v.k = u.k AND v.x + u.x > 45", ["1|0", "2|1", "3|2"]),
        ("v.k = u.k AND v.id <> u.id", ["1|0", "2|1", "3|1"]),
    ] {
        let sql =
            format!("SELECT id, (SELECT COUNT(*) FROM u v WHERE {condition}) FROM u ORDER BY id");
        assert_eq!(shown(&conn, &sql), expected, "{sql}");
    }
}

#[test]
fn a_bare_name_is_a_column_of_the_row_if_the_subquery_has_none_of_it() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "CREATE TABLE v (id INTEGER NOT NULL PRIMARY KEY, k INTEGER, y INTEGER)",
        "INSERT INTO v VALUES (1, 1, 15), (2, 2, 15), (3, 2, 40)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (condition, expected) in [
        ("v.k = u.k AND y > x AND y < x + 20", &["1", "3"][..]),
        ("v.k = u.k AND y > x AND id < 3", &["1"]),
        ("y > x AND y < x + 20", &["1", "3"]),
    ] {
        let sql = format!(
            "SELECT id FROM u WHERE EXISTS (SELECT 1 FROM v WHERE {condition}) ORDER BY id"
        );
        assert_eq!(shown(&conn, &sql), expected, "{sql}");
    }
}

#[test]
fn subqueries_run_in_an_order_and_in_a_group() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (sql, expected) in [
        (
            "SELECT id FROM u ORDER BY 30 = ANY (ARRAY[(SELECT 30), x]) AND id = 3 DESC, id",
            &["3", "1", "2"][..],
        ),
        (
            "SELECT COUNT(*) FROM u GROUP BY x = ANY (ARRAY[(SELECT 10), (SELECT 20)]) ORDER BY 1",
            &["1", "2"],
        ),
        (
            "SELECT k, COUNT(*) FILTER (WHERE x = ANY (ARRAY[(SELECT 10), 20])) FROM u \
             GROUP BY k ORDER BY k",
            &["1|1", "2|1"],
        ),
    ] {
        assert_eq!(shown(&conn, sql), expected, "{sql}");
    }
}
