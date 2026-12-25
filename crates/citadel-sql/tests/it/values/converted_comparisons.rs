//! A number compares with the number that a text spells, and a boolean with a text or with 0
//! and 1.

use citadel_sql::{Connection, Value};

use crate::answers::{database, shown, INTERPRETED};

/// Conditions on the rows of `t`, and the ids that pass them.
const CONDITIONS: &[(&str, &[usize])] = &[
    ("id = '2'", &[2]),
    ("'2' = id", &[2]),
    ("id > '2'", &[3, 4, 5]),
    ("id IN ('1', '3')", &[1, 3]),
    ("id IN ('1', 'x')", &[1]),
    ("id NOT IN ('1', '2')", &[3, 4, 5]),
    ("id BETWEEN '2' AND '3'", &[2, 3]),
    ("n = '20'", &[2]),
    ("n = '20.0'", &[2]),
    ("n = ' 20 '", &[2]),
    ("n = '20.5'", &[]),
    ("n = '1e1'", &[1]),
    ("n <> '20'", &[1, 3, 4]),
    ("n > '9'", &[1, 2, 4]),
    ("n < '9.5'", &[3]),
    ("n + 0 = '10'", &[1]),
    ("r = '2'", &[2]),
    ("r >= '1.5'", &[1, 2, 3]),
    ("id = 2.5", &[]),
    ("id IN ('1', 2.5, 'x')", &[1]),
    ("id > 3 AND id < 1e300", &[4, 5]),
    // A text that spells no number equals none and stands after all of them.
    ("id = 'x'", &[]),
    ("id > '3' AND id < 'x'", &[4, 5]),
    ("n = 'x'", &[]),
    ("n <> 'x'", &[1, 2, 3, 4]),
    ("n < 'x'", &[1, 2, 3, 4]),
    ("s = 10", &[1]),
    ("s = 20.0", &[4]),
    ("s > 9", &[1, 3, 4]),
    ("s BETWEEN 9 AND 15", &[1, 2]),
    ("n = s", &[1]),
    ("b = 1", &[1, 3]),
    ("0 = b", &[2, 4]),
    ("b <> 1", &[2, 4]),
    ("b = 2", &[]),
    ("b = 1.0", &[1, 3]),
    ("b > -1", &[1, 2, 3, 4]),
    ("b < 0.5", &[2, 4]),
    ("b >= '1'", &[1, 3]),
    ("b IN (1)", &[1, 3]),
    ("b = 'true'", &[1, 3]),
    ("b = 'No'", &[2, 4]),
    ("b = 'f'", &[2, 4]),
    ("n = ANY (ARRAY['10', '5'])", &[1, 3]),
    ("n IS NOT DISTINCT FROM '10'", &[1]),
    ("NULLIF(n, '10') IS NULL", &[1, 5]),
    ("CASE n WHEN '10' THEN TRUE ELSE FALSE END", &[1]),
    ("n = (SELECT '10')", &[1]),
    ("n IN (SELECT s FROM t)", &[1, 2]),
    ("s IN (SELECT n FROM t)", &[1, 4]),
    ("EXISTS (SELECT 1 FROM t u WHERE u.s = t.n)", &[1, 2]),
];

fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, r REAL, s TEXT, b BOOLEAN)",
        "INSERT INTO t VALUES (1, 10, 1.5, '10', TRUE), (2, 20, 2.0, '9', FALSE), \
         (3, 5, 30.0, 'x', TRUE), (4, 100, 0.5, ' 020', FALSE), (5, NULL, NULL, NULL, NULL)",
    ] {
        conn.execute(sql).unwrap();
    }
}

fn ids(ids: impl IntoIterator<Item = usize>) -> Vec<String> {
    ids.into_iter().map(|id| id.to_string()).collect()
}

fn check_conditions(conn: &Connection<'_>) {
    for &(condition, passing) in CONDITIONS {
        for prefix in ["", INTERPRETED] {
            let sql = format!("{prefix}SELECT id FROM t WHERE {condition} ORDER BY id");
            assert_eq!(shown(conn, &sql), ids(passing.iter().copied()), "{sql}");
        }
        conn.execute("BEGIN").unwrap();
        conn.execute(&format!("DELETE FROM t WHERE {condition}"))
            .unwrap();
        let left = ids((1..=5).filter(|id| !passing.contains(id)));
        let after = shown(conn, "SELECT id FROM t ORDER BY id");
        assert_eq!(after, left, "after DELETE .. {condition}");
        conn.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn numbers_and_booleans_compare_with_what_a_text_spells() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    check_conditions(&conn);
    for column in ["n", "r", "s", "b"] {
        conn.execute(&format!("CREATE INDEX t_{column} ON t ({column})"))
            .unwrap();
    }
    check_conditions(&conn);
    for (condition, plan) in [
        ("id = '2'", "SEARCH TABLE t USING PRIMARY KEY"),
        ("n = '20'", "SEARCH TABLE t USING INDEX t_n"),
        ("n > '9'", "SEARCH TABLE t USING INDEX t_n"),
        ("b = 1", "SEARCH TABLE t USING INDEX t_b"),
    ] {
        let explained = shown(
            &conn,
            &format!("EXPLAIN SELECT id FROM t WHERE {condition}"),
        );
        assert!(explained[0].starts_with(plan), "{condition}: {explained:?}");
    }
}

#[test]
fn a_text_spells_a_large_integer_exactly() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    // No real holds the second one.
    conn.execute("INSERT INTO t VALUES (9007199254740992), (9007199254740993)")
        .unwrap();
    for prefix in ["", INTERPRETED] {
        let sql = format!("{prefix}SELECT id FROM t WHERE id = '9007199254740993'");
        assert_eq!(shown(&conn, &sql), ["9007199254740993"], "{sql}");
    }
}

#[test]
fn a_value_that_no_key_has_is_not_searched_for() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute("CREATE INDEX t_n ON t (n)").unwrap();
    for (condition, read) in [
        ("id = 2.5", 0),
        ("id = 'x'", 0),
        ("id = NULL", 0),
        ("n = '2.5'", 0),
        ("r = 'x'", 0),
        ("b = 2", 0),
        // The list names one key, and a key is no scan.
        ("id IN (1, 2.5, 'x')", 0),
        // A bound beyond all keys leaves the other one.
        ("id > 3 AND id < 1e300", 2),
        ("n > 20 AND n < 'x'", 1),
    ] {
        let scans = db.measure_scans();
        conn.query(&format!("SELECT id FROM t WHERE {condition}"))
            .unwrap();
        assert_eq!(scans.rows_scanned(), read, "{condition}");
    }
}

#[test]
fn a_parameter_of_another_type_finds_the_row_too() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (condition, parameter, passing) in [
        ("id = $1", Value::Text("2".into()), &[2][..]),
        ("n = $1", Value::Text("20".into()), &[2]),
        ("n > $1", Value::Text("9".into()), &[1, 2, 4]),
        ("b = $1", Value::Integer(1), &[1, 3]),
        ("s = $1", Value::Integer(10), &[1]),
    ] {
        let sql = format!("SELECT id FROM t WHERE {condition} ORDER BY id");
        let statement = conn.prepare(&sql).unwrap();
        let answer = statement.query_collect(&[parameter]).unwrap();
        let found: Vec<_> = answer.rows.iter().map(|row| row[0].to_string()).collect();
        assert_eq!(found, ids(passing.iter().copied()), "{sql}");
    }
}
