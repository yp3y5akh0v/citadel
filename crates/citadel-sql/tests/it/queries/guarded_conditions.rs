//! AND and OR evaluate their right operand only where the left one leaves the result open, so
//! that a condition can guard another one.

use citadel_sql::Connection;

use crate::answers::{database, shown, INTERPRETED};

/// Conditions on `jobs` that divide by `total` behind a guard, and the ids that pass them.
const GUARDED: &[(&str, &[&str])] = &[
    ("total > 0 AND done * 100 / total > 50", &["2"]),
    ("total = 0 OR done * 100 / total > 50", &["1", "2"]),
    ("NOT (total = 0 OR done * 100 / total > 50)", &["3"]),
    ("total <> 0 AND (done = 1 OR done / total > 5)", &["3"]),
    ("id > 0 AND total > 0 AND done * 100 / total > 50", &["2"]),
    ("total > 0 AND done / total > 5 OR total = 0", &["1"]),
];

fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE jobs (id INTEGER PRIMARY KEY, total INTEGER, done INTEGER)",
        "INSERT INTO jobs VALUES (1, 0, 0), (2, 4, 3), (3, 10, 1), (4, NULL, 5)",
    ] {
        conn.execute(sql).unwrap();
    }
}

#[test]
fn a_guard_keeps_the_condition_behind_it_from_being_evaluated() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for &(condition, ids) in GUARDED {
        for sql in [
            format!("SELECT id FROM jobs WHERE {condition} ORDER BY id"),
            format!("SELECT id FROM jobs GROUP BY id, total, done HAVING {condition} ORDER BY id"),
            format!("SELECT id FROM jobs JOIN (SELECT 1 AS one) o ON {condition} ORDER BY id"),
            format!(
                "SELECT id FROM (SELECT id, {condition} AS holds FROM jobs) j WHERE holds \
                 ORDER BY id"
            ),
        ] {
            for prefix in ["", INTERPRETED] {
                let sql = format!("{prefix}{sql}");
                assert_eq!(shown(&conn, &sql), ids, "{sql}");
            }
        }
        let counted = format!("SELECT COUNT(*) FILTER (WHERE {condition}) FROM jobs");
        assert_eq!(shown(&conn, &counted), [ids.len().to_string()], "{counted}");
        conn.execute("BEGIN").unwrap();
        for changed in [
            format!("UPDATE jobs SET done = done WHERE {condition}"),
            format!("DELETE FROM jobs WHERE {condition}"),
        ] {
            conn.execute(&changed)
                .unwrap_or_else(|error| panic!("{changed}: {error}"));
        }
        let left = shown(&conn, "SELECT COUNT(*) FROM jobs");
        assert_eq!(left, [(4 - ids.len()).to_string()], "{condition}");
        conn.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn a_check_can_guard_its_own_division() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE jobs (id INTEGER PRIMARY KEY, total INTEGER, done INTEGER, \
         CHECK (total = 0 OR done * 100 / total <= 100))",
    )
    .unwrap();
    conn.execute("INSERT INTO jobs VALUES (1, 0, 5), (2, 4, 4)")
        .unwrap();
    assert!(conn.execute("INSERT INTO jobs VALUES (3, 4, 5)").is_err());
}

#[test]
fn and_or_of_three_truth_values() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for (left, right, and, or) in [
        ("TRUE", "TRUE", "TRUE", "TRUE"),
        ("TRUE", "FALSE", "FALSE", "TRUE"),
        ("TRUE", "NULL", "NULL", "TRUE"),
        ("FALSE", "TRUE", "FALSE", "TRUE"),
        ("FALSE", "FALSE", "FALSE", "FALSE"),
        ("FALSE", "NULL", "FALSE", "NULL"),
        ("NULL", "TRUE", "NULL", "TRUE"),
        ("NULL", "FALSE", "FALSE", "NULL"),
        ("NULL", "NULL", "NULL", "NULL"),
    ] {
        for (op, expected) in [("AND", and), ("OR", or)] {
            let sql = format!("SELECT CAST({left} AS BOOLEAN) {op} CAST({right} AS BOOLEAN)");
            assert_eq!(shown(&conn, &sql), [expected], "{sql}");
        }
    }
}

#[test]
fn an_empty_plan_must_preserve_errors_before_the_guard() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for condition in [
        "1 / total > 0 AND FALSE",
        "1 / total > 0 AND NULL",
        "1 / total > 0 AND total = NULL",
        "NULL AND 1 / total > 0",
        "total = NULL AND 1 / total > 0",
    ] {
        for prefix in ["", INTERPRETED] {
            let sql = format!("{prefix}SELECT id FROM jobs WHERE {condition}");
            assert!(
                matches!(conn.query(&sql), Err(citadel_sql::SqlError::DivisionByZero)),
                "{sql}"
            );
        }
    }
    let sql = "SELECT id FROM jobs WHERE FALSE AND 1 / total > 0";
    assert!(shown(&conn, sql).is_empty());
}
