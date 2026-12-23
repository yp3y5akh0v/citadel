//! A window function runs wherever an expression of the select list can hold it, and reads any
//! expression, those with subqueries too.

use crate::answers::{database, shown};
use citadel_sql::{Connection, SqlError};

fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE u (id INTEGER NOT NULL PRIMARY KEY, k INTEGER, x INTEGER)",
        "INSERT INTO u VALUES (1, 1, 10), (2, 2, 20), (3, 2, 30)",
    ] {
        conn.execute(sql).unwrap();
    }
}

/// The value of an expression for each row, computed in several places of a query.
fn check(expressions: &[(&str, [&str; 3])]) {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (expr, expected) in expressions {
        let named = format!("SELECT id, {expr} AS w FROM u");
        conn.execute(&format!("CREATE VIEW seen AS {named}"))
            .unwrap();
        for begin in ["BEGIN READ ONLY", "BEGIN"] {
            conn.execute(begin).unwrap();
            for sql in [
                format!("SELECT {expr} FROM u ORDER BY id"),
                format!("SELECT w FROM ({named}) AS d ORDER BY id"),
                format!("WITH c AS ({named}) SELECT w FROM c ORDER BY id"),
                "SELECT w FROM seen ORDER BY id".into(),
            ] {
                assert_eq!(shown(&conn, &sql), expected, "{begin}: {sql}");
            }
            conn.execute("ROLLBACK").unwrap();
        }
        conn.execute("DROP VIEW seen").unwrap();
    }
}

#[test]
fn window_functions_run_in_every_kind_of_expression() {
    check(&[
        ("SUM(x) OVER () BETWEEN 1 AND 100", ["TRUE", "TRUE", "TRUE"]),
        (
            "x BETWEEN 15 AND SUM(x) OVER (PARTITION BY k)",
            ["FALSE", "TRUE", "TRUE"],
        ),
        (
            "x NOT BETWEEN MIN(x) OVER () AND 20",
            ["FALSE", "FALSE", "TRUE"],
        ),
        (
            "SUM(x) OVER (PARTITION BY k) IN (10, 70)",
            ["TRUE", "FALSE", "FALSE"],
        ),
        (
            "30 IN (x, SUM(x) OVER (ORDER BY id))",
            ["FALSE", "TRUE", "TRUE"],
        ),
        (
            "SUM(x) OVER (PARTITION BY k) IN (SELECT 50)",
            ["FALSE", "TRUE", "TRUE"],
        ),
        (
            "ROW_NUMBER() OVER (ORDER BY id) = ANY (SELECT 2)",
            ["FALSE", "TRUE", "FALSE"],
        ),
        (
            "ROW_NUMBER() OVER (ORDER BY id) = ANY (ARRAY[1, (SELECT 3)])",
            ["TRUE", "FALSE", "TRUE"],
        ),
        (
            "CAST(ROW_NUMBER() OVER (ORDER BY id) AS TEXT) LIKE '2%'",
            ["FALSE", "TRUE", "FALSE"],
        ),
        (
            "MIN('a') OVER () COLLATE NOCASE = 'A'",
            ["TRUE", "TRUE", "TRUE"],
        ),
        ("ARRAY[COUNT(*) OVER (), x]", ["{3,10}", "{3,20}", "{3,30}"]),
        (
            "NOT (SUM(x) OVER (PARTITION BY k) BETWEEN 20 AND 100)",
            ["TRUE", "FALSE", "FALSE"],
        ),
        (
            "CASE WHEN x IN (MAX(x) OVER (PARTITION BY k)) THEN 'top' ELSE 'other' END",
            ["top", "other", "top"],
        ),
    ]);
}

#[test]
fn a_window_function_reads_subqueries() {
    check(&[
        (
            "SUM((SELECT MAX(v.x) FROM u v)) OVER ()",
            ["90", "90", "90"],
        ),
        ("SUM(x + (SELECT 1)) OVER (ORDER BY id)", ["11", "32", "63"]),
        (
            "SUM(x) OVER (PARTITION BY k = (SELECT 2))",
            ["10", "50", "50"],
        ),
        ("SUM(x) OVER (ORDER BY (SELECT 1))", ["60", "60", "60"]),
        ("SUM(x) OVER (ORDER BY x * (SELECT -1))", ["60", "50", "30"]),
        (
            "SUM(x) OVER (ORDER BY id ROWS (SELECT 1) PRECEDING)",
            ["10", "30", "50"],
        ),
        (
            "SUM(x) OVER (ORDER BY id ROWS BETWEEN (SELECT 0) PRECEDING AND (SELECT 1) FOLLOWING)",
            ["30", "50", "30"],
        ),
        (
            "SUM(x) OVER (PARTITION BY x = ANY (ARRAY[(SELECT 10), 20]))",
            ["30", "30", "30"],
        ),
        // It reads the row.
        (
            "SUM((SELECT v.k FROM u v WHERE v.id = u.id)) OVER (ORDER BY id)",
            ["1", "3", "5"],
        ),
        (
            "SUM(x) OVER (PARTITION BY 2 = ANY (ARRAY[(SELECT v.k FROM u v WHERE v.id = u.id)]))",
            ["10", "50", "50"],
        ),
    ]);
}

#[test]
fn a_window_function_over_groups_reads_subqueries() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (sql, expected) in [
        (
            "SELECT k, SUM(SUM(x) + (SELECT 1)) OVER () FROM u GROUP BY k ORDER BY k",
            ["1|62", "2|62"],
        ),
        (
            "SELECT k, SUM(x) + (SELECT 1) IN (SUM(SUM(x)) OVER (), 51) FROM u \
             GROUP BY k ORDER BY k",
            ["1|FALSE", "2|TRUE"],
        ),
    ] {
        assert_eq!(shown(&conn, sql), expected, "{sql}");
    }
}

#[test]
fn a_frame_cannot_depend_on_the_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for offset in ["x", "SUM(x)", "(SELECT v.k FROM u v WHERE v.id = u.id)"] {
        let sql = format!("SELECT SUM(x) OVER (ORDER BY id ROWS {offset} PRECEDING) FROM u");
        let error = conn.query(&sql).unwrap_err();
        assert!(matches!(error, SqlError::InvalidValue(_)), "{sql}: {error}");
    }
}
