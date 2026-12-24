//! Window functions stand in the select list and in ORDER BY. In a subquery that reads the row
//! around it they run over the rows of that subquery, not over all the rows of its table.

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

fn check(cases: &[(&str, &[&str])]) {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for begin in ["BEGIN READ ONLY", "BEGIN"] {
        conn.execute(begin).unwrap();
        for &(sql, expected) in cases {
            assert_eq!(shown(&conn, sql), expected, "{begin}: {sql}");
        }
        conn.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn order_by_sorts_by_window_functions() {
    check(&[
        (
            "SELECT id FROM u ORDER BY SUM(x) OVER (PARTITION BY k) DESC, id",
            &["2", "3", "1"],
        ),
        (
            "SELECT id FROM u ORDER BY ROW_NUMBER() OVER (ORDER BY x DESC)",
            &["3", "2", "1"],
        ),
        (
            "SELECT id FROM u ORDER BY COUNT(*) OVER (PARTITION BY k) * 10 - id",
            &["1", "3", "2"],
        ),
        (
            "SELECT id FROM u ORDER BY x BETWEEN 15 AND MAX(x) OVER (), id DESC",
            &["1", "3", "2"],
        ),
        (
            "SELECT id FROM u ORDER BY ROW_NUMBER() OVER (ORDER BY x DESC) LIMIT 1 OFFSET 1",
            &["2"],
        ),
        (
            "SELECT id, SUM(x) OVER (PARTITION BY k) AS s FROM u ORDER BY s DESC, id",
            &["2|50", "3|50", "1|10"],
        ),
        (
            "SELECT id, RANK() OVER (ORDER BY k) FROM u ORDER BY SUM(x) OVER (ORDER BY id) DESC",
            &["3|2", "2|2", "1|1"],
        ),
        (
            "SELECT * FROM u ORDER BY SUM(x) OVER (PARTITION BY k) DESC, id",
            &["2|2|20", "3|2|30", "1|1|10"],
        ),
        (
            "SELECT DISTINCT k FROM u ORDER BY SUM(x) OVER (PARTITION BY k) DESC",
            &["2", "1"],
        ),
        (
            "SELECT k FROM u GROUP BY k ORDER BY SUM(SUM(x)) OVER (ORDER BY k) DESC",
            &["2", "1"],
        ),
        (
            "SELECT k, SUM(x) AS s FROM u GROUP BY k ORDER BY RANK() OVER (ORDER BY SUM(x) DESC), s",
            &["2|50", "1|10"],
        ),
        (
            "SELECT COUNT(*) FROM u ORDER BY SUM(COUNT(*)) OVER ()",
            &["3"],
        ),
        (
            "SELECT a.id, b.id FROM u a JOIN u b ON b.k = a.k \
             ORDER BY COUNT(*) OVER (PARTITION BY a.id), a.id DESC, b.id",
            &["1|1", "3|2", "3|3", "2|2", "2|3"],
        ),
        (
            "SELECT id FROM u WHERE id IN \
             (SELECT id FROM u ORDER BY ROW_NUMBER() OVER (ORDER BY x DESC) LIMIT 2) ORDER BY id",
            &["2", "3"],
        ),
        (
            "WITH w AS (SELECT id, k, x FROM u) \
             SELECT id FROM w ORDER BY SUM(x) OVER (PARTITION BY k) DESC, id DESC",
            &["3", "2", "1"],
        ),
        (
            "SELECT id FROM u WHERE id > 9 ORDER BY SUM(x) OVER ()",
            &[],
        ),
    ]);
}

#[test]
fn a_window_function_of_a_subquery_runs_over_the_rows_the_subquery_reads() {
    check(&[
        (
            "SELECT id, (SELECT SUM(v.x) OVER () FROM u v WHERE v.id = u.id) FROM u ORDER BY id",
            &["1|10", "2|20", "3|30"],
        ),
        (
            "SELECT id, (SELECT COUNT(*) OVER () FROM u v WHERE v.k = u.k LIMIT 1) FROM u ORDER BY id",
            &["1|1", "2|2", "3|2"],
        ),
        (
            "SELECT id FROM u WHERE x > (SELECT AVG(v.x) OVER () FROM u v WHERE v.k = u.k LIMIT 1) \
             ORDER BY id",
            &["3"],
        ),
        (
            "SELECT id FROM u WHERE x = (SELECT SUM(v.x) OVER () FROM u v WHERE v.id = u.id) \
             ORDER BY id",
            &["1", "2", "3"],
        ),
        (
            "SELECT id FROM u WHERE id IN \
             (SELECT ROW_NUMBER() OVER (ORDER BY v.id) FROM u v WHERE v.k = u.k) ORDER BY id",
            &["1", "2"],
        ),
        (
            "SELECT id FROM u WHERE EXISTS \
             (SELECT ROW_NUMBER() OVER () FROM u v WHERE v.k = u.k AND v.id <> u.id) ORDER BY id",
            &["2", "3"],
        ),
    ]);
}

#[test]
fn other_clauses_refuse_window_functions() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "SELECT id FROM u WHERE SUM(x) OVER () > 1",
        "SELECT k FROM u GROUP BY SUM(x) OVER ()",
        "SELECT k FROM u GROUP BY k HAVING SUM(x) OVER () > 1",
        "SELECT SUM(SUM(x) OVER ()) OVER () FROM u",
        "UPDATE u SET x = SUM(x) OVER ()",
    ] {
        let error = conn.execute(sql).unwrap_err();
        assert!(matches!(error, SqlError::Unsupported(_)), "{sql}: {error}");
    }
}
