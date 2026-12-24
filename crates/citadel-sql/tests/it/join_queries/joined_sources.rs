//! A join reads the columns of a view, a CTE or a derived table by their names, also of one that
//! was selected with the name of its table: `SELECT t.id` gives a source `s` the column `s.id`.

use citadel_sql::{Connection, SqlError};

use crate::answers::{database, shown};

/// Other sources of the joins have columns of the same names.
fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)",
        "CREATE TABLE u (id INTEGER PRIMARY KEY, b INTEGER)",
        "INSERT INTO t VALUES (1, 10), (2, 20), (3, 20)",
        "INSERT INTO u VALUES (1, 100), (3, 300), (20, 7)",
        "CREATE VIEW plain AS SELECT t.id, t.a FROM t",
        "CREATE VIEW page AS SELECT t.id, t.a FROM t LIMIT 100",
        "CREATE VIEW grouped AS SELECT t.a, COUNT(*) AS n FROM t GROUP BY t.a",
        "CREATE VIEW joined AS SELECT t.id, u.b FROM t JOIN u ON u.id = t.id",
        "CREATE VIEW doubled AS SELECT t.id, u.id FROM t JOIN u ON u.id = t.id",
    ] {
        conn.execute(sql).unwrap();
    }
}

/// Checks the rows of a query, on its own and in a transaction that can write: it reads through
/// other code there.
fn check(conn: &Connection<'_>, sql: &str, expected: &[&str]) {
    assert_eq!(shown(conn, sql), expected, "{sql}");
    conn.execute("BEGIN").unwrap();
    assert_eq!(shown(conn, sql), expected, "in a transaction: {sql}");
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn a_join_reads_a_column_by_its_name_in_the_source() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for source in [
        "plain AS s",
        "page AS s",
        "(SELECT t.id, t.a FROM t) AS s",
        "(SELECT t.id, t.a FROM t ORDER BY t.id LIMIT 9) AS s",
        "(SELECT t.id, t.a FROM t UNION ALL SELECT 9, 9) AS s",
    ] {
        for (query, expected) in [
            (
                "SELECT s.id, u.b FROM u JOIN {} ON s.id = u.id ORDER BY s.id",
                &["1|100", "3|300"][..],
            ),
            (
                "SELECT u.id, s.a FROM u LEFT JOIN {} ON u.id = s.id ORDER BY u.id",
                &["1|10", "3|20", "20|NULL"],
            ),
            (
                "SELECT a, b FROM {} JOIN u ON u.id = s.id WHERE s.id > 1",
                &["20|300"],
            ),
            (
                "SELECT s.a, COUNT(*) FROM {} JOIN u ON s.id = u.id GROUP BY s.a HAVING s.a > 10",
                &["20|1"],
            ),
            (
                "SELECT ROW_NUMBER() OVER (ORDER BY s.id DESC) FROM {} JOIN u ON u.id = s.id \
                 ORDER BY s.id",
                &["2", "1"],
            ),
            (
                "SELECT s.a, l.b FROM {} JOIN LATERAL (SELECT u.b FROM u WHERE u.id = s.id) AS l \
                 ON TRUE ORDER BY s.id",
                &["10|100", "20|300"],
            ),
            (
                "SELECT u.id, (SELECT MAX(t.a) FROM t WHERE t.id = s.id) FROM {} \
                 JOIN u ON u.id = s.id ORDER BY s.id",
                &["1|10", "3|20"],
            ),
            (
                "SELECT t.id FROM t WHERE EXISTS \
                 (SELECT 1 FROM {} JOIN u ON u.id = s.id WHERE s.id = t.id) ORDER BY t.id",
                &["1", "3"],
            ),
        ] {
            check(&conn, &query.replace("{}", source), expected);
        }
    }
    check(
        &conn,
        "WITH c AS (SELECT t.id, t.a FROM t) \
         SELECT x.a FROM c AS x JOIN c AS y ON y.id = x.id WHERE y.id > 2",
        &["20"],
    );
    check(
        &conn,
        "SELECT t.a, g.n FROM t JOIN grouped AS g ON g.a = t.a WHERE t.id = 3",
        &["20|2"],
    );
    check(
        &conn,
        "SELECT t.a, j.b FROM t JOIN joined AS j ON j.id = t.id ORDER BY t.id",
        &["10|100", "20|300"],
    );
}

/// `q.id` stands for the stored column `t.id` of `q` in every clause.
#[test]
fn a_stored_column_with_a_dot_in_its_name_is_read() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "CREATE TABLE q (\"t.id\" INTEGER PRIMARY KEY, n INTEGER)",
        "INSERT INTO q VALUES (1, 7), (3, 8)",
    ] {
        conn.execute(sql).unwrap();
    }
    for name in ["q.\"t.id\"", "q.id"] {
        for (query, expected) in [
            ("SELECT {}, q.n FROM q ORDER BY {}", ["1|7", "3|8"]),
            ("SELECT {} + 1, n FROM q ORDER BY 1", ["2|7", "4|8"]),
            (
                "SELECT {}, u.b FROM q JOIN u ON u.id = {} ORDER BY u.id",
                ["1|100", "3|300"],
            ),
            (
                "SELECT q.n, u.b FROM q JOIN u ON u.id = q.\"t.id\" WHERE {} > 0 ORDER BY n",
                ["7|100", "8|300"],
            ),
            (
                "SELECT u.b, (SELECT SUM(n) FROM q WHERE {} = u.id) FROM u \
                 WHERE u.id < 9 ORDER BY u.id",
                ["100|7", "300|8"],
            ),
        ] {
            check(&conn, &query.replace("{}", name), &expected);
        }
    }
}

#[test]
fn a_column_keeps_the_name_it_was_selected_by() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    check(
        &conn,
        "SELECT page.\"t.a\" FROM page JOIN u ON page.\"t.id\" = u.id ORDER BY 1",
        &["10", "20"],
    );
    // It is what tells two columns apart.
    check(
        &conn,
        "SELECT d.\"u.id\" FROM doubled AS d JOIN t ON t.id = d.\"t.id\" ORDER BY 1",
        &["1", "3"],
    );
    let either = conn.query("SELECT d.id FROM doubled AS d JOIN t ON TRUE");
    assert!(
        matches!(&either, Err(SqlError::AmbiguousColumn(name)) if name == "d.id"),
        "{either:?}"
    );
}
