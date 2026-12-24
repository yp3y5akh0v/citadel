use super::*;

fn parsed(sql: &str) -> Statement {
    parse_submitted(sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// `sql` without the qualifiers it does not need, for the tables t (a, b) and u (a, c).
fn dropped(sql: &str) -> String {
    let mut stmt = parsed(sql);
    drop_qualifiers(&mut stmt, &|table, column| {
        matches!((table, column), ("t", "a" | "b") | ("u", "a" | "c"))
    });
    format!("{stmt:?}")
}

#[test]
fn a_statement_on_one_table_loses_its_qualifiers() {
    for (qualified, plain) in [
        (
            "SELECT v.a FROM t v WHERE v.b = 1",
            "SELECT a AS \"v.a\" FROM t v WHERE b = 1",
        ),
        (
            "SELECT -t.a AS n FROM t GROUP BY t.a HAVING MAX(t.b) > 1 ORDER BY t.a + 1",
            "SELECT -a AS n FROM t GROUP BY a HAVING MAX(b) > 1 ORDER BY a + 1",
        ),
        (
            "SELECT t.a AS n FROM t UNION SELECT u.c AS n FROM u",
            "SELECT a AS n FROM t UNION SELECT c AS n FROM u",
        ),
        (
            "SELECT d.n FROM (SELECT t.a AS n FROM t) d JOIN (SELECT u.a AS n FROM u) e ON e.n = d.n",
            "SELECT d.n FROM (SELECT a AS n FROM t) d JOIN (SELECT a AS n FROM u) e ON e.n = d.n",
        ),
        (
            "WITH c AS (SELECT t.a AS n FROM t) SELECT c.n FROM c",
            "WITH c AS (SELECT a AS n FROM t) SELECT c.n FROM c",
        ),
        (
            "UPDATE t AS v SET a = v.b + 1 WHERE v.a = 1",
            "UPDATE t SET a = b + 1 WHERE a = 1",
        ),
        (
            "DELETE FROM t WHERE t.a = 1",
            "DELETE FROM t WHERE a = 1",
        ),
        (
            "INSERT INTO t SELECT u.a AS n, u.c AS m FROM u",
            "INSERT INTO t SELECT a AS n, c AS m FROM u",
        ),
        (
            "INSERT INTO t VALUES (1, 2) ON CONFLICT (a) \
             DO UPDATE SET b = t.b + excluded.b WHERE t.a > 1",
            "INSERT INTO t VALUES (1, 2) ON CONFLICT (a) \
             DO UPDATE SET b = b + excluded.b WHERE a > 1",
        ),
        (
            "EXPLAIN SELECT t.a AS n FROM t",
            "EXPLAIN SELECT a AS n FROM t",
        ),
    ] {
        assert_eq!(dropped(qualified), format!("{:?}", parsed(plain)), "{qualified}");
    }
}

#[test]
fn a_qualifier_that_tells_two_columns_apart_stays() {
    for sql in [
        "SELECT t.a, u.a FROM t JOIN u ON t.a = u.a",
        "SELECT (SELECT MAX(u.c) FROM u WHERE u.a = t.a) FROM t",
        "SELECT x.a FROM t, LATERAL (SELECT u.a FROM u WHERE u.c = t.b) x",
        "UPDATE t SET b = (SELECT MAX(u.c) FROM u WHERE u.a = t.a)",
        // The columns of a view, of a CTE and one that t has not are unknown.
        "SELECT w.a FROM w",
        "WITH t AS (SELECT 1 AS a) SELECT t.a FROM t",
        "SELECT t.c FROM t",
    ] {
        assert_eq!(dropped(sql), format!("{:?}", parsed(sql)), "{sql}");
    }
}
