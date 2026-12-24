//! EXPLAIN shows what every source of a query is and the plan of the query behind it.

use crate::answers::{database, shown};
use citadel_sql::Connection;

const SETUP: &[&str] = &[
    "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, a INTEGER)",
    "CREATE TABLE u (id INTEGER NOT NULL PRIMARY KEY, b INTEGER)",
    "INSERT INTO t VALUES (1, 10), (2, 20)",
    "INSERT INTO u VALUES (1, 100)",
    "CREATE VIEW big AS SELECT id, a FROM t WHERE a > 5",
    "CREATE VIEW one AS SELECT id, a FROM t LIMIT 1",
    "CREATE MATERIALIZED VIEW kept AS SELECT id, a FROM t",
    "CREATE TRIGGER big_u INSTEAD OF UPDATE ON big FOR EACH ROW BEGIN \
     UPDATE t SET a = NEW.a WHERE id = OLD.id; END",
    "CREATE TRIGGER one_d INSTEAD OF DELETE ON one FOR EACH ROW BEGIN \
     DELETE FROM t WHERE id = OLD.id; END",
    "CREATE TRIGGER one_i INSTEAD OF INSERT ON one FOR EACH ROW BEGIN \
     INSERT INTO t VALUES (NEW.id, NEW.a); END",
];

fn check(cases: &[(&str, &[&str])]) {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in SETUP {
        conn.execute(sql).unwrap();
    }
    for begin in ["BEGIN READ ONLY", "BEGIN"] {
        conn.execute(begin).unwrap();
        for (sql, plan) in cases {
            let explained = shown(&conn, &format!("EXPLAIN {sql}"));
            assert_eq!(explained, *plan, "{begin}: {sql}");
        }
        conn.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn a_query_in_from_shows_its_plan() {
    check(&[
        (
            "SELECT a FROM (SELECT a FROM t WHERE id = 1 LIMIT 9) AS d \
             WHERE a > 5 ORDER BY a LIMIT 3",
            &[
                "SCAN SUBQUERY d",
                "  SEARCH TABLE t USING PRIMARY KEY (id = 1) of 2 rows",
                "  LIMIT 9",
                "FILTER",
                "SORT",
                "LIMIT 3",
            ],
        ),
        (
            "SELECT DISTINCT a FROM (SELECT * FROM (SELECT * FROM t LIMIT 2) AS i OFFSET 0) AS o",
            &[
                "SCAN SUBQUERY o",
                "  SCAN SUBQUERY i",
                "    SCAN TABLE t rows=2",
                "    LIMIT 2",
                "  OFFSET 0",
                "DISTINCT",
            ],
        ),
        (
            "SELECT COUNT(*) FROM (SELECT a FROM t UNION SELECT b FROM u) AS d",
            &[
                "SCAN SUBQUERY d",
                "  UNION",
                "    SCAN TABLE t rows=2",
                "    SCAN TABLE u rows=1",
                "AGGREGATE",
            ],
        ),
        (
            "SELECT d.a, u.b FROM (SELECT * FROM t) AS d JOIN u ON u.id = d.id",
            &[
                "SCAN SUBQUERY d",
                "  SCAN TABLE t rows=2",
                "SCAN TABLE u rows=1",
                "NESTED LOOP",
            ],
        ),
        (
            "SELECT x.b FROM t CROSS JOIN LATERAL (SELECT b FROM u WHERE u.id = t.id) AS x",
            &[
                "SCAN TABLE t rows=2",
                "SCAN LATERAL SUBQUERY x",
                "CROSS JOIN",
            ],
        ),
        // A name in FROM that a view has as well is the query's.
        (
            "SELECT a FROM (SELECT 1 AS a) AS big",
            &["SCAN SUBQUERY big", "  CONSTANT ROW"],
        ),
    ]);
}

#[test]
fn a_source_is_not_in_the_plan_if_the_query_reads_its_table() {
    check(&[
        (
            "SELECT a FROM big WHERE id = 2",
            &["SEARCH TABLE t AS big USING PRIMARY KEY (id = 2) of 2 rows"],
        ),
        (
            "SELECT DISTINCT k FROM (SELECT * FROM (SELECT id AS k FROM t) AS i) AS o WHERE k = 1",
            &[
                "SEARCH TABLE t AS o USING PRIMARY KEY (id = 1) of 2 rows",
                "DISTINCT",
            ],
        ),
        (
            "WITH c AS (SELECT * FROM t) SELECT a FROM c WHERE id = 1",
            &["SEARCH TABLE t AS c USING PRIMARY KEY (id = 1) of 2 rows"],
        ),
    ]);
}

#[test]
fn a_view_shows_its_plan() {
    check(&[
        (
            "SELECT a FROM one AS o WHERE a > 5 GROUP BY a",
            &[
                "SCAN VIEW one AS o",
                "  SCAN TABLE t rows=2",
                "  LIMIT 1",
                "FILTER",
                "GROUP BY",
            ],
        ),
        (
            "SELECT t.id, big.a FROM t LEFT JOIN big ON big.id = t.id",
            &[
                "SCAN TABLE t rows=2",
                "SCAN VIEW big",
                "  SCAN TABLE t rows=2",
                "  FILTER",
                "LEFT JOIN",
            ],
        ),
        (
            "SELECT a FROM kept WHERE id = 2",
            &["SEARCH TABLE kept USING PRIMARY KEY (id = 2) of 2 rows"],
        ),
    ]);
}

#[test]
fn rows_that_no_table_holds_are_named_by_what_gives_them() {
    check(&[
        (
            "SELECT value FROM json_each(CAST('[1]' AS JSON)) AS e WHERE value > 1",
            &["SCAN FUNCTION json_each AS e", "FILTER"],
        ),
        (
            "SELECT x FROM JSON_TABLE(CAST('[1]' AS JSON), '$[*]' COLUMNS (x INT PATH '$')) AS j",
            &["SCAN JSON_TABLE j"],
        ),
        (
            "SELECT table_name FROM information_schema.tables ORDER BY table_name",
            &["SCAN SYSTEM TABLE information_schema.tables", "SORT"],
        ),
        (
            "SELECT name FROM timezone_names() LIMIT 1",
            &["SCAN SYSTEM TABLE timezone_names", "LIMIT 1"],
        ),
        (
            "SELECT 1 WHERE 1 = 2 LIMIT 5",
            &["CONSTANT ROW", "FILTER", "LIMIT 5"],
        ),
        ("SELECT (SELECT 1)", &["CONSTANT ROW", "SUBQUERY"]),
    ]);
}

#[test]
fn a_name_stands_for_a_cte_only_where_the_query_sees_it() {
    check(&[
        (
            "WITH t AS (SELECT * FROM t WHERE id = 2) SELECT x.a FROM t AS x CROSS JOIN t AS y",
            &[
                "WITH t AS",
                "  SEARCH TABLE t USING PRIMARY KEY (id = 2) of 2 rows",
                "SCAN CTE t AS x",
                "SCAN CTE t AS y",
                "CROSS JOIN",
            ],
        ),
        // A CTE that is read once is a query in FROM.
        (
            "WITH t AS (SELECT * FROM t WHERE id = 2) SELECT u.b FROM t JOIN u ON u.id = t.id",
            &[
                "SCAN SUBQUERY t",
                "  SEARCH TABLE t USING PRIMARY KEY (id = 2) of 2 rows",
                "SCAN TABLE u rows=1",
                "NESTED LOOP",
            ],
        ),
        (
            "WITH a AS (SELECT 1 AS x), b AS (SELECT l.x FROM a AS l CROSS JOIN a AS r) \
             SELECT d.x FROM (SELECT x FROM b UNION ALL SELECT x FROM b) AS d",
            &[
                "WITH a AS",
                "  CONSTANT ROW",
                "WITH b AS",
                "  SCAN CTE a AS l",
                "  SCAN CTE a AS r",
                "  CROSS JOIN",
                "SCAN SUBQUERY d",
                "  UNION ALL",
                "    SCAN CTE b",
                "    SCAN CTE b",
            ],
        ),
        // A view reads the tables it was made for.
        (
            "WITH t AS (SELECT 1 AS id) SELECT a FROM one",
            &[
                "WITH t AS",
                "  CONSTANT ROW",
                "SCAN VIEW one",
                "  SCAN TABLE t rows=2",
                "  LIMIT 1",
            ],
        ),
        (
            "WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM n WHERE i < 3) \
             SELECT x.i FROM n AS x RIGHT JOIN n AS y ON y.i = x.i",
            &[
                "WITH n AS",
                "  UNION ALL",
                "    CONSTANT ROW",
                "    SCAN CTE n",
                "    FILTER",
                "SCAN CTE n AS x",
                "SCAN CTE n AS y",
                "RIGHT JOIN",
            ],
        ),
    ]);
}

#[test]
fn a_set_operation_shows_the_steps_after_it() {
    check(&[(
        "SELECT id FROM t UNION ALL SELECT id FROM u ORDER BY id LIMIT 2 OFFSET 1",
        &[
            "UNION ALL",
            "  SCAN TABLE t rows=2",
            "  SCAN TABLE u rows=1",
            "SORT",
            "OFFSET 1",
            "LIMIT 2",
        ],
    )]);
}

#[test]
fn a_change_shows_how_it_finds_its_rows() {
    check(&[
        (
            "UPDATE t SET a = (SELECT MAX(b) FROM u) WHERE id = 1",
            &[
                "UPDATE SEARCH TABLE t USING PRIMARY KEY (id = 1) of 2 rows",
                "SUBQUERY",
            ],
        ),
        (
            "DELETE FROM t WHERE id IN (SELECT id FROM u)",
            &["DELETE FROM SCAN TABLE t rows=2", "SUBQUERY"],
        ),
        (
            "UPDATE big SET a = 1 WHERE id = 2",
            &["UPDATE SEARCH TABLE t AS big USING PRIMARY KEY (id = 2) of 2 rows"],
        ),
        (
            "DELETE FROM one WHERE a = (SELECT 1)",
            &[
                "DELETE FROM SCAN VIEW one",
                "  SCAN TABLE t rows=2",
                "  LIMIT 1",
                "FILTER",
                "SUBQUERY",
            ],
        ),
        (
            "INSERT INTO one VALUES (3, (SELECT 1)), (4, 2)",
            &["INSERT INTO one (2 rows)", "SUBQUERY"],
        ),
        (
            "INSERT INTO u SELECT d.id, d.a FROM (SELECT * FROM t LIMIT 2) AS d",
            &[
                "INSERT INTO u ... SELECT",
                "SCAN SUBQUERY d",
                "  SCAN TABLE t rows=2",
                "  LIMIT 2",
            ],
        ),
        (
            "WITH c AS (SELECT 1 AS x), \
             gone AS (DELETE FROM t WHERE id = 1 RETURNING id), \
             added AS (INSERT INTO u SELECT x, x FROM c RETURNING id) \
             SELECT gone.id FROM gone CROSS JOIN added",
            &[
                "WITH c AS",
                "  CONSTANT ROW",
                "WITH gone AS",
                "  DELETE FROM SEARCH TABLE t USING PRIMARY KEY (id = 1) of 2 rows",
                "WITH added AS",
                "  INSERT INTO u ... SELECT",
                "  SCAN CTE c",
                "SCAN CTE gone",
                "SCAN CTE added",
                "CROSS JOIN",
            ],
        ),
    ]);
}

#[test]
fn a_statement_that_cannot_run_has_no_plan() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in SETUP.iter().chain(&[
        "CREATE VIEW first AS SELECT id FROM t LIMIT 1",
        "CREATE VIEW second AS SELECT id FROM first LIMIT 1",
        "DROP VIEW first",
        "CREATE VIEW first AS SELECT id FROM second LIMIT 1",
    ]) {
        conn.execute(sql).unwrap();
    }
    for sql in [
        "SELECT * FROM nowhere",
        "SELECT * FROM (SELECT * FROM nowhere) AS d",
        "SELECT * FROM t JOIN nowhere ON nowhere.id = t.id",
        "SELECT * FROM t(5)",
        "SELECT * FROM t JOIN u() ON u.id = t.id",
        "SELECT * FROM first",
        "WITH a AS (SELECT * FROM b), b AS (SELECT 1 AS x) SELECT * FROM a",
        "INSERT INTO nowhere VALUES (1)",
        "INSERT INTO big VALUES (3, 30)",
        "INSERT INTO kept VALUES (3, 30)",
        "UPDATE nowhere SET a = 1",
        "UPDATE one SET a = 1",
        "UPDATE kept SET a = 1",
        "DELETE FROM big",
        "DELETE FROM kept",
    ] {
        let error = conn.execute(sql).unwrap_err().to_string();
        let explained = conn.execute(&format!("EXPLAIN {sql}")).unwrap_err();
        assert_eq!(explained.to_string(), error, "{sql}");
    }
}
