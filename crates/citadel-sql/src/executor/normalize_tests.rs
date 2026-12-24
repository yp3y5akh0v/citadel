use super::*;
use crate::Connection;
use citadel::{Argon2Profile, DatabaseBuilder};

/// The tables t (id, a, b) and u (id, c), and views of t.
fn schema() -> SchemaManager {
    let db = DatabaseBuilder::new("")
        .passphrase(b"normalize")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        "CREATE TABLE u (id INTEGER PRIMARY KEY, c INTEGER)",
        "CREATE VIEW whole AS SELECT * FROM t",
        "CREATE VIEW big AS SELECT t.id AS id, t.a AS Size FROM t WHERE t.b > 1",
        "CREATE VIEW named (key, size) AS SELECT id, a FROM t",
        "CREATE VIEW keyed (key) AS SELECT * FROM t",
        "CREATE VIEW nested AS SELECT size AS a FROM big WHERE id > 2",
        "CREATE VIEW page AS SELECT * FROM t LIMIT 1",
        "CREATE VIEW totals AS SELECT a, COUNT(*) AS n FROM t GROUP BY a",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);
    SchemaManager::load(&db).unwrap()
}

/// Checks that each statement has the form of the one beside it. SQL that is stored can have
/// qualifiers which a submitted statement must not have, so `parse_sql` lets them pass.
fn check(cases: &[(&str, &str)]) {
    let schema = schema();
    let parsed = |sql: &str| parse_sql(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    for (sql, form) in cases {
        let mut stmt = parsed(sql);
        normalize(&schema, &mut stmt);
        assert_eq!(format!("{stmt:?}"), format!("{:?}", parsed(form)), "{sql}");
    }
}

fn check_unchanged(statements: &[&str]) {
    let cases: Vec<_> = statements.iter().map(|sql| (*sql, *sql)).collect();
    check(&cases);
}

#[test]
fn a_source_that_shows_columns_of_one_table_gives_way_to_it() {
    check(&[
        (
            "SELECT a FROM whole WHERE id = 5",
            "SELECT a FROM t AS whole WHERE id = 5",
        ),
        ("SELECT * FROM whole AS w", "SELECT * FROM t AS w"),
        (
            "SELECT size FROM big WHERE id = 5",
            "SELECT a AS size FROM t AS big WHERE b > 1 AND id = 5",
        ),
        (
            "SELECT * FROM big",
            "SELECT id, a AS Size FROM t AS big WHERE b > 1",
        ),
        (
            "SELECT * FROM named",
            "SELECT id AS key, a AS size FROM t AS named",
        ),
        (
            "SELECT n.size + 1 FROM named n WHERE n.key IN (1, 2) ORDER BY n.size LIMIT 3",
            "SELECT a + 1 AS \"n.size + 1\" FROM t n WHERE id IN (1, 2) ORDER BY a LIMIT 3",
        ),
        (
            "SELECT * FROM keyed WHERE key = 1",
            "SELECT id AS key, a, b FROM t AS keyed WHERE id = 1",
        ),
        (
            "SELECT a FROM nested",
            "SELECT a FROM t AS nested WHERE b > 1 AND id > 2",
        ),
        (
            "SELECT d.x FROM (SELECT t.a AS x FROM t WHERE t.b = 1) AS d WHERE d.x > 2",
            "SELECT a AS \"d.x\" FROM t AS d WHERE b = 1 AND a > 2",
        ),
        (
            "SELECT t.a FROM (SELECT t.id AS a, t.a AS \"t.a\" FROM t) AS t",
            "SELECT a AS \"t.a\" FROM t AS t",
        ),
        (
            "SELECT id FROM LATERAL (SELECT id FROM t) AS d",
            "SELECT id FROM t AS d",
        ),
        (
            "WITH c AS (SELECT id AS key, a FROM t) SELECT a FROM c WHERE key = 5",
            "SELECT a FROM t AS c WHERE id = 5",
        ),
        (
            "WITH c (x) AS (SELECT a FROM t), d AS (SELECT x FROM c WHERE x > 1) SELECT x FROM d",
            "SELECT a AS x FROM t AS d WHERE a > 1",
        ),
        (
            "SELECT size, COUNT(*) AS n FROM big GROUP BY size HAVING n > 1",
            "SELECT a AS size, COUNT(*) AS n FROM t AS big WHERE b > 1 GROUP BY a HAVING n > 1",
        ),
        (
            "INSERT INTO u SELECT id, size FROM big",
            "INSERT INTO u SELECT id, a AS size FROM t AS big WHERE b > 1",
        ),
        (
            "EXPLAIN SELECT key FROM named",
            "EXPLAIN SELECT id AS key FROM t AS named",
        ),
        // A name that nothing has is an error on the table too.
        ("SELECT nope FROM named", "SELECT nope FROM t AS named"),
    ]);
}

#[test]
fn a_source_in_a_subquery_gives_way_too() {
    check(&[
        (
            "SELECT id FROM u WHERE id > 1 AND c IN (SELECT v.size FROM big v WHERE v.id = u.id)",
            "SELECT id FROM u WHERE id > 1 \
             AND c IN (SELECT v.a AS \"v.size\" FROM t v WHERE b > 1 AND v.id = u.id)",
        ),
        (
            "UPDATE u SET c = (SELECT MAX(size) FROM big WHERE big.id < u.id)",
            "UPDATE u SET c = (SELECT MAX(a) AS \"MAX(size)\" FROM t AS big \
             WHERE b > 1 AND big.id < u.id)",
        ),
        // `c` is a column of the row around the subquery.
        (
            "DELETE FROM u WHERE EXISTS (SELECT 1 FROM named WHERE size = c)",
            "DELETE FROM u WHERE EXISTS (SELECT 1 FROM t AS named WHERE a = c)",
        ),
        (
            "SELECT x.key FROM u JOIN LATERAL (SELECT * FROM named n WHERE n.key = u.c) x ON TRUE",
            "SELECT x.key FROM u \
             JOIN LATERAL (SELECT id AS key, a AS size FROM t n WHERE n.id = u.c) x ON TRUE",
        ),
        (
            "SELECT x.key FROM u JOIN LATERAL (SELECT n.key FROM named n WHERE n.key = u.c) x ON TRUE",
            "SELECT x.key FROM u \
             JOIN LATERAL (SELECT n.id AS key FROM t n WHERE n.id = u.c) x ON TRUE",
        ),
    ]);
}

#[test]
fn a_source_that_shows_all_of_a_relation_gives_way_to_it() {
    check(&[
        (
            "SELECT id FROM (SELECT * FROM page WHERE a > 1) AS d WHERE d.b = 2",
            "SELECT id FROM page AS d WHERE a > 1 AND d.b = 2",
        ),
        (
            "SELECT id FROM whole AS w WHERE EXISTS (SELECT 1 FROM u WHERE u.id = w.b)",
            "SELECT id FROM t AS w WHERE EXISTS (SELECT 1 FROM u WHERE u.id = w.b)",
        ),
    ]);
}

#[test]
fn a_source_stays_where_the_table_would_read_something_else() {
    check_unchanged(&[
        // The table has a column that the source does not show.
        "SELECT b FROM big",
        "SELECT id FROM big WHERE b = 1",
        "SELECT size AS b, COUNT(*) FROM big GROUP BY b",
        "SELECT id FROM u WHERE EXISTS (SELECT 1 FROM big WHERE big.id = u.id AND b = 1)",
        // The source has two columns of the name.
        "SELECT x FROM (SELECT id AS x, a AS x FROM t) AS d",
        // Stored SQL can name a source that does not exist. The name of the column counts then.
        "SELECT z.a FROM (SELECT id AS a, a AS id FROM t) AS d",
        "SELECT id FROM u WHERE c = (SELECT MAX(z.a) FROM (SELECT id AS a FROM t) AS d)",
        // A subquery reads the row by the names that the source has for its columns.
        "SELECT id FROM big WHERE EXISTS (SELECT 1 FROM u WHERE u.id = big.size)",
        // The condition of the source calls the table by its name.
        "SELECT id FROM u \
         WHERE EXISTS (SELECT 1 FROM (SELECT id FROM t WHERE t.a > 1) AS d WHERE d.id = u.id)",
        // The source has other rows than the table, or fewer.
        "SELECT id FROM page WHERE id = 5",
        "SELECT n FROM totals WHERE a = 1",
        "SELECT id FROM (SELECT DISTINCT id FROM t) AS d",
        "SELECT a FROM (SELECT a FROM t GROUP BY a) AS d",
        "SELECT id FROM (SELECT id FROM t ORDER BY a) AS d",
        "SELECT id FROM (SELECT id FROM t OFFSET 1) AS d",
        "SELECT n FROM (SELECT COUNT(*) AS n FROM t) AS d",
        "SELECT a FROM (SELECT a FROM t HAVING COUNT(*) > 1) AS d",
        "SELECT x FROM (SELECT a + 1 AS x FROM t) AS d",
        "SELECT id FROM (SELECT id FROM t WHERE a IN (SELECT c FROM u)) AS d",
        "SELECT id FROM (SELECT x.id FROM t AS x JOIN u ON u.id = x.id) AS d",
        "SELECT id FROM (SELECT id FROM t UNION SELECT id FROM u) AS d",
        "SELECT big.id FROM big JOIN u ON u.id = big.id",
        "SELECT d.id FROM (SELECT id FROM t) AS d JOIN u ON u.id = d.id",
        "SELECT id FROM (WITH p AS (SELECT 1 AS x) SELECT id FROM t) AS d",
        // The source has an error.
        "SELECT id FROM (SELECT id, nope FROM t) AS d",
        // The name of the table is a CTE for the query.
        "WITH t AS (SELECT 1 AS id) SELECT id FROM big WHERE id IN (SELECT id FROM t)",
    ]);
}

#[test]
fn a_cte_moves_to_the_only_place_that_reads_it() {
    check(&[
        (
            "WITH p AS (SELECT id FROM t LIMIT 1) SELECT id FROM p AS x",
            "SELECT id FROM (SELECT id FROM t LIMIT 1) AS x",
        ),
        (
            "WITH p (k) AS (SELECT id FROM t LIMIT 1) SELECT u.c FROM u JOIN p ON p.k = u.id",
            "SELECT u.c FROM u JOIN (SELECT id AS k FROM t LIMIT 1) AS p ON p.k = u.id",
        ),
        (
            "WITH p AS (SELECT id FROM t LIMIT 1), q AS (SELECT id FROM p LIMIT 2) \
             SELECT id FROM q UNION SELECT id FROM u",
            "SELECT id FROM (SELECT id FROM (SELECT id FROM t LIMIT 1) AS p LIMIT 2) AS q \
             UNION SELECT id FROM u",
        ),
        // The CTE reads the table of its own name.
        (
            "WITH t AS (SELECT id FROM t LIMIT 1) SELECT id FROM t",
            "SELECT id FROM (SELECT id FROM t LIMIT 1) AS t",
        ),
        // The CTE has the name of a function.
        (
            "WITH f AS (SELECT id FROM t LIMIT 1) \
             SELECT z.id FROM f(1) AS x JOIN f(2) AS y ON TRUE JOIN f AS z ON TRUE",
            "SELECT z.id FROM f(1) AS x JOIN f(2) AS y ON TRUE \
             JOIN (SELECT id FROM t LIMIT 1) AS z ON TRUE",
        ),
        // The CTE inside hides the one around it.
        (
            "WITH p AS (SELECT id FROM t LIMIT 1) \
             SELECT id FROM (WITH p AS (SELECT c AS id FROM u LIMIT 1) SELECT id FROM p) AS d",
            "WITH p AS (SELECT id FROM t LIMIT 1) \
             SELECT id FROM (SELECT id FROM (SELECT c AS id FROM u LIMIT 1) AS p) AS d",
        ),
    ]);
}

#[test]
fn a_cte_stays_where_moving_it_would_change_what_it_is() {
    check_unchanged(&[
        "WITH p AS (SELECT id FROM t LIMIT 1) SELECT x.id FROM p AS x JOIN p AS y ON y.id = x.id",
        "WITH p AS (SELECT id FROM t LIMIT 1) SELECT id FROM u WHERE id IN (SELECT id FROM p)",
        "WITH p AS (SELECT id FROM t LIMIT 1) \
         SELECT u.id FROM u JOIN LATERAL (SELECT id FROM p WHERE p.id = u.id) AS l ON TRUE",
        "WITH p AS (SELECT id FROM t LIMIT 1) SELECT id FROM u",
        // The aliases do not fit the select list, or one would change what GROUP BY names.
        "WITH p (x, y) AS (SELECT id FROM t LIMIT 1) SELECT x FROM p",
        "WITH p (x) AS (SELECT * FROM t LIMIT 1) SELECT x FROM p",
        "WITH p (b, n) AS (SELECT a, COUNT(*) FROM t GROUP BY a) SELECT b FROM p",
        // `u` is the table for the first CTE and a CTE for the query.
        "WITH p AS (SELECT id FROM u LIMIT 1), u AS (SELECT 1 AS id) \
         SELECT p.id FROM p JOIN u ON u.id = p.id JOIN u AS w ON w.id = p.id",
        // The first CTE reads the table before the second one empties it.
        "WITH p AS (SELECT id FROM t LIMIT 1), d AS (DELETE FROM t RETURNING id) SELECT id FROM p",
        "WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM n WHERE i < 3) \
         SELECT i FROM n",
    ]);
}

#[test]
fn a_statement_on_one_table_loses_its_qualifiers() {
    check(&[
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
            "SELECT d.n FROM (SELECT t.a AS n FROM t) d JOIN (SELECT u.c AS n FROM u) e ON e.n = d.n",
            "SELECT d.n FROM (SELECT a AS n FROM t) d JOIN (SELECT c AS n FROM u) e ON e.n = d.n",
        ),
        // No row stands around the subquery.
        (
            "SELECT (SELECT t.a FROM t WHERE t.id = 1)",
            "SELECT (SELECT a AS \"t.a\" FROM t WHERE id = 1)",
        ),
        (
            "SELECT t.a AS n FROM t WHERE t.b IN (SELECT c FROM u)",
            "SELECT a AS n FROM t WHERE b IN (SELECT c FROM u)",
        ),
        // The name t is the table inside the CTE and in the query beside the one that has it.
        (
            "WITH t AS (SELECT t.a AS n FROM t) SELECT l.n FROM t AS l JOIN t AS r ON l.n = r.n",
            "WITH t AS (SELECT a AS n FROM t) SELECT l.n FROM t AS l JOIN t AS r ON l.n = r.n",
        ),
        (
            "SELECT y.n FROM (WITH t AS (SELECT 1 AS n) SELECT l.n FROM t AS l JOIN t ON TRUE) x \
             JOIN (SELECT t.a AS n FROM t) y ON TRUE",
            "SELECT y.n FROM (WITH t AS (SELECT 1 AS n) SELECT l.n FROM t AS l JOIN t ON TRUE) x \
             JOIN (SELECT a AS n FROM t) y ON TRUE",
        ),
        (
            "UPDATE t AS v SET a = v.b + 1 WHERE v.a = 1",
            "UPDATE t SET a = b + 1 WHERE a = 1",
        ),
        ("DELETE FROM t WHERE t.a = 1", "DELETE FROM t WHERE a = 1"),
        (
            "INSERT INTO t VALUES (1, 2, (SELECT u.c FROM u WHERE u.id = 1)) ON CONFLICT (id) \
             DO UPDATE SET b = t.b + excluded.b WHERE t.a > 1",
            "INSERT INTO t VALUES (1, 2, (SELECT c AS \"u.c\" FROM u WHERE id = 1)) \
             ON CONFLICT (id) DO UPDATE SET b = b + excluded.b WHERE a > 1",
        ),
        (
            "EXPLAIN SELECT t.a AS n FROM t",
            "EXPLAIN SELECT a AS n FROM t",
        ),
    ]);
}

#[test]
fn a_qualifier_that_tells_two_columns_apart_stays() {
    check_unchanged(&[
        "SELECT t.id, u.id FROM t JOIN u ON t.id = u.id",
        "SELECT (SELECT MAX(u.c) FROM u WHERE u.id = t.id) FROM t",
        "SELECT x.id FROM t, LATERAL (SELECT u.id FROM u WHERE u.c = t.b) x",
        "UPDATE t SET b = (SELECT MAX(u.c) FROM u WHERE u.id = t.id)",
        // The columns of a view that is run, of a CTE and one that t has not are unknown.
        "SELECT totals.a FROM totals",
        "WITH t AS (SELECT 1 AS a) SELECT t.a FROM t WHERE t.a IN (SELECT x.a FROM t AS x)",
        "WITH RECURSIVE t AS (SELECT 1 AS a UNION ALL SELECT t.a + 1 FROM t WHERE t.a < 3) \
         SELECT a FROM t",
        "SELECT t.c FROM t",
    ]);
}
