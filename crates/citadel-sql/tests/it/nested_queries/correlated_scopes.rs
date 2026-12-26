//! Subqueries that read the row of the query around them, whatever the shape
//! of their correlation and wherever that row comes from.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, SqlError, Value};

fn database(directory: &std::path::Path) -> citadel::Database {
    DatabaseBuilder::new(directory.join("scopes.db"))
        .passphrase(b"correlated-scopes")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap()
}

/// t1: (1, a 1, b NULL), (2, a 2, b 1), (3, a 1, b 2); t2: (1, e 1), (2, e 5).
fn setup(connection: &Connection<'_>) {
    for sql in [
        "CREATE TABLE t1 (id INTEGER NOT NULL PRIMARY KEY, a INTEGER, b INTEGER)",
        "CREATE TABLE t2 (id INTEGER NOT NULL PRIMARY KEY, e INTEGER)",
        "INSERT INTO t1 VALUES (1, 1, NULL), (2, 2, 1), (3, 1, 2)",
        "INSERT INTO t2 VALUES (1, 1), (2, 5)",
    ] {
        connection.execute(sql).unwrap();
    }
}

fn rows(connection: &Connection<'_>, sql: &str) -> Vec<Vec<Value>> {
    connection
        .query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .rows
}

fn ints(values: &[&[i64]]) -> Vec<Vec<Value>> {
    values
        .iter()
        .map(|row| row.iter().map(|&value| Value::Integer(value)).collect())
        .collect()
}

fn with_setup(check: impl FnOnce(&Connection<'_>)) {
    let directory = tempfile::tempdir().unwrap();
    let database = database(directory.path());
    let connection = Connection::open(&database).unwrap();
    setup(&connection);
    check(&connection);
}

#[test]
fn correlated_aggregates_keep_the_comparisons_collation() {
    with_setup(|connection| {
        for (collation, other) in [("NOCASE", "A"), ("RTRIM", "a ")] {
            connection
                .execute("CREATE TABLE words (id INTEGER PRIMARY KEY, k TEXT)")
                .unwrap();
            connection.execute(&format!("CREATE TABLE tags (id INTEGER PRIMARY KEY, k TEXT COLLATE {collation}, n INTEGER)")).unwrap();
            connection
                .execute(&format!(
                    "INSERT INTO words VALUES (1, 'a'), (2, '{other}'), (3, 'b')"
                ))
                .unwrap();
            connection
                .execute(&format!(
                    "INSERT INTO tags VALUES (1, 'a', 3), (2, '{other}', 5), (3, 'a', 7)"
                ))
                .unwrap();
            for index in ["", "CREATE INDEX by_tag ON tags(k)"] {
                if !index.is_empty() {
                    connection.execute(index).unwrap();
                }
                // The left column supplies the collation. Only the second comparison
                // treats the two spellings as the same key.
                let sql = "SELECT w.id, (SELECT SUM(t.n) FROM tags t WHERE w.k = t.k), \
                             (SELECT SUM(t.n) FROM tags t WHERE t.k = w.k), \
                             (SELECT COUNT(*) FROM tags t WHERE w.k = t.k) \
                           FROM words w ORDER BY w.id";
                let expected = vec![
                    vec![
                        Value::Integer(1),
                        Value::Integer(10),
                        Value::Integer(15),
                        Value::Integer(2),
                    ],
                    vec![
                        Value::Integer(2),
                        Value::Integer(5),
                        Value::Integer(15),
                        Value::Integer(1),
                    ],
                    vec![
                        Value::Integer(3),
                        Value::Null,
                        Value::Null,
                        Value::Integer(0),
                    ],
                ];
                assert_eq!(rows(connection, sql), expected, "{collation} {index}");
                assert_eq!(
                    connection
                        .prepare(sql)
                        .unwrap()
                        .query_collect(&[])
                        .unwrap()
                        .rows,
                    expected
                );
            }
            connection.execute("DROP TABLE tags").unwrap();
            connection.execute("DROP TABLE words").unwrap();
        }
    });
}

#[test]
fn correlated_results_keep_the_exact_value_of_each_outer_row() {
    with_setup(|connection| {
        connection
            .execute("CREATE TABLE zeros (id INTEGER PRIMARY KEY, n REAL)")
            .unwrap();
        for (id, value) in [(1, 0.0), (2, -0.0), (3, 0.0)] {
            connection
                .execute_params(
                    "INSERT INTO zeros VALUES ($1, $2)",
                    &[Value::Integer(id), Value::Real(value)],
                )
                .unwrap();
        }
        let result = rows(
            connection,
            "SELECT z.n, (SELECT z.n) FROM zeros z ORDER BY z.id",
        );
        assert_eq!(result.len(), 3);
        for (row, value) in result.iter().zip([0.0_f64, -0.0, 0.0]) {
            let [Value::Real(source), Value::Real(captured)] = row.as_slice() else {
                panic!("expected two reals, got {row:?}");
            };
            assert_eq!(source.to_bits(), value.to_bits());
            assert_eq!(captured.to_bits(), value.to_bits());
        }

        // A computed column can have different types in different rows.
        let result = rows(
            connection,
            "SELECT (SELECT o.n) FROM \
             (SELECT id, CASE WHEN id = 1 THEN 0 ELSE CAST(0 AS REAL) END AS n FROM t1) AS o \
             ORDER BY o.id",
        );
        assert!(matches!(result[0][0], Value::Integer(0)), "{result:?}");
        assert!(matches!(result[1][0], Value::Real(_)), "{result:?}");
    });
}

#[test]
fn non_equality_correlation_reads_the_outer_row() {
    with_setup(|connection| {
        // b <= NULL matches nothing, so only the NULL row has no smaller b.
        assert_eq!(
            rows(
                connection,
                "SELECT o.id FROM t1 AS o WHERE NOT EXISTS \
                 (SELECT 1 FROM t1 AS i WHERE i.b <= o.b) ORDER BY 1"
            ),
            ints(&[&[1]])
        );
        assert_eq!(
            rows(
                connection,
                "SELECT o.id FROM t1 AS o WHERE EXISTS \
                 (SELECT 1 FROM t1 AS i WHERE i.a < o.a) ORDER BY 1"
            ),
            ints(&[&[2]])
        );
        assert_eq!(
            rows(
                connection,
                "SELECT o.id FROM t1 AS o WHERE o.a IN \
                 (SELECT i.b FROM t1 AS i WHERE i.a > o.b) ORDER BY 1"
            ),
            Vec::<Vec<Value>>::new()
        );
        assert_eq!(
            rows(
                connection,
                "SELECT o.id, (SELECT MIN(s.e) FROM t2 AS s WHERE s.id <> o.id) \
                 FROM t1 AS o ORDER BY 1"
            ),
            ints(&[&[1, 5], &[2, 1], &[3, 1]])
        );
        assert_eq!(
            rows(
                connection,
                "SELECT o.id, (SELECT COUNT(*) FROM t1 AS i WHERE i.a <> o.a) \
                 FROM t1 AS o ORDER BY 1"
            ),
            ints(&[&[1, 1], &[2, 2], &[3, 1]])
        );
    });
}

#[test]
fn a_join_keeps_its_rows_when_a_subquery_reads_any_joined_table() {
    with_setup(|connection| {
        // The join pairs are (2, 1), (2, 3) and (3, 2).
        assert_eq!(
            rows(
                connection,
                "SELECT x.id, y.id FROM t1 AS x JOIN t1 AS y ON x.b = y.a \
                 WHERE EXISTS (SELECT 1 FROM t2 AS s WHERE s.e = y.id) ORDER BY 1, 2"
            ),
            ints(&[&[2, 1]])
        );
        assert_eq!(
            rows(
                connection,
                "SELECT x.id, y.id FROM t1 AS x JOIN t1 AS y ON x.b = y.a \
                 WHERE EXISTS (SELECT 1 FROM t2 AS s WHERE s.e = x.id) ORDER BY 1, 2"
            ),
            Vec::<Vec<Value>>::new()
        );
        assert_eq!(
            rows(
                connection,
                "SELECT x.id, (SELECT MIN(s.e) FROM t2 AS s WHERE s.id <> x.id) \
                 FROM t1 AS x JOIN t1 AS y ON x.b = y.a ORDER BY 1, 2"
            ),
            ints(&[&[2, 1], &[2, 1], &[3, 1]])
        );
    });
}

#[test]
fn aggregate_subqueries_over_no_rows_keep_their_empty_values() {
    with_setup(|connection| {
        assert_eq!(
            rows(
                connection,
                "SELECT o.id, (SELECT COUNT(*) FROM t2 AS s WHERE s.id = o.b) \
                 FROM t1 AS o ORDER BY 1"
            ),
            ints(&[&[1, 0], &[2, 1], &[3, 1]])
        );
        assert_eq!(
            rows(
                connection,
                "SELECT o.id, (SELECT COUNT(*) FROM t2 AS s WHERE s.e = o.a), \
                 (SELECT SUM(s.id) FROM t2 AS s WHERE s.e = o.a) FROM t1 AS o ORDER BY 1"
            ),
            vec![
                vec![Value::Integer(1), Value::Integer(1), Value::Integer(1)],
                vec![Value::Integer(2), Value::Integer(0), Value::Null],
                vec![Value::Integer(3), Value::Integer(1), Value::Integer(1)],
            ]
        );
        assert_eq!(
            rows(
                connection,
                "SELECT o.id FROM t1 AS o WHERE 0 = \
                 (SELECT COUNT(*) FROM t2 AS s WHERE s.e = o.a) ORDER BY 1"
            ),
            ints(&[&[2]])
        );
    });
}

#[test]
fn a_scalar_subquery_is_its_one_row_null_or_an_error() {
    with_setup(|connection| {
        assert_eq!(
            rows(
                connection,
                "SELECT o.id, (SELECT s.e FROM t2 AS s WHERE s.id = o.id) FROM t1 AS o ORDER BY 1"
            ),
            vec![
                vec![Value::Integer(1), Value::Integer(1)],
                vec![Value::Integer(2), Value::Integer(5)],
                vec![Value::Integer(3), Value::Null],
            ]
        );
        // The projection reads the outer row, so each row computes its own value.
        assert_eq!(
            rows(
                connection,
                "SELECT o.id, (SELECT s.e + o.id FROM t2 AS s WHERE s.id = o.a) \
                 FROM t1 AS o ORDER BY 1"
            ),
            ints(&[&[1, 2], &[2, 7], &[3, 4]])
        );
        // a = 1 matches rows 1 and 3.
        for sql in [
            "SELECT o.id, (SELECT i.id FROM t1 AS i WHERE i.a = o.a) FROM t1 AS o",
            "SELECT o.id FROM t1 AS o WHERE o.id = (SELECT i.id FROM t1 AS i WHERE i.a = o.a)",
        ] {
            let error = connection.query(sql).unwrap_err();
            assert!(
                matches!(error, SqlError::SubqueryMultipleRows),
                "{sql}: {error}"
            );
        }
    });
}

#[test]
fn in_subqueries_keep_their_non_equality_conditions() {
    with_setup(|connection| {
        assert_eq!(
            rows(
                connection,
                "SELECT o.id FROM t1 AS o WHERE o.a IN \
                 (SELECT s.e FROM t2 AS s WHERE s.id = o.a AND s.e > o.b) ORDER BY 1"
            ),
            Vec::<Vec<Value>>::new()
        );
    });
}

#[test]
fn views_ctes_and_derived_tables_supply_the_outer_row() {
    with_setup(|connection| {
        connection
            .execute("CREATE VIEW v AS SELECT id, a, b FROM t1")
            .unwrap();
        for sql in [
            "SELECT o.id FROM v AS o WHERE EXISTS \
             (SELECT 1 FROM t1 AS i WHERE i.a < o.a) ORDER BY 1",
            "WITH c AS (SELECT id, a FROM t1) SELECT c.id FROM c WHERE EXISTS \
             (SELECT 1 FROM t1 AS i WHERE i.a < c.a) ORDER BY 1",
            "SELECT d.k FROM (SELECT id AS k, a AS n FROM t1) AS d WHERE EXISTS \
             (SELECT 1 FROM t1 AS i WHERE i.a < d.n) ORDER BY 1",
        ] {
            assert_eq!(rows(connection, sql), ints(&[&[2]]), "{sql}");
        }
        // The join pairs are (1, 2), (2, 3) and (3, 2); only y = 2 has b = 1.
        assert_eq!(
            rows(
                connection,
                "WITH c AS (SELECT id, a FROM t1) SELECT c.id, y.id FROM c \
                 JOIN t1 AS y ON c.a = y.b WHERE EXISTS \
                 (SELECT 1 FROM t2 AS s WHERE s.e = y.b) ORDER BY 1, 2"
            ),
            ints(&[&[1, 2], &[3, 2]])
        );
    });
}

#[test]
fn a_transaction_reads_joined_rows_through_subqueries() {
    with_setup(|connection| {
        connection.execute("BEGIN").unwrap();
        assert_eq!(
            rows(
                connection,
                "SELECT x.id, y.id FROM t1 AS x JOIN t1 AS y ON x.b = y.a \
                 WHERE EXISTS (SELECT 1 FROM t2 AS s WHERE s.e = y.id) ORDER BY 1, 2"
            ),
            ints(&[&[2, 1]])
        );
        assert_eq!(
            rows(
                connection,
                "SELECT x.id, y.id FROM t1 AS x JOIN t1 AS y ON x.b = y.a \
                 WHERE y.id IN (SELECT s.e FROM t2 AS s) ORDER BY 1, 2"
            ),
            ints(&[&[2, 1]])
        );
        assert_eq!(
            rows(
                connection,
                "SELECT o.id, (SELECT COUNT(*) FROM t1 AS i WHERE i.a <> o.a) \
                 FROM t1 AS o ORDER BY 1"
            ),
            ints(&[&[1, 1], &[2, 2], &[3, 1]])
        );
        connection.execute("COMMIT").unwrap();
    });
}

#[test]
fn a_join_condition_cannot_read_a_joined_row_through_a_subquery() {
    with_setup(|connection| {
        let error = connection
            .query(
                "SELECT x.id FROM t1 AS x JOIN t1 AS y \
                 ON y.a IN (SELECT s.e FROM t2 AS s WHERE s.id = x.id)",
            )
            .unwrap_err();
        assert!(
            error.to_string().contains("JOIN condition"),
            "unexpected error: {error}"
        );
    });
}

#[test]
fn a_captured_scalar_compares_with_the_other_operands_collation() {
    let directory = tempfile::tempdir().unwrap();
    let database = database(directory.path());
    let connection = Connection::open(&database).unwrap();
    for sql in [
        "CREATE TABLE n (id INTEGER NOT NULL PRIMARY KEY, name TEXT COLLATE NOCASE)",
        "INSERT INTO n VALUES (1, 'abc'), (2, 'xyz')",
    ] {
        connection.execute(sql).unwrap();
    }
    // The scalar subquery is on the left and has no collation of its own, so
    // NOCASE comes from the right operand.
    assert_eq!(
        rows(
            &connection,
            "SELECT o.id FROM n AS o WHERE \
             (SELECT UPPER(i.name) FROM n AS i WHERE i.id = o.id) = o.name ORDER BY 1"
        ),
        ints(&[&[1], &[2]])
    );
}

#[test]
fn ordering_grouping_and_nesting_read_the_outer_row() {
    with_setup(|connection| {
        assert_eq!(
            rows(
                connection,
                "SELECT o.id FROM t1 AS o ORDER BY \
                 (SELECT COUNT(*) FROM t1 AS i WHERE i.a < o.a), o.id"
            ),
            ints(&[&[1], &[3], &[2]])
        );
        assert_eq!(
            rows(
                connection,
                "SELECT o.a, COUNT(*) FROM t1 AS o GROUP BY o.a HAVING EXISTS \
                 (SELECT 1 FROM t2 AS s WHERE s.e = o.a) ORDER BY 1"
            ),
            ints(&[&[1, 2]])
        );
        assert_eq!(
            rows(
                connection,
                "SELECT o.id FROM t1 AS o WHERE EXISTS (SELECT 1 FROM t2 AS s WHERE EXISTS \
                 (SELECT 1 FROM t1 AS i WHERE i.a = o.a AND i.id <> o.id AND s.e = i.a)) \
                 ORDER BY 1"
            ),
            ints(&[&[1], &[3]])
        );
    });
}

#[test]
fn internal_subquery_slots_do_not_expand_wildcards_or_shadow_columns() {
    let directory = tempfile::tempdir().unwrap();
    let database = database(directory.path());
    let connection = Connection::open(&database).unwrap();
    connection
        .execute(
            "CREATE TABLE slots (id INTEGER PRIMARY KEY, __captured_4 INTEGER, \
        __corr_4 INTEGER, __win_0 INTEGER)",
        )
        .unwrap();
    connection
        .execute("INSERT INTO slots VALUES (1,10,100,1000),(2,20,200,2000)")
        .unwrap();
    let visible = ["id", "__captured_4", "__corr_4", "__win_0"];
    let predicate = "EXISTS (SELECT 1 FROM slots AS i WHERE i.id < o.id)";
    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        if let Some(begin) = begin {
            connection.execute(begin).unwrap();
        }
        for source in ["slots AS o", "(SELECT * FROM slots) AS o"] {
            let sql = format!("SELECT * FROM {source} WHERE {predicate}");
            let result = connection.query(&sql).unwrap();
            assert_eq!(result.columns, visible, "{sql}");
            assert_eq!(result.rows, ints(&[&[2, 20, 200, 2000]]), "{sql}");
            let result = connection
                .prepare(&sql)
                .unwrap()
                .query_collect(&[])
                .unwrap();
            assert_eq!(result.columns, visible, "prepared {sql}");
            assert_eq!(result.rows, ints(&[&[2, 20, 200, 2000]]), "prepared {sql}");
        }
        let empty = connection
            .query(
                "SELECT * FROM slots AS o WHERE EXISTS \
            (SELECT 1 FROM slots AS i WHERE i.id < o.id) AND o.id = 1",
            )
            .unwrap();
        assert_eq!(empty.columns, visible);
        assert!(empty.rows.is_empty());
        assert_eq!(
            rows(
                &connection,
                "SELECT o.__captured_4, (SELECT i.id FROM slots AS i WHERE i.id < o.id) \
             FROM slots AS o ORDER BY o.id"
            ),
            vec![
                vec![Value::Integer(10), Value::Null],
                vec![Value::Integer(20), Value::Integer(1)]
            ]
        );
        assert_eq!(
            rows(
                &connection,
                "SELECT o.__corr_4, (SELECT COUNT(*) FROM slots AS i WHERE i.id = o.id) \
             FROM slots AS o ORDER BY o.id"
            ),
            ints(&[&[100, 1], &[200, 1]])
        );
        let mixed = connection
            .query(
                "SELECT *, ROW_NUMBER() OVER (ORDER BY o.id) AS n \
            FROM slots AS o WHERE EXISTS (SELECT 1 FROM slots AS i WHERE i.id < o.id)",
            )
            .unwrap();
        assert_eq!(
            mixed.columns,
            ["id", "__captured_4", "__corr_4", "__win_0", "n"]
        );
        assert_eq!(mixed.rows, ints(&[&[2, 20, 200, 2000, 1]]));
        for window in ["", ", ROW_NUMBER() OVER () AS rn"] {
            let result = connection
                .query(&format!(
                    "SELECT \
                (SELECT i.id FROM slots AS i WHERE i.id < o.id) AS captured, \
                COUNT(*) AS n{window} FROM slots AS o WHERE o.id < 0"
                ))
                .unwrap();
            let mut expected = vec![Value::Null, Value::Integer(0)];
            if !window.is_empty() {
                expected.push(Value::Integer(1));
            }
            assert_eq!(result.rows, vec![expected]);
        }
        if begin.is_some() {
            connection.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn captured_predicate_star_returns_only_the_original_schema() {
    let directory = tempfile::tempdir().unwrap();
    let database = database(directory.path());
    let connection = Connection::open(&database).unwrap();
    connection
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    connection.execute("INSERT INTO t VALUES (1),(2)").unwrap();
    let result = connection
        .query(
            "SELECT * FROM t AS o WHERE EXISTS \
        (SELECT 1 FROM t AS i WHERE i.id < o.id)",
        )
        .unwrap();
    assert_eq!(result.columns, ["id"]);
    assert_eq!(result.rows, ints(&[&[2]]));
}

#[test]
fn repeated_correlation_keys_keep_in_operands_and_nulls_row_local() {
    let directory = tempfile::tempdir().unwrap();
    let database = database(directory.path());
    let connection = Connection::open(&database).unwrap();
    connection
        .execute("CREATE TABLE needles (id INTEGER PRIMARY KEY, bucket INTEGER, needle TEXT)")
        .unwrap();
    connection
        .execute("CREATE TABLE haystack (id INTEGER PRIMARY KEY, bucket INTEGER, value TEXT)")
        .unwrap();
    connection
        .execute(
            "INSERT INTO haystack VALUES \
             (1,1,'a text value longer than an inline string'), \
             (2,1,'another text value longer than an inline string'), \
             (3,1,'a text value longer than an inline string'), (4,2,NULL)",
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO needles VALUES \
             (1,1,'a text value longer than an inline string'), (2,2,'missing'), \
             (3,0,NULL), (4,1,'missing'), (5,2,'a text value longer than an inline string'), \
             (6,0,'missing'), (7,1,NULL), (8,2,NULL), (9,NULL,'missing'), \
             (10,1,'another text value longer than an inline string'), (11,NULL,NULL)",
        )
        .unwrap();
    let expected: Vec<Vec<Value>> = [
        (1, Some(true), Some(false)),
        (2, None, None),
        (3, Some(false), Some(true)),
        (4, Some(false), Some(true)),
        (5, Some(true), Some(false)),
        (6, Some(false), Some(true)),
        (7, None, None),
        (8, None, None),
        (9, Some(false), Some(true)),
        (10, Some(true), Some(false)),
        (11, Some(false), Some(true)),
    ]
    .into_iter()
    .map(|(id, member, absent)| {
        vec![
            Value::Integer(id),
            member.map_or(Value::Null, Value::Boolean),
            absent.map_or(Value::Null, Value::Boolean),
        ]
    })
    .collect();
    // The non-equality correlation selects the general capture/memo lane.
    // Only bucket is captured; the IN operand must still vary with every row.
    let sql = "SELECT o.id AS id, o.needle IN \
        (SELECT i.value FROM haystack i WHERE i.bucket <= o.bucket) AS member, \
        o.needle NOT IN \
        (SELECT i.value FROM haystack i WHERE i.bucket <= o.bucket) AS absent \
        FROM needles o WHERE o.id >= $1 ORDER BY o.id";
    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        if let Some(begin) = begin {
            connection.execute(begin).unwrap();
        }
        let statement = connection.prepare(sql).unwrap();
        for first in [1, 2, 1] {
            let result = statement.query_collect(&[Value::Integer(first)]).unwrap();
            assert_eq!(result.columns, ["id", "member", "absent"]);
            assert_eq!(result.rows, expected[(first - 1) as usize..]);
        }
        if begin.is_some() {
            connection.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn internal_slots_cannot_resolve_unbound_names_and_join_stars_stay_visible() {
    with_setup(|connection| {
        // t1 has three columns: neither internal-looking spelling names one.
        for sql in [
            "SELECT __captured_3 FROM t1 AS o WHERE EXISTS \
             (SELECT 1 FROM t1 AS i WHERE i.id < o.id)",
            "SELECT __corr_3, (SELECT COUNT(*) FROM t1 AS i WHERE i.id = o.id) FROM t1 AS o",
            "SELECT __win_0, ROW_NUMBER() OVER () FROM t1",
            "SELECT __aggregate_0, SUM(a), ROW_NUMBER() OVER () FROM t1",
        ] {
            assert!(
                matches!(connection.query(sql), Err(SqlError::ColumnNotFound(_))),
                "{sql}"
            );
        }
        let result = connection
            .query(
                "SELECT * FROM t1 AS o JOIN t2 AS x ON x.id = o.id \
            WHERE EXISTS (SELECT 1 FROM t1 AS i WHERE i.id < o.id)",
            )
            .unwrap();
        assert_eq!(result.columns, ["o.id", "o.a", "o.b", "x.id", "x.e"]);
        assert_eq!(result.rows, ints(&[&[2, 2, 1, 2, 5]]));
    });
}

/// Compares the ids a query gives, on its own and in a transaction that can write: it reads
/// through another path there.
fn check_ids(connection: &Connection<'_>, sql: &str, expected: &[i64]) {
    let expected: Vec<_> = expected
        .iter()
        .map(|&id| vec![Value::Integer(id)])
        .collect();
    for begin in ["BEGIN READ ONLY", "BEGIN"] {
        connection.execute(begin).unwrap();
        assert_eq!(rows(connection, sql), expected, "{begin}: {sql}");
        connection.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn a_subquery_reads_its_own_table_before_the_row_around_it() {
    with_setup(|connection| {
        for sql in [
            "CREATE VIEW v1 AS SELECT id, a, b FROM t1",
            "CREATE TEMP TABLE m1 (id INTEGER NOT NULL PRIMARY KEY, a INTEGER, b INTEGER)",
            "INSERT INTO m1 SELECT id, a, b FROM t1",
        ] {
            connection.execute(sql).unwrap();
        }
        // Of the rows with the same a only row 1 is followed by another one.
        for (outer, inner, name) in [
            ("t1 AS o", "t1", "t1"),
            ("t1 AS o", "t1 AS i", "i"),
            ("t1 AS o", "t1 AS t1", "t1"),
            ("t1 AS o", "v1 AS t1", "t1"),
            ("v1 AS o", "v1", "v1"),
            ("v1 AS o", "t1", "t1"),
            ("m1 AS o", "m1", "m1"),
            ("m1 AS o", "t1 AS m1", "m1"),
        ] {
            let later = format!("FROM {inner} WHERE {name}.a = o.a AND {name}.id > o.id");
            for (condition, expected) in [
                (format!("EXISTS (SELECT 1 {later})"), &[1][..]),
                (format!("NOT EXISTS (SELECT 1 {later})"), &[2, 3]),
                (format!("o.id + 2 IN (SELECT {name}.id {later})"), &[1]),
                (
                    format!("o.id + 2 NOT IN (SELECT {name}.id {later})"),
                    &[2, 3],
                ),
                (format!("0 < (SELECT COUNT(*) {later})"), &[1]),
            ] {
                let sql = format!("SELECT o.id FROM {outer} WHERE {condition} ORDER BY 1");
                check_ids(connection, &sql, expected);
            }
        }
        // Two columns of the outer row, then another table under its name.
        for (sql, expected) in [
            (
                "SELECT o.id FROM t1 AS o WHERE NOT EXISTS \
                 (SELECT 1 FROM t1 AS i WHERE o.id = o.b) ORDER BY 1",
                &[1, 2, 3][..],
            ),
            (
                "SELECT o.id FROM t1 AS o WHERE EXISTS \
                 (SELECT 1 FROM t2 AS t1 WHERE t1.id = o.id AND t1.e > o.a) ORDER BY 1",
                &[2],
            ),
            (
                "SELECT id FROM t1 WHERE EXISTS \
                 (SELECT 1 FROM t2 AS t1 WHERE t1.id = a AND t1.id > b) ORDER BY 1",
                &[2],
            ),
            (
                "SELECT m1.id FROM t2 AS m1 WHERE NOT EXISTS \
                 (SELECT 1 FROM m1 WHERE m1.id = a AND b > e) ORDER BY 1",
                &[1, 2],
            ),
        ] {
            check_ids(connection, sql, expected);
        }
    });
}

#[test]
fn a_subquery_reads_a_cte_before_the_table_of_its_name() {
    with_setup(|connection| {
        // The table t2 has the ids 1 and 2.
        for condition in [
            "EXISTS (SELECT 1 FROM t2 WHERE t2.id = o.id)",
            "EXISTS (SELECT 1 FROM t2 WHERE t2.id = o.id AND t2.e > o.a)",
            "o.id IN (SELECT t2.id FROM t2 WHERE t2.id = o.id)",
            "9 = (SELECT MAX(t2.e) FROM t2 WHERE t2.id = o.id)",
        ] {
            let sql = format!(
                "WITH t2 AS (SELECT 3 AS id, 9 AS e) SELECT o.id FROM t1 AS o WHERE {condition}"
            );
            check_ids(connection, &sql, &[3]);
        }
        let sql = "WITH t2 AS (SELECT 3 AS id, 9 AS e) \
                   SELECT (SELECT SUM(t2.e) FROM t2 WHERE t2.id = o.id) FROM t1 AS o WHERE o.id = 3";
        check_ids(connection, sql, &[9]);
    });
}

#[test]
fn a_subquery_reads_a_qualified_column_that_the_source_around_it_shows() {
    with_setup(|connection| {
        connection
            .execute("CREATE VIEW shown AS SELECT t1.id, t1.a FROM t1")
            .unwrap();
        for (ctes, source) in [
            ("", "shown AS v"),
            ("", "(SELECT t1.id, t1.a FROM t1) AS v"),
            ("WITH v AS (SELECT t1.id, t1.a FROM t1 LIMIT 9) ", "v"),
        ] {
            for column in ["v.a", "a"] {
                let sql = format!(
                    "{ctes}SELECT id FROM {source} \
                     WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.e = {column}) ORDER BY id"
                );
                check_ids(connection, &sql, &[1, 3]);
            }
        }
        let error = connection
            .query(
                "SELECT 1 FROM (SELECT t1.id, t2.id FROM t1 JOIN t2 ON t2.id = t1.id) AS v \
                 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.e = v.id)",
            )
            .unwrap_err();
        assert!(matches!(error, SqlError::AmbiguousColumn(_)), "{error}");
    });
}

#[test]
fn a_subquery_reads_a_system_table_by_its_name_and_by_a_call() {
    with_setup(|connection| {
        for zones in ["pg_timezone_names", "timezone_names()"] {
            let sql = format!(
                "SELECT id FROM t1 \
                 WHERE EXISTS (SELECT 1 FROM {zones} AS z WHERE z.name = 'UTC' AND t1.a = 2)"
            );
            assert_eq!(rows(connection, &sql), ints(&[&[2]]), "{sql}");
        }
    });
}

#[test]
fn both_sides_of_a_comparison_can_be_subqueries() {
    with_setup(|connection| {
        let (first, last) = (
            "(SELECT MIN(i.id) FROM t1 AS i WHERE i.a = o.a)",
            "(SELECT MAX(i.id) FROM t1 AS i WHERE i.a = o.a)",
        );
        for (condition, expected) in [
            (format!("{first} < {last}"), &[1, 3][..]),
            (format!("(SELECT 2) = {last}"), &[2]),
            (format!("{last} = (SELECT 2)"), &[2]),
            (
                "(SELECT 3) IN (SELECT i.id FROM t1 AS i WHERE i.a = o.a)".into(),
                &[1, 3],
            ),
        ] {
            let sql = format!("SELECT o.id FROM t1 AS o WHERE {condition} ORDER BY 1");
            check_ids(connection, &sql, expected);
        }
    });
}

#[test]
fn a_change_compares_a_row_with_the_others_of_its_table() {
    with_setup(|connection| {
        let followed = "EXISTS (SELECT 1 FROM t1 AS n WHERE n.a = t1.a AND n.id > t1.id)";
        connection
            .execute(&format!("UPDATE t1 SET b = 7 WHERE {followed}"))
            .unwrap();
        check_ids(connection, "SELECT id FROM t1 WHERE b = 7", &[1]);
        connection
            .execute(&format!("DELETE FROM t1 WHERE {followed}"))
            .unwrap();
        check_ids(connection, "SELECT id FROM t1 ORDER BY id", &[2, 3]);
    });
}
