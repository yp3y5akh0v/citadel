//! Correlated projections filter their outer input before computing values.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{Connection, SqlError, Value};

fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"correlated-scan")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

#[test]
fn correlated_scalar_projection_keeps_the_outer_index_range() {
    const ROWS: i64 = 1_000;
    let db = database();
    let connection = Connection::open(&db).unwrap();
    connection
        .execute("CREATE TABLE outer_rows (id INTEGER PRIMARY KEY)")
        .unwrap();
    connection
        .execute("CREATE TABLE inner_rows (id INTEGER PRIMARY KEY, parent_id INTEGER)")
        .unwrap();
    connection.execute("BEGIN").unwrap();
    for id in 0..ROWS {
        connection
            .execute_params("INSERT INTO outer_rows VALUES ($1)", &[Value::Integer(id)])
            .unwrap();
        connection
            .execute_params(
                "INSERT INTO inner_rows VALUES ($1,$1)",
                &[Value::Integer(id)],
            )
            .unwrap();
    }
    connection.execute("COMMIT").unwrap();
    let statement = connection
        .prepare("SELECT o.id, (SELECT COUNT(*) FROM inner_rows i WHERE i.parent_id = o.id) AS n FROM outer_rows o WHERE o.id >= $1 AND o.id < $2 ORDER BY o.id")
        .unwrap();
    // Alternation prevents the prepared result cache from hiding scan work.
    for start in [100, 200, 100] {
        let measurement = db.measure_scans();
        let rows = statement
            .query_collect(&[Value::Integer(start), Value::Integer(start + 10)])
            .unwrap()
            .rows;
        assert_eq!(
            rows,
            (start..start + 10)
                .map(|id| vec![Value::Integer(id), Value::Integer(1)])
                .collect::<Vec<_>>()
        );
        // One inner scan for hash decorrelation, ten outer rows and at most
        // the range's stopping entry. A full outer scan would double this.
        assert!(
            measurement.rows_scanned() <= ROWS as u64 + 11,
            "scanned {} entries for ten outer rows",
            measurement.rows_scanned()
        );
    }
}

/// The tables share column names but have disjoint primary keys.
fn related_rows(connection: &Connection<'_>) {
    for sql in [
        "CREATE TABLE outer_rows (id INTEGER PRIMARY KEY, label TEXT)",
        "CREATE TABLE inner_rows (id INTEGER PRIMARY KEY, parent_id INTEGER, v INTEGER, label TEXT)",
        "INSERT INTO outer_rows VALUES (1,'ABC'),(2,'XYZ')",
        "INSERT INTO inner_rows VALUES (11,1,10,'abc'),(22,2,20,'a'),(33,2,30,'b')",
    ] {
        connection.execute(sql).unwrap();
    }
}

#[test]
fn coalesce_shares_the_first_scalar_and_skips_unused_fallbacks() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    related_rows(&conn);
    let sql = "SELECT COALESCE((SELECT SUM(i.v) FROM inner_rows i WHERE i.parent_id = o.id), \
                               (SELECT i.id FROM inner_rows i WHERE i.parent_id = o.id)) \
               FROM outer_rows o ORDER BY o.id";
    let measure = db.measure_scans();
    let rows = conn.query(sql).unwrap().rows;
    assert_eq!(rows, [vec![Value::Integer(10)], vec![Value::Integer(50)]]);
    // Two outer rows and one scan of the three inner rows. The fallback
    // would return two rows for the second key if evaluated.
    let scanned = measure.rows_scanned();
    assert!(scanned <= 5, "scanned {scanned} entries");

    conn.execute("UPDATE inner_rows SET v = NULL WHERE parent_id = 2")
        .unwrap();
    assert!(matches!(
        conn.query(sql),
        Err(SqlError::SubqueryMultipleRows)
    ));
}

#[test]
fn prepared_scalars_keep_their_columns_across_scan_sizes() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    related_rows(&conn);
    conn.execute("INSERT INTO outer_rows VALUES (3,NULL),(4,NULL)")
        .unwrap();
    conn.execute("INSERT INTO inner_rows VALUES (44,4,NULL,NULL)")
        .unwrap();
    let stmt = conn
        .prepare(
            "SELECT o.id, (SELECT COUNT(*) FROM inner_rows i WHERE i.parent_id = o.id) AS n, \
             COALESCE((SELECT SUM(i.v) FROM inner_rows i WHERE i.parent_id = o.id), \
                      (SELECT i.id FROM inner_rows i WHERE i.parent_id = o.id), -1) \
             FROM outer_rows o WHERE o.id <= $1 ORDER BY o.id",
        )
        .unwrap();
    let expected = [
        vec![Value::Integer(1), Value::Integer(1), Value::Integer(10)],
        vec![Value::Integer(2), Value::Integer(2), Value::Integer(50)],
        vec![Value::Integer(3), Value::Integer(0), Value::Integer(-1)],
        vec![Value::Integer(4), Value::Integer(1), Value::Integer(44)],
    ];
    for end in [4, 1, 0, 4] {
        let result = stmt.query_collect(&[Value::Integer(end)]).unwrap();
        assert_eq!(result.columns, ["o.id", "n", "?"]);
        assert_eq!(result.rows, expected[..end as usize]);
    }
}

#[test]
fn scalar_cardinality_is_checked_when_the_row_is_projected() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    related_rows(&conn);
    let scalar = "(SELECT i.v FROM inner_rows i WHERE i.parent_id = o.id)";
    for value in [format!("COALESCE({scalar}, 0)"), scalar.to_owned()] {
        let sql = format!("SELECT {value} FROM outer_rows o ORDER BY o.id LIMIT 1 OFFSET $1");
        let stmt = conn.prepare(&sql).unwrap();
        assert_eq!(
            stmt.query_collect(&[Value::Integer(0)]).unwrap().rows,
            [vec![Value::Integer(10)]],
            "{sql}"
        );
        assert!(
            matches!(
                stmt.query_collect(&[Value::Integer(1)]),
                Err(SqlError::SubqueryMultipleRows)
            ),
            "{sql}"
        );
    }
}

#[test]
fn coalesce_keeps_scalar_errors_in_row_order() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    related_rows(&conn);
    // An error in the first row's fallback precedes a duplicate on the next row.
    let sql = "SELECT COALESCE((SELECT i.v FROM inner_rows i \
                                WHERE i.parent_id = o.id AND i.id > 11), 1 / (o.id - 1)) \
               FROM outer_rows o ORDER BY o.id";
    assert!(matches!(conn.query(sql), Err(SqlError::DivisionByZero)));
}

#[test]
fn correlated_scalar_cardinality_ignores_filtered_outer_rows() {
    let db = database();
    let connection = Connection::open(&db).unwrap();
    related_rows(&connection);
    for mode in ["", "BEGIN READ ONLY", "BEGIN"] {
        if !mode.is_empty() {
            connection.execute(mode).unwrap();
        }
        let statement = connection
            .prepare("SELECT o.id, (SELECT i.v FROM inner_rows i WHERE i.parent_id = o.id) AS v FROM outer_rows o WHERE o.id = $1")
            .unwrap();
        assert_eq!(
            statement.query_collect(&[Value::Integer(1)]).unwrap().rows,
            vec![vec![Value::Integer(1), Value::Integer(10)]]
        );
        assert!(matches!(
            statement.query_collect(&[Value::Integer(2)]),
            Err(SqlError::SubqueryMultipleRows)
        ));
        assert!(statement
            .query_collect(&[Value::Integer(3)])
            .unwrap()
            .rows
            .is_empty());
        if !mode.is_empty() {
            connection.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn correlated_scalar_projection_waits_for_deferred_where_predicates() {
    let db = database();
    let connection = Connection::open(&db).unwrap();
    related_rows(&connection);
    for predicate in [
        // The whole CASE stays deferred; its unchosen scalar must stay silent.
        "o.id >= 1 AND CASE WHEN o.id = 1 THEN TRUE ELSE COALESCE(FALSE, (SELECT i.v FROM inner_rows i WHERE i.parent_id = o.id) = 20) END",
        "o.id >= 1 AND (SELECT COUNT(*) FROM inner_rows i WHERE i.parent_id = o.id) = 1",
        "o.id >= 1 AND EXISTS (SELECT 1 FROM inner_rows i WHERE i.parent_id = o.id AND i.v = 10)",
        // A volatile predicate stays at its original evaluation boundary.
        "o.id >= 1 AND CASE WHEN RANDOM() IS NOT NULL THEN o.id = 1 ELSE FALSE END",
    ] {
        let sql = format!(
            "SELECT o.id, (SELECT i.v FROM inner_rows i WHERE i.parent_id = o.id) AS v FROM outer_rows o WHERE {predicate}"
        );
        assert_eq!(
            connection.query(&sql).unwrap_or_else(|error| panic!("{sql}: {error}")).rows,
            vec![vec![Value::Integer(1), Value::Integer(10)]],
            "{sql}"
        );
    }
}

#[test]
fn correlated_in_distinguishes_outer_and_inner_projections() {
    let db = database();
    let connection = Connection::open(&db).unwrap();
    related_rows(&connection);
    for prefix in ["", "o.id >= 1 AND "] {
        for (operand, projection, ids) in [
            ("o.id", "o.id", &[1, 2][..]),
            ("o.label", "o.label COLLATE NOCASE", &[1, 2]),
            ("'ABC'", "i.label COLLATE NOCASE", &[1]),
            ("o.id", "i.id", &[]),
        ] {
            let sql = format!(
                "SELECT o.id FROM outer_rows o WHERE {prefix}{operand} IN \
                 (SELECT {projection} FROM inner_rows i WHERE i.parent_id = o.id) ORDER BY o.id"
            );
            let rows = connection
                .query(&sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .rows;
            let expected: Vec<_> = ids.iter().map(|&id| vec![Value::Integer(id)]).collect();
            assert_eq!(rows, expected, "{sql}");
        }
    }
}

#[test]
fn correlated_exists_only_requires_a_view_for_surviving_rows() {
    let db = database();
    let connection = Connection::open(&db).unwrap();
    related_rows(&connection);
    connection
        .execute(
            "CREATE VIEW divided AS SELECT parent_id, 10 / (parent_id - 1) AS n FROM inner_rows",
        )
        .unwrap();
    let sql = "SELECT o.id FROM outer_rows o WHERE EXISTS \
               (SELECT 1 FROM divided d WHERE d.parent_id = o.id AND d.n > 0)";
    assert!(matches!(
        connection.query(sql),
        Err(SqlError::DivisionByZero)
    ));
    connection.execute("DELETE FROM outer_rows").unwrap();
    assert!(connection.query(sql).unwrap().rows.is_empty());
}

#[test]
fn correlated_scalars_only_report_errors_for_matching_keys() {
    let db = database();
    let connection = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY)",
        "CREATE TABLE items (id INTEGER PRIMARY KEY, owner INTEGER, n INTEGER)",
        "INSERT INTO accounts VALUES (1), (2)",
        "INSERT INTO items VALUES (1, 1, 3), (2, 3, 0)",
    ] {
        connection.execute(sql).unwrap();
    }
    for value in ["12 / n", "SUM(12 / n)", "MAX(12 / n)"] {
        let sql = format!(
            "SELECT a.id, (SELECT {value} FROM items i WHERE i.owner = a.id) \
             FROM accounts a ORDER BY a.id"
        );
        let rows = connection
            .query(&sql)
            .unwrap_or_else(|err| panic!("{sql}: {err}"))
            .rows;
        assert_eq!(
            rows,
            [
                vec![Value::Integer(1), Value::Integer(4)],
                vec![Value::Integer(2), Value::Null],
            ],
            "{sql}"
        );
        // The same expression must fail once a row actually requests that key.
        connection.execute("BEGIN").unwrap();
        connection
            .execute("INSERT INTO accounts VALUES (3)")
            .unwrap();
        assert!(
            matches!(connection.query(&sql), Err(SqlError::DivisionByZero)),
            "{sql}"
        );
        connection.execute("ROLLBACK").unwrap();
    }
}

#[test]
fn exists_keeps_errors_before_a_miss_or_after_a_null_key() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE owners (id INTEGER PRIMARY KEY, g INTEGER, seen INTEGER)")
        .unwrap();
    conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, g INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO owners VALUES (1,10,0),(2,20,0)")
        .unwrap();
    conn.execute("INSERT INTO events VALUES (1,99),(2,NULL)")
        .unwrap();

    for predicate in [
        "12/(e.id-owners.id)>0 AND e.g=owners.g",
        "e.g=owners.g AND 12/(e.id-owners.id)>0",
        "12/(e.id-owners.id)>0 AND e.g=owners.g AND e.id<0",
    ] {
        let filter = format!("WHERE EXISTS (SELECT 1 FROM events e WHERE {predicate})");
        let query = format!("SELECT id FROM owners {filter}");
        assert!(
            matches!(conn.query(&query), Err(SqlError::DivisionByZero)),
            "{query}"
        );
        for op in ["UPDATE owners SET seen=7", "DELETE FROM owners"] {
            let stmt = format!("{op} {filter}");
            assert!(
                matches!(conn.execute(&stmt), Err(SqlError::DivisionByZero)),
                "{stmt}"
            );
        }
    }

    // A real miss still ends the AND before the division.
    conn.execute("DELETE FROM events WHERE g IS NULL").unwrap();
    let rows = conn
        .query(
            "SELECT id FROM owners WHERE EXISTS (SELECT 1 FROM events e
              WHERE e.g=owners.g AND 12/(e.id-owners.id)>0)",
        )
        .unwrap()
        .rows;
    assert!(rows.is_empty());
    assert_eq!(
        conn.query("SELECT seen FROM owners").unwrap().rows,
        [vec![Value::Integer(0)], vec![Value::Integer(0)]]
    );
}

fn three_positions() -> Database {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE positions (id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO positions VALUES (1), (2), (3)")
        .unwrap();
    drop(conn);
    db
}

#[test]
fn page_bounds_use_the_current_parameters_and_snapshot() {
    let db = three_positions();
    let conn = Connection::open(&db).unwrap();
    let statement = conn.prepare(
        "SELECT p.id, (SELECT q.id FROM positions q WHERE q.id = p.id) \
         FROM positions p ORDER BY p.id LIMIT (SELECT $1) OFFSET (SELECT MAX(id) - $1 FROM positions)"
    ).unwrap();
    for (count, first) in [(1, 3), (2, 2), (0, 4), (1, 3)] {
        let result = statement.query_collect(&[Value::Integer(count)]).unwrap();
        let expected: Vec<_> = (first..=3).map(|id| vec![Value::Integer(id); 2]).collect();
        assert_eq!(result.rows, expected);
    }
    conn.execute("INSERT INTO positions VALUES (4)").unwrap();
    assert_eq!(
        statement.query_collect(&[Value::Integer(1)]).unwrap().rows,
        [vec![Value::Integer(4); 2]]
    );
}

#[test]
fn page_bounds_keep_subqueries_lazy_and_validate_the_result() {
    let db = three_positions();
    let conn = Connection::open(&db).unwrap();
    let sql = "SELECT id FROM positions ORDER BY id \
               LIMIT COALESCE(1, (SELECT id FROM positions)) \
               OFFSET CASE WHEN 1 = 1 THEN (SELECT 1) ELSE (SELECT 1 / 0) END";
    assert_eq!(conn.query(sql).unwrap().rows, [vec![Value::Integer(2)]]);
    assert!(matches!(
        conn.query("SELECT 1 LIMIT (SELECT id FROM positions)"),
        Err(SqlError::SubqueryMultipleRows)
    ));
    assert!(matches!(
        conn.query("SELECT 1 LIMIT (SELECT 'two')"),
        Err(SqlError::TypeMismatch { .. })
    ));
    conn.query("EXPLAIN SELECT id FROM positions ORDER BY id LIMIT (SELECT 1 / 0)")
        .unwrap();
}

#[test]
fn page_bounds_use_the_ctes_of_a_compound_query() {
    let db = three_positions();
    let conn = Connection::open(&db).unwrap();
    let sql = "WITH bounds AS (SELECT 1 AS n) \
               SELECT id FROM positions WHERE id < 3 UNION ALL SELECT 3 \
               ORDER BY id LIMIT (SELECT n FROM bounds) OFFSET (SELECT n FROM bounds)";
    assert_eq!(conn.query(sql).unwrap().rows, [vec![Value::Integer(2)]]);
}

#[test]
fn page_bounds_are_fixed_before_selecting_or_sorting_rows() {
    let db = three_positions();
    let conn = Connection::open(&db).unwrap();
    for select in [
        "SELECT p.id, (SELECT q.id FROM positions q WHERE q.id = p.id) FROM positions p ORDER BY p.id",
        "SELECT p.id, q.id FROM positions p JOIN positions q ON p.id = q.id ORDER BY p.id",
        "SELECT id, id FROM positions ORDER BY id DESC",
    ] {
        let sql = format!("{select} LIMIT 1 OFFSET ABS(RANDOM() % 3)");
        let statement = conn.prepare(&sql).unwrap();
        for _ in 0..64 {
            let rows = statement.query_collect(&[]).unwrap().rows;
            // Every possible offset leaves a row. Reading and skipping with
            // different offsets can incorrectly leave the page empty.
            assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
            assert_eq!(rows[0][0], rows[0][1]);
        }
    }
}
