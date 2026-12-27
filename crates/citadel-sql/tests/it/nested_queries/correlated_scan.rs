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
