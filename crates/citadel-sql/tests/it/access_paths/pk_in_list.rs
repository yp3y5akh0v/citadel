use citadel::DatabaseBuilder;
use citadel_sql::parser::{parse_sql, QueryBody, Statement};
use citadel_sql::planner::{plan_select, ScanPlan};
use citadel_sql::schema::SchemaManager;
use citadel_sql::{Connection, ExecutionResult, Value};

const ROWS: i64 = 512;

fn database() -> citadel::Database {
    DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

fn setup(conn: &Connection<'_>) {
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, body TEXT)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for id in 1..=ROWS {
        conn.execute_params(
            "INSERT INTO items VALUES ($1, $2, $3)",
            &[
                Value::Integer(id),
                Value::Integer(id % 4),
                Value::Text(format!("body {id}").into()),
            ],
        )
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
}

fn ids(rows: &[Vec<Value>]) -> Vec<i64> {
    rows.iter()
        .map(|row| match &row[0] {
            Value::Integer(id) => *id,
            other => panic!("expected an integer id, got {other:?}"),
        })
        .collect()
}

/// A statement's rows or its error text, so two statements compare whole.
fn outcome(conn: &Connection<'_>, sql: &str) -> Result<Vec<Vec<Value>>, String> {
    conn.query(sql)
        .map(|result| result.rows)
        .map_err(|error| error.to_string())
}

#[test]
fn in_list_on_the_primary_key_reads_only_listed_rows_in_read_and_write_transactions() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for (mode, begin) in [None, Some("BEGIN READ ONLY"), Some("BEGIN")]
        .into_iter()
        .enumerate()
    {
        if let Some(begin) = begin {
            conn.execute(begin).unwrap();
        }
        let last = 400 + mode as i64;
        let measurement = db.measure_scans();
        let rows = conn
            .query(&format!(
                "SELECT id FROM items WHERE id IN ({last}, 7, 7, 9999, 31)"
            ))
            .unwrap()
            .rows;
        assert_eq!(ids(&rows), vec![7, 31, last], "transaction mode: {begin:?}");
        assert_eq!(measurement.rows_scanned(), 0, "transaction mode: {begin:?}");
        drop(measurement);
        if begin.is_some() {
            conn.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn in_list_plan_holds_distinct_keys_in_order_and_knows_when_it_is_the_whole_predicate() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let schema = SchemaManager::load(&db).unwrap();
    let table = schema.get("items").unwrap();
    let predicate_of = |predicate: &str| {
        let sql = format!("SELECT * FROM items WHERE {predicate}");
        let Statement::Select(query) = parse_sql(&sql).unwrap() else {
            panic!("not a query: {sql}");
        };
        let QueryBody::Select(select) = query.body else {
            panic!("not a plain select: {sql}");
        };
        select.where_clause
    };
    let plan_where = |predicate: &str| plan_select(table, &predicate_of(predicate));

    // A value that no key has leaves the list.
    for (predicate, listed) in [
        ("id IN (9, 3, 9, NULL, 4.0)", vec![3, 4, 9]),
        ("id IN ('2', 1, 2.5, 'x')", vec![1, 2]),
        ("id IN (2.5)", vec![]),
    ] {
        let whole = plan_where(predicate);
        let ScanPlan::PkInList { keys, residual } = &whole else {
            panic!("{predicate}: {whole:?}");
        };
        let listed: Vec<_> = listed.into_iter().map(Value::Integer).collect();
        assert_eq!(*keys, listed, "{predicate}");
        assert!(residual.is_none() && whole.covers_where(), "{predicate}");
    }

    // The list leaves the predicate; the conjuncts around it stay, in their order.
    let partial = plan_where("grp = 1 AND id IN (9, 3) AND body IS NOT NULL");
    let ScanPlan::PkInList {
        residual: Some(residual),
        ..
    } = &partial
    else {
        panic!("{partial:?}");
    };
    assert_eq!(
        format!("{residual:?}"),
        format!(
            "{:?}",
            predicate_of("grp = 1 AND body IS NOT NULL").unwrap()
        )
    );
    assert!(!partial.covers_where());

    for predicate in ["id NOT IN (1, 2)", "grp IN (1, 2)", "id + 0 IN (1, 2)"] {
        assert!(
            !matches!(plan_where(predicate), ScanPlan::PkInList { .. }),
            "{predicate}"
        );
    }

    assert_eq!(
        conn.query("EXPLAIN SELECT * FROM items WHERE id IN (9, 3, 9)")
            .unwrap()
            .rows,
        vec![vec![Value::Text(
            "SEARCH TABLE items USING PRIMARY KEY LIST (id IN (3, 9)) of 512 rows".into()
        )]]
    );
}

#[test]
fn in_list_answers_as_the_scan_does_with_residuals_order_limits_and_odd_items() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for write in [false, true] {
        for list in [
            "12, 3, 255, 3, 511, 600",
            "12, NULL, 255",
            "NULL",
            "7",
            "3, 5.0, 9",
            "3, 5.5, 9",
            "3, '5', 9",
            "3, -1, 0, 9223372036854775807",
        ] {
            for tail in [
                "",
                "AND grp = 3",
                "AND grp = 3 LIMIT 1",
                "ORDER BY id DESC LIMIT 2 OFFSET 1",
                "AND id > 4",
                "LIMIT 0",
            ] {
                if write {
                    conn.execute("BEGIN").unwrap();
                }
                let keyed = outcome(
                    &conn,
                    &format!("SELECT id, body FROM items WHERE id IN ({list}) {tail}"),
                );
                // The disjunction keeps the planner from seeing the list as a key condition.
                let scanned = outcome(
                    &conn,
                    &format!("SELECT id, body FROM items WHERE (id IN ({list}) OR 1 = 0) {tail}"),
                );
                if write {
                    conn.execute("ROLLBACK").unwrap();
                }
                assert_eq!(
                    keyed, scanned,
                    "in a write transaction: {write}; IN ({list}) {tail}"
                );
                // Only the text item may be refused; an error everywhere would compare equal too.
                assert!(
                    keyed.is_ok() || list.contains('\''),
                    "IN ({list}) {tail}: {keyed:?}"
                );
            }
        }
    }
}

#[test]
fn in_list_takes_parameters_anew_on_every_run() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let measurement = db.measure_scans();
    let rows = conn
        .query_params(
            "SELECT id FROM items WHERE id IN ($1, $2, $3)",
            &[Value::Integer(9), Value::Null, Value::Integer(2)],
        )
        .unwrap()
        .rows;
    assert_eq!(ids(&rows), vec![2, 9]);
    assert_eq!(measurement.rows_scanned(), 0);
    drop(measurement);

    let statement = conn
        .prepare("SELECT id FROM items WHERE id IN ($1, $2)")
        .unwrap();
    for (first, second) in [(4, 1), (300, 8)] {
        let rows = statement
            .query_collect(&[Value::Integer(first), Value::Integer(second)])
            .unwrap()
            .rows;
        assert_eq!(ids(&rows), vec![first.min(second), first.max(second)]);
    }
}

#[test]
fn update_and_delete_by_in_list_read_only_listed_rows() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let measurement = db.measure_scans();
    assert!(matches!(
        conn.execute("UPDATE items SET body = 'changed' WHERE id IN (5, 6, 5, 9999)")
            .unwrap(),
        ExecutionResult::RowsAffected(2)
    ));
    // 7 is in group 3, 8 is not.
    assert!(matches!(
        conn.execute("DELETE FROM items WHERE id IN (7, 8) AND grp = 3")
            .unwrap(),
        ExecutionResult::RowsAffected(1)
    ));
    assert_eq!(measurement.rows_scanned(), 0);
    drop(measurement);

    assert_eq!(
        ids(&conn
            .query("SELECT id FROM items WHERE body = 'changed' ORDER BY id")
            .unwrap()
            .rows),
        vec![5, 6]
    );
    assert_eq!(
        ids(&conn
            .query("SELECT id FROM items WHERE id IN (5, 6, 7, 8)")
            .unwrap()
            .rows),
        vec![5, 6, 8]
    );
    assert_eq!(
        conn.query("SELECT COUNT(*) FROM items").unwrap().rows,
        vec![vec![Value::Integer(ROWS - 1)]]
    );
}

#[test]
fn negated_composite_and_collated_lists_keep_their_answers() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    assert_eq!(
        ids(&conn
            .query("SELECT id FROM items WHERE id NOT IN (1, 2) LIMIT 3")
            .unwrap()
            .rows),
        vec![3, 4, 5]
    );

    conn.execute("CREATE TABLE pairs (a INTEGER, b INTEGER, PRIMARY KEY (a, b))")
        .unwrap();
    conn.execute("INSERT INTO pairs VALUES (1, 1), (1, 2), (2, 1), (3, 1)")
        .unwrap();
    assert_eq!(
        conn.query("SELECT a, b FROM pairs WHERE a IN (3, 1) ORDER BY a, b")
            .unwrap()
            .rows,
        vec![
            vec![Value::Integer(1), Value::Integer(1)],
            vec![Value::Integer(1), Value::Integer(2)],
            vec![Value::Integer(3), Value::Integer(1)],
        ]
    );

    conn.execute("CREATE TABLE names (name TEXT COLLATE NOCASE PRIMARY KEY, n INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO names VALUES ('Ada', 1), ('bob', 2), ('Cy', 3)")
        .unwrap();
    assert_eq!(
        conn.query("SELECT n FROM names WHERE name IN ('ADA', 'BOB') ORDER BY n")
            .unwrap()
            .rows,
        vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]
    );
}
