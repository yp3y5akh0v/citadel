use citadel::DatabaseBuilder;
use citadel_sql::{Connection, Value};

const ORDERS: i64 = 512;
const CUSTOMERS: i64 = 64;

/// How a statement reaches the join: the compiled plan, a read transaction, the interpreter
/// (a WITH clause keeps the statement from compiling) and a write transaction.
const MODES: [(Option<&str>, &str); 4] = [
    (None, ""),
    (Some("BEGIN READ ONLY"), ""),
    (None, "WITH unused AS (SELECT 1) "),
    (Some("BEGIN"), ""),
];

fn database() -> citadel::Database {
    DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// Orders 8, 16, ... have no customer; customers 49 to 64 have no order.
fn setup(conn: &Connection<'_>) {
    conn.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT, tier INTEGER)")
        .unwrap();
    conn.execute(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, total INTEGER, \
         placed DATE)",
    )
    .unwrap();
    conn.execute("BEGIN").unwrap();
    for id in 1..=CUSTOMERS {
        conn.execute_params(
            "INSERT INTO customers VALUES ($1, $2, $3)",
            &[
                Value::Integer(id),
                Value::Text(format!("customer {id}").into()),
                Value::Integer(id % 4),
            ],
        )
        .unwrap();
    }
    for id in 1..=ORDERS {
        let customer = if id % 8 == 0 {
            Value::Null
        } else {
            Value::Integer(id % 48 + 1)
        };
        conn.execute_params(
            "INSERT INTO orders VALUES ($1, $2, $3, DATE '2026-01-02')",
            &[Value::Integer(id), customer, Value::Integer(id % 4)],
        )
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
}

/// A statement's rows or its error text, so two statements compare whole.
fn outcome(conn: &Connection<'_>, sql: &str) -> Result<Vec<Vec<Value>>, String> {
    conn.query(sql)
        .map(|result| result.rows)
        .map_err(|error| error.to_string())
}

/// Runs `sql` in every mode and returns the rows each mode answered with the rows it scanned.
/// `MODE` in the statement becomes the mode's number, so no mode reuses another's plan.
fn in_every_mode(
    db: &citadel::Database,
    conn: &Connection<'_>,
    sql: &str,
) -> Vec<(Vec<Vec<Value>>, u64)> {
    MODES
        .iter()
        .enumerate()
        .map(|(mode, (begin, prefix))| {
            let sql = format!("{prefix}{}", sql.replace("MODE", &mode.to_string()));
            // The statement after a write transaction reloads the catalog; that scan is not
            // the join's.
            conn.query("SELECT id FROM customers WHERE id = 0").unwrap();
            if let Some(begin) = begin {
                conn.execute(begin).unwrap();
            }
            let measurement = db.measure_scans();
            let rows = conn.query(&sql).unwrap().rows;
            let scanned = measurement.rows_scanned();
            drop(measurement);
            if begin.is_some() {
                conn.execute("ROLLBACK").unwrap();
            }
            (rows, scanned)
        })
        .collect()
}

#[test]
fn a_join_reads_its_first_table_through_the_conditions_on_that_table_alone() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    // Orders 5, 6 and 7 have totals 1, 2 and 3, each the tier of sixteen customers.
    for (mode, (rows, scanned)) in in_every_mode(
        &db,
        &conn,
        "SELECT o.id, c.id FROM orders o JOIN customers c ON c.tier = o.total \
         WHERE o.id IN (5, 6, 7) AND c.id > MODE - 9",
    )
    .into_iter()
    .enumerate()
    {
        assert_eq!(rows.len(), 48, "mode {mode}");
        assert_eq!(scanned, CUSTOMERS as u64, "mode {mode}");
    }
}

#[test]
fn a_join_with_an_empty_first_side_reads_no_other_table() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for join in ["JOIN", "LEFT JOIN"] {
        for (filter, outer_scan) in [("o.id = 9999", 0), ("o.total < 0", ORDERS as u64)] {
            let sql = format!(
                "SELECT o.id, c.name FROM orders o {join} customers c ON c.id = o.customer_id \
                 WHERE {filter} AND c.id > MODE - 9"
            );
            for (mode, (rows, scanned)) in in_every_mode(&db, &conn, &sql).into_iter().enumerate() {
                assert!(rows.is_empty(), "mode {mode}: {sql}");
                assert_eq!(scanned, outer_scan, "mode {mode}: {sql}");
            }
        }
    }
    for (mode, (rows, _)) in in_every_mode(
        &db,
        &conn,
        "SELECT COUNT(*), MAX(c.name) FROM orders o JOIN customers c ON c.id = o.customer_id \
         WHERE o.id = 9999 AND c.id > MODE - 9",
    )
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            rows,
            vec![vec![Value::Integer(0), Value::Null]],
            "mode {mode}"
        );
    }
    // The empty answer still has every table's columns: four of orders, three of customers.
    for (begin, prefix) in MODES {
        if let Some(begin) = begin {
            conn.execute(begin).unwrap();
        }
        let answer = conn
            .query(&format!(
                "{prefix}SELECT * FROM orders o JOIN customers c ON c.id = o.customer_id \
                 WHERE o.id = 9999"
            ))
            .unwrap();
        if begin.is_some() {
            conn.execute("ROLLBACK").unwrap();
        }
        assert!(answer.rows.is_empty(), "{begin:?} {prefix}");
        assert_eq!(answer.columns.len(), 7, "{begin:?} {prefix}");
    }
}

#[test]
fn a_join_that_keeps_unmatched_right_rows_reads_them_past_an_empty_left_side() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute("CREATE TABLE returns (id INTEGER PRIMARY KEY, order_id INTEGER)")
        .unwrap();
    for sql in [
        "SELECT COUNT(*), COUNT(r.id) FROM returns r RIGHT JOIN customers c \
         ON c.id = r.order_id WHERE c.id > MODE - 9",
        "SELECT COUNT(*), COUNT(r.id) FROM returns r FULL OUTER JOIN customers c \
         ON c.id = r.order_id WHERE c.id > MODE - 9",
        "SELECT COUNT(*), COUNT(r.id) FROM returns r JOIN orders o ON o.id = r.order_id \
         RIGHT JOIN customers c ON c.id = o.customer_id WHERE c.id > MODE - 9",
    ] {
        for (mode, (rows, _)) in in_every_mode(&db, &conn, sql).into_iter().enumerate() {
            assert_eq!(
                rows,
                vec![vec![Value::Integer(CUSTOMERS), Value::Integer(0)]],
                "mode {mode}: {sql}"
            );
        }
    }
}

#[test]
fn conditions_on_the_first_table_answer_as_they_do_after_the_join() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let joins = [
        "JOIN customers c ON c.id = o.customer_id",
        "LEFT JOIN customers c ON c.id = o.customer_id",
        "RIGHT JOIN customers c ON c.id = o.customer_id",
        "FULL OUTER JOIN customers c ON c.id = o.customer_id",
        "JOIN customers c ON c.id = o.customer_id LEFT JOIN customers d ON d.id = c.tier",
        "LEFT JOIN customers c ON c.id = o.customer_id RIGHT JOIN customers d ON d.id = c.tier",
        // No order matches, so after the join no condition is ever evaluated.
        "JOIN customers c ON c.id = o.customer_id + 1000",
    ];
    let conditions = [
        "o.id = 40",
        "o.id IN (5, 40, 41, 9999)",
        "o.id BETWEEN 30 AND 50",
        "o.total = 3",
        "total = 2 AND o.id > 500",
        "o.customer_id IS NULL",
        "o.id IS NULL",
        "o.id = 40 OR o.id = 47",
        "NOT (o.id > 3)",
        "o.id < 0",
        "o.id = 40 AND c.id IS NULL",
        "o.id = 40.0",
        "o.id = '40'",
        "o.placed = DATE '2026-01-02' AND o.id < 9",
        "o.placed > '2026-01-01' AND o.id < 9",
        "o.placed = 'soon'",
        "o.total / (o.id - 40) = 0",
    ];
    for (begin, prefix) in MODES {
        for join in joins {
            for condition in conditions {
                if let Some(begin) = begin {
                    conn.execute(begin).unwrap();
                }
                let select =
                    format!("{prefix}SELECT o.id, o.total, c.id, c.name FROM orders o {join}");
                let first = outcome(
                    &conn,
                    &format!("{select} WHERE {condition} ORDER BY o.id, c.id"),
                );
                // Naming the second table keeps the whole condition after the join.
                let after = outcome(
                    &conn,
                    &format!("{select} WHERE ({condition} OR c.id <> c.id) ORDER BY o.id, c.id"),
                );
                if begin.is_some() {
                    conn.execute("ROLLBACK").unwrap();
                }
                assert_eq!(first, after, "{begin:?} {prefix}: {join} WHERE {condition}");
                // Only the division and the text may be refused; an error everywhere would
                // compare equal too.
                assert!(
                    first.is_ok() || condition.contains(['/', '\'']),
                    "{join} WHERE {condition}: {first:?}"
                );
            }
        }
    }
}

#[test]
fn a_condition_stays_after_the_join_when_it_names_more_than_the_first_table() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let join = "FROM orders o JOIN customers c ON c.id = o.customer_id";
    // `id` is a column of both tables, whether or not an order has the value.
    for id in [5, 9999] {
        let ambiguous = outcome(&conn, &format!("SELECT o.id, c.id {join} WHERE id = {id}"));
        assert!(ambiguous.is_err(), "{ambiguous:?}");
    }
    // One name for two tables names neither.
    assert!(outcome(
        &conn,
        "SELECT 1 FROM customers JOIN customers ON 1 = 1 WHERE customers.id = 9999"
    )
    .is_err());
    for (condition, ids) in [
        (
            "c.id = 6",
            vec![5, 53, 101, 149, 197, 245, 293, 341, 389, 437, 485],
        ),
        ("o.id = c.id - 1 AND o.id < 9", vec![1, 2, 3, 4, 5, 6, 7]),
        ("o.id = 5 AND random() IS NOT NULL", vec![5]),
        (
            "o.id IN (SELECT id FROM customers WHERE id IN (5, 6))",
            vec![5, 6],
        ),
    ] {
        let rows = conn
            .query(&format!(
                "SELECT o.id {join} WHERE {condition} ORDER BY o.id"
            ))
            .unwrap()
            .rows;
        let expected: Vec<Vec<Value>> =
            ids.into_iter().map(|id| vec![Value::Integer(id)]).collect();
        assert_eq!(rows, expected, "{condition}");
    }
    // The same table twice: a condition on the second instance is not one on the first.
    assert_eq!(
        conn.query(
            "SELECT a.id, b.id FROM orders a JOIN orders b ON b.id = a.customer_id \
             WHERE b.id = 6 ORDER BY a.id LIMIT 2"
        )
        .unwrap()
        .rows,
        vec![
            vec![Value::Integer(5), Value::Integer(6)],
            vec![Value::Integer(53), Value::Integer(6)],
        ]
    );
}

#[test]
fn rows_an_index_reads_out_of_key_order_still_join_on_the_key() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute("CREATE TABLE ranked (id INTEGER PRIMARY KEY, score INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX ranked_score ON ranked (score)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for id in 1..=CUSTOMERS {
        conn.execute_params(
            "INSERT INTO ranked VALUES ($1, $2)",
            &[Value::Integer(id), Value::Integer(id * 2 % 5)],
        )
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    let join = "FROM ranked r JOIN customers c ON c.id = r.id";
    let plan = conn
        .query(&format!("EXPLAIN SELECT r.id {join} WHERE r.score >= 2"))
        .unwrap()
        .rows;
    assert!(
        matches!(&plan[0][0], Value::Text(line) if line.contains("ranked_score")),
        "{plan:?}"
    );
    // Scores 2, 3 and 4 belong to the ids that leave 1, 4 and 2 when divided by 5. One score
    // comes out of the index in key order, several do not.
    for (condition, matches) in [("r.score >= 2", 39), ("r.score = 2", 13)] {
        for (begin, prefix) in MODES {
            if let Some(begin) = begin {
                conn.execute(begin).unwrap();
            }
            let select = format!("{prefix}SELECT r.id, c.name {join}");
            let first = outcome(&conn, &format!("{select} WHERE {condition} ORDER BY r.id"));
            let after = outcome(
                &conn,
                &format!("{select} WHERE ({condition} OR c.id <> c.id) ORDER BY r.id"),
            );
            if begin.is_some() {
                conn.execute("ROLLBACK").unwrap();
            }
            assert_eq!(first, after, "{begin:?} {prefix}: {condition}");
            assert_eq!(
                first.unwrap().len(),
                matches,
                "{begin:?} {prefix}: {condition}"
            );
        }
    }
}

#[test]
fn a_prepared_join_takes_its_first_table_conditions_anew_on_every_run() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let statement = conn
        .prepare(
            "SELECT o.id, c.id FROM orders o JOIN customers c ON c.id = o.customer_id \
             WHERE o.id IN ($1, $2) ORDER BY o.id",
        )
        .unwrap();
    for (first, second, expected) in [
        (5, 6, vec![(5, 6), (6, 7)]),
        (40, 41, vec![(41, 42)]),
        (9998, 9999, vec![]),
        (6, 5, vec![(5, 6), (6, 7)]),
    ] {
        let rows = statement
            .query_collect(&[Value::Integer(first), Value::Integer(second)])
            .unwrap()
            .rows;
        let expected: Vec<Vec<Value>> = expected
            .into_iter()
            .map(|(order, customer)| vec![Value::Integer(order), Value::Integer(customer)])
            .collect();
        assert_eq!(rows, expected, "{first}, {second}");
    }
}

#[test]
fn first_table_conditions_read_generated_and_defaulted_columns() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute(
        "CREATE TABLE lines (id INTEGER PRIMARY KEY, order_id INTEGER, qty INTEGER, \
         double_qty INTEGER GENERATED ALWAYS AS (qty * 2) VIRTUAL)",
    )
    .unwrap();
    conn.execute("INSERT INTO lines (id, order_id, qty) VALUES (1, 5, 1), (2, 6, 2), (3, 7, 2)")
        .unwrap();
    conn.execute("ALTER TABLE lines ADD COLUMN unit TEXT DEFAULT 'box'")
        .unwrap();
    conn.execute("INSERT INTO lines (id, order_id, qty, unit) VALUES (4, 5, 2, 'crate')")
        .unwrap();
    for (begin, prefix) in MODES {
        if let Some(begin) = begin {
            conn.execute(begin).unwrap();
        }
        let rows = conn
            .query(&format!(
                "{prefix}SELECT l.id, l.unit, l.double_qty, o.total FROM lines l \
                 JOIN orders o ON o.id = l.order_id \
                 WHERE l.double_qty = 4 AND l.unit = 'box' ORDER BY l.id"
            ))
            .unwrap()
            .rows;
        if begin.is_some() {
            conn.execute("ROLLBACK").unwrap();
        }
        assert_eq!(
            rows,
            vec![
                vec![
                    Value::Integer(2),
                    Value::Text("box".into()),
                    Value::Integer(4),
                    Value::Integer(2),
                ],
                vec![
                    Value::Integer(3),
                    Value::Text("box".into()),
                    Value::Integer(4),
                    Value::Integer(3),
                ],
            ],
            "{begin:?} {prefix}"
        );
    }
}

#[test]
fn explain_shows_how_a_join_reads_its_first_table() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let first_line = |condition: &str| {
        let plan = conn
            .query(&format!(
                "EXPLAIN SELECT o.id, c.name FROM orders o \
                 JOIN customers c ON c.id = o.customer_id WHERE {condition}"
            ))
            .unwrap()
            .rows;
        match &plan[0][0] {
            Value::Text(line) => line.to_string(),
            other => panic!("expected a plan line, got {other:?}"),
        }
    };
    assert_eq!(
        first_line("o.id IN (6, 5)"),
        "SEARCH TABLE orders AS o USING PRIMARY KEY LIST (id IN (5, 6)) of 512 rows"
    );
    assert_eq!(first_line("o.total = 3"), "SCAN TABLE orders AS o rows=512");
    assert_eq!(first_line("c.id = 6"), "SCAN TABLE orders AS o rows=512");
}
