use citadel::Database;
use citadel_sql::{Connection, Value};

use crate::answers::{database, shown, INTERPRETED};

const ORDERS: i64 = 512;
const CUSTOMERS: i64 = 64;

/// How a statement reaches the join: the compiled plan or the interpreter, each on a snapshot
/// and in a write transaction, and the plan in a read transaction.
const MODES: [(Option<&str>, &str); 5] = [
    (None, ""),
    (Some("BEGIN READ ONLY"), ""),
    (None, INTERPRETED),
    (Some("BEGIN"), ""),
    (Some("BEGIN"), INTERPRETED),
];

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
fn in_every_mode(db: &Database, conn: &Connection<'_>, sql: &str) -> Vec<(Vec<Vec<Value>>, u64)> {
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
fn a_small_side_fetches_the_joined_table_by_its_primary_key() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    // Order 8 has no customer; customer 8 is of tier 0, which is no customer's id.
    for (sql, answers) in [
        (
            "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id \
             WHERE o.id IN (5, 6, 7) AND c.id > MODE - 9",
            3,
        ),
        (
            "SELECT o.id, c.name FROM orders o LEFT JOIN customers c ON c.id = o.customer_id \
             WHERE o.id IN (5, 6, 8) AND o.id > MODE - 9",
            3,
        ),
        (
            "SELECT o.id, d.name FROM orders o JOIN customers c ON c.id = o.customer_id \
             JOIN customers d ON d.id = c.tier WHERE o.id IN (5, 6, 7) AND d.id > MODE - 9",
            2,
        ),
        (
            "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id \
             WHERE o.id = 5 AND c.id > MODE - 9",
            1,
        ),
    ] {
        for (mode, (rows, scanned)) in in_every_mode(&db, &conn, sql).into_iter().enumerate() {
            assert_eq!(rows.len(), answers, "mode {mode}: {sql}");
            assert_eq!(scanned, 0, "mode {mode}: {sql}");
        }
    }
}

#[test]
fn a_side_too_large_for_key_fetches_scans_the_joined_table() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    // Sixty-four customers: sixteen orders fetch them by key, seventeen read them all.
    let with_a_customer: Vec<String> = (1..20)
        .filter(|order| order % 8 != 0)
        .map(|order| order.to_string())
        .collect();
    for (orders, scanned_customers) in [(16, 0), (17, 64)] {
        let sql = format!(
            "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id \
             WHERE o.id IN ({}) AND c.id > MODE - 9",
            with_a_customer[..orders].join(", ")
        );
        for (mode, (rows, scanned)) in in_every_mode(&db, &conn, &sql).into_iter().enumerate() {
            assert_eq!(rows.len(), orders, "mode {mode}: {sql}");
            assert_eq!(scanned, scanned_customers, "mode {mode}: {sql}");
        }
    }
    // A join that keeps unmatched right rows needs them all; customers 61 to 64 have no order.
    for (mode, (rows, scanned)) in in_every_mode(
        &db,
        &conn,
        "SELECT o.id, c.id FROM orders o RIGHT JOIN customers c ON c.id = o.customer_id \
         WHERE c.id > MODE + 60",
    )
    .into_iter()
    .enumerate()
    {
        assert_eq!(rows.len(), 4 - mode, "mode {mode}");
        assert_eq!(scanned, (ORDERS + CUSTOMERS) as u64, "mode {mode}");
    }
}

#[test]
fn fetching_by_key_answers_as_reading_the_whole_table_does() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute("CREATE TABLE marks (id INTEGER PRIMARY KEY, customer REAL, word TEXT)")
        .unwrap();
    conn.execute(
        "INSERT INTO marks VALUES (1, 6.0, '6'), (2, 7.5, 'customer 7'), (3, NULL, NULL), \
         (4, 6.0, 'Customer 9'), (5, 999.0, 'none'), (6, -0.0, ''), (7, NULL, '2026-01-05')",
    )
    .unwrap();
    // A day for every customer, from the second of January on.
    conn.execute("CREATE TABLE days (day DATE PRIMARY KEY, n INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO days SELECT DATE '2026-01-01' + id, id FROM customers")
        .unwrap();
    // Every customer's name, and the empty one.
    conn.execute("CREATE TABLE names (name TEXT PRIMARY KEY, n INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO names SELECT name, id FROM customers")
        .unwrap();
    conn.execute("INSERT INTO names VALUES ('', 0)").unwrap();
    conn.execute("CREATE TABLE labels (id INTEGER PRIMARY KEY, word TEXT COLLATE NOCASE)")
        .unwrap();
    conn.execute("INSERT INTO labels VALUES (1, 'CUSTOMER 7'), (2, 'customer 9'), (3, NULL)")
        .unwrap();
    // Each pair joins once on the key and once on an expression of the same value, which
    // no key lookup can serve.
    let pairs = [
        (
            "orders o {join} customers c ON c.id = o.customer_id WHERE o.id IN (5, 8, 16, 53)",
            "orders o {join} customers c ON c.id = o.customer_id + 0 WHERE o.id IN (5, 8, 16, 53)",
            "o.id, c.id",
        ),
        (
            "marks m {join} customers c ON c.id = m.customer",
            "marks m {join} customers c ON c.id = m.customer + 0",
            "m.id, c.id",
        ),
        (
            "marks m {join} customers c ON c.id = m.customer WHERE m.id IN (1, 4, 5, 6)",
            "marks m {join} customers c ON c.id = m.customer + 0 WHERE m.id IN (1, 4, 5, 6)",
            "m.id, c.id",
        ),
        (
            "marks m {join} customers c ON m.word = c.id",
            "marks m {join} customers c ON m.word || '' = c.id",
            "m.id, c.id",
        ),
        (
            "marks m {join} names k ON k.name = m.word",
            "marks m {join} names k ON k.name = m.word || ''",
            "m.id, k.n",
        ),
        (
            "labels l {join} names k ON l.word = k.name",
            "labels l {join} names k ON l.word = k.name || ''",
            "l.id, k.n",
        ),
        (
            "labels l {join} names k ON k.name = l.word",
            "labels l {join} names k ON k.name = l.word || ''",
            "l.id, k.n",
        ),
        // A text equals a day only once it is read as one.
        (
            "marks m {join} days d ON d.day = m.word",
            "marks m {join} days d ON d.day = m.word || ''",
            "m.id, d.n",
        ),
    ];
    for (begin, prefix) in MODES {
        for join in ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL OUTER JOIN"] {
            for (keyed, computed, columns) in pairs {
                if let Some(begin) = begin {
                    conn.execute(begin).unwrap();
                }
                let [keyed, computed] = [keyed, computed].map(|from| {
                    outcome(
                        &conn,
                        &format!(
                            "{prefix}SELECT {columns} FROM {} ORDER BY 1, 2",
                            from.replace("{join}", join)
                        ),
                    )
                });
                if begin.is_some() {
                    conn.execute("ROLLBACK").unwrap();
                }
                assert_eq!(keyed, computed, "{begin:?} {prefix}: {join} of {columns}");
                assert!(keyed.is_ok(), "{join} of {columns}: {keyed:?}");
            }
        }
    }
}

#[test]
fn a_key_fetch_reads_what_its_own_transaction_wrote() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO customers VALUES (100, 'written here', 0)")
        .unwrap();
    conn.execute("INSERT INTO orders VALUES (2000, 100, 1, DATE '2026-01-02')")
        .unwrap();
    let rows = conn
        .query(
            "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id \
             WHERE o.id = 2000",
        )
        .unwrap()
        .rows;
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(
        rows,
        vec![vec![
            Value::Integer(2000),
            Value::Text("written here".into())
        ]]
    );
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
        "o.id = ANY (ARRAY[5, 40, 41, 9999])",
        "o.id <> ALL (ARRAY[5, NULL])",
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
    ];
    let fallible = [
        "o.id = ANY (5)",
        "o.placed = 'soon'",
        "o.total / (o.id - 40) = 0",
    ];
    for (begin, prefix) in MODES {
        for join in joins {
            for condition in conditions.into_iter().chain(fallible) {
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
                // Equal errors on both paths would also pass the comparison.
                assert!(
                    first.is_ok() || fallible.contains(&condition),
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

/// Prepared once, the joins answer in every state of the tables as the interpreter does.
#[test]
fn a_prepared_join_reads_the_tables_as_its_transaction_left_them() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let joins = [
        "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id \
         WHERE o.id = 5",
        "SELECT o.id, c.name FROM orders o LEFT JOIN customers c ON c.id = o.customer_id \
         WHERE o.id < 7 ORDER BY o.id",
        "SELECT o.id, c.id FROM orders o JOIN customers c ON c.tier = o.total AND c.id > o.id \
         ORDER BY o.id, c.id",
        "SELECT c.id, COUNT(o.id) FROM customers c LEFT JOIN orders o ON o.customer_id = c.id \
         GROUP BY c.id ORDER BY c.id",
        "SELECT c.name, o.id FROM orders o RIGHT JOIN customers c ON c.id = o.customer_id \
         WHERE c.id > 45 ORDER BY c.id, o.id",
        "SELECT o.id, d.name FROM orders o JOIN customers c ON c.id = o.customer_id \
         JOIN customers d ON d.id = c.tier ORDER BY o.id",
    ];
    let prepared = joins.map(|sql| conn.prepare(sql).unwrap());
    let check = |state: &str| {
        for (sql, statement) in joins.iter().zip(&prepared) {
            let rows = statement.query_collect(&[]).unwrap().rows;
            let interpreted = outcome(&conn, &format!("{INTERPRETED}{sql}"));
            assert_eq!(Ok(rows), interpreted, "{state}: {sql}");
        }
    };
    check("before");
    for end in ["ROLLBACK", "COMMIT"] {
        for sql in [
            "BEGIN",
            "UPDATE customers SET name = 'changed', tier = 2 WHERE id = 6",
            "DELETE FROM customers WHERE id = 7",
            "INSERT INTO orders VALUES (0, 6, 1, NULL)",
            "UPDATE orders SET customer_id = 50 WHERE id = 5",
            end,
        ] {
            conn.execute(sql).unwrap();
            check(sql);
        }
    }
}

#[test]
fn first_table_conditions_read_generated_and_defaulted_columns() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    // `share` has no value where `qty` is 2, and no join below reads it.
    conn.execute(
        "CREATE TABLE lines (id INTEGER PRIMARY KEY, order_id INTEGER, qty INTEGER, \
         double_qty INTEGER GENERATED ALWAYS AS (qty * 2) VIRTUAL, \
         share INTEGER GENERATED ALWAYS AS (12 / (qty - 2)) VIRTUAL)",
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
        let select = "SELECT l.id, l.unit, l.double_qty, o.total FROM lines l";
        for (rest, expected) in [
            (
                "JOIN orders o ON o.id = l.order_id \
                 WHERE l.double_qty = 4 AND l.unit = 'box' ORDER BY l.id",
                &["2|box|4|2", "3|box|4|3"][..],
            ),
            (
                "JOIN orders o ON o.id = l.order_id WHERE l.id = 2 AND l.double_qty > 3",
                &["2|box|4|2"],
            ),
            // The other orders have no line and so no `l.id`.
            (
                "RIGHT JOIN orders o ON o.id = l.order_id WHERE l.id = 2",
                &["2|box|4|2"],
            ),
        ] {
            let rows = shown(&conn, &format!("{prefix}{select} {rest}"));
            assert_eq!(rows, expected, "{begin:?} {prefix}: {rest}");
        }
        if begin.is_some() {
            conn.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn explain_shows_how_a_join_reads_its_tables() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let plan = |join: &str, condition: &str| -> Vec<String> {
        conn.query(&format!(
            "EXPLAIN SELECT o.id, c.name FROM orders o {join} WHERE {condition}"
        ))
        .unwrap()
        .rows
        .iter()
        .map(|row| match &row[0] {
            Value::Text(line) => line.to_string(),
            other => panic!("expected a plan line, got {other:?}"),
        })
        .collect()
    };
    let customers = "JOIN customers c ON c.id = o.customer_id";
    let scanned = [
        "SCAN TABLE orders AS o rows=512",
        "SCAN TABLE customers AS c rows=64",
        "NESTED LOOP",
    ];
    assert_eq!(
        plan(customers, "o.id IN (6, 5)"),
        [
            "SEARCH TABLE orders AS o USING PRIMARY KEY LIST (id IN (5, 6)) of 512 rows",
            "SEARCH TABLE customers AS c USING PRIMARY KEY (id = o.customer_id) of 64 rows",
            "NESTED LOOP",
        ]
    );
    assert_eq!(
        plan(
            "JOIN customers c ON c.id = o.customer_id JOIN customers d ON d.id = c.tier",
            "o.id = 5"
        ),
        [
            "SEARCH TABLE orders AS o USING PRIMARY KEY (id = 5) of 512 rows",
            "SEARCH TABLE customers AS c USING PRIMARY KEY (id = o.customer_id) of 64 rows",
            "SEARCH TABLE customers AS d USING PRIMARY KEY (id = c.tier) of 64 rows",
            "NESTED LOOP",
        ]
    );
    // Seventeen listed orders are too many for sixty-four customers, a tier is no key, and
    // neither condition below tells how many orders remain.
    assert_eq!(
        plan(
            customers,
            "o.id IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17)"
        )[1..],
        scanned[1..]
    );
    assert_eq!(
        plan("JOIN customers c ON c.tier = o.total", "o.id = 5")[1..],
        scanned[1..]
    );
    // After a table read in full the left side's size is not known again.
    assert_eq!(
        plan(
            "JOIN customers c ON c.tier = o.total JOIN customers d ON d.id = c.id",
            "o.id = 5"
        )[1..],
        [
            "SCAN TABLE customers AS c rows=64",
            "SCAN TABLE customers AS d rows=64",
            "NESTED LOOP",
        ]
    );
    assert_eq!(plan(customers, "o.total = 3"), scanned);
    assert_eq!(plan(customers, "c.id = 6"), scanned);
}

#[test]
fn an_array_can_restrict_a_join_only_when_it_preserves_errors() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let sql = "SELECT o.id FROM orders o JOIN customers c ON c.id = o.customer_id";
    for (rows, scanned) in in_every_mode(
        &db,
        &conn,
        &format!("{sql} WHERE o.id = ANY (ARRAY[5, 8, 5])"),
    ) {
        assert_eq!(rows, [vec![Value::Integer(5)]]);
        assert_eq!(scanned, 0);
    }
    for tail in [
        "WHERE 4/c.tier > 0 AND o.id = ANY (ARRAY[5])",
        "WHERE o.id = ANY (ARRAY[5, NULL]) AND 4/c.tier > 0",
        "AND 4/c.tier > 0 WHERE o.id = ANY (ARRAY[5])",
    ] {
        for prefix in ["", INTERPRETED] {
            let stmt = format!("{prefix}{sql} {tail}");
            assert!(
                matches!(
                    conn.query(&stmt),
                    Err(citadel_sql::SqlError::DivisionByZero)
                ),
                "{stmt}"
            );
        }
    }
    // No order matches, so the invalid right operand is never evaluated.
    conn.execute("DELETE FROM customers WHERE id <= 48")
        .unwrap();
    assert!(shown(&conn, &format!("{sql} WHERE o.id = ANY (5)")).is_empty());
}
