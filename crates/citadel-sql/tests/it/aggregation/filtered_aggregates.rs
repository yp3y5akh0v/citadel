//! An aggregate with a WHERE reads the rows its condition names by key or index instead of
//! the whole table, and answers as the same aggregate over every row does.

use citadel::DatabaseBuilder;
use citadel_sql::{Connection, ReadBudget, Value};

fn database() -> citadel::Database {
    DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

const ORDERS: i64 = 5_000;

/// `orders` holds ids 0..5000: `customer` (indexed) has five rows each, `amount` (indexed)
/// ten rows each, and they come in another order by amount than by id. An even id weighs
/// 1e16 and is noted `apple`, an odd one 3.0 and `Apple`: a sum of weights and the least
/// note depend on the order their rows are read in. `lines` is keyed by `(order_id, line)`
/// and holds five lines for each of 100 orders.
fn setup(conn: &Connection<'_>) {
    let orders: Vec<String> = (0..ORDERS)
        .map(|id| {
            let (weight, note) = if id % 2 == 0 {
                ("1e16", "apple")
            } else {
                ("3.0", "Apple")
            };
            format!(
                "({id}, {}, {}, {}, {weight}, '{note}')",
                id % 1_000,
                id % 3,
                (id * 31) % 1_000
            )
        })
        .collect();
    let lines: Vec<String> = (0..500)
        .map(|line| format!("({}, {}, {line})", line / 5, line % 5))
        .collect();
    for sql in [
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer INTEGER, bucket INTEGER, \
         amount INTEGER, weight REAL, note TEXT COLLATE NOCASE)",
        "CREATE INDEX orders_customer ON orders (customer)",
        "CREATE INDEX orders_amount ON orders (amount)",
        "CREATE TABLE lines (order_id INTEGER, line INTEGER, qty INTEGER, \
         PRIMARY KEY (order_id, line))",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    for rows in orders.chunks(500) {
        conn.execute(&format!("INSERT INTO orders VALUES {}", rows.join(", ")))
            .unwrap();
    }
    conn.execute(&format!("INSERT INTO lines VALUES {}", lines.join(", ")))
        .unwrap();
    conn.execute("COMMIT").unwrap();
    // The statement after a write transaction reloads the catalog; that scan is no query's.
    conn.query("SELECT id FROM orders WHERE id = 0").unwrap();
}

/// The transaction's own changes: a new order of customer 42 with a large amount, one of
/// the large amounts gone, and an amount in the id range 100..120 changed.
fn change_in_transaction(conn: &Connection<'_>) {
    for sql in [
        "BEGIN",
        "INSERT INTO orders VALUES (5000, 42, 0, 998, 3.0, 'APPLE')",
        "DELETE FROM orders WHERE id = 129",
        "UPDATE orders SET amount = 999 WHERE id = 105",
        "INSERT INTO lines VALUES (7, 5, 1000)",
    ] {
        conn.execute(sql).unwrap();
    }
}

const TOTALS: &str = "SELECT COUNT(*), COUNT(amount), SUM(amount), MIN(amount), MAX(amount), \
                      AVG(amount), SUM(weight), AVG(weight), MIN(note), MAX(note) FROM orders";
const GROUPS: &str = "SELECT bucket, COUNT(*), SUM(amount), SUM(weight), MIN(note), MAX(note) \
                      FROM orders";

/// Conditions a key or an index answers, and one only a scan does, each beside the same
/// condition computed from every row.
const TOTALS_CONDITIONS: [(&str, &str); 12] = [
    ("id = 77", "id + 0 = 77"),
    ("id IN (5, 9, 9, 6000)", "id + 0 IN (5, 9, 9, 6000)"),
    ("id >= 4990", "id + 0 >= 4990"),
    ("id >= 100 AND id < 120", "id + 0 >= 100 AND id + 0 < 120"),
    (
        "id >= 100 AND id < 120 AND bucket = 1",
        "id + 0 >= 100 AND id + 0 < 120 AND bucket = 1",
    ),
    ("customer = 42", "customer + 0 = 42"),
    (
        "customer = 42 AND bucket = 0",
        "customer + 0 = 42 AND bucket = 0",
    ),
    ("amount >= 998", "amount + 0 >= 998"),
    ("customer < 750", "customer + 0 < 750"),
    ("id > 9000", "id + 0 > 9000"),
    ("customer = 9999", "customer + 0 = 9999"),
    ("bucket = 1", "bucket + 0 = 1"),
];

/// The same for a grouped aggregate, whose fast lane takes one comparison.
const GROUPS_CONDITIONS: [(&str, &str); 5] = [
    ("id >= 4990", "id + 0 >= 4990"),
    ("id = 77", "id + 0 = 77"),
    ("customer = 42", "customer + 0 = 42"),
    ("amount >= 998", "amount + 0 >= 998"),
    ("customer < 750", "customer + 0 < 750"),
];

/// Asserts each statement answers alike with the condition a key or an index answers and
/// with the one computed from every row.
fn assert_alike(conn: &Connection<'_>, state: &str) {
    let answer = |sql: &str| format!("{:?}", conn.query(sql));
    for (named, computed) in TOTALS_CONDITIONS {
        // A count alone can come from the entries of an index or from stored bytes.
        for select in [TOTALS, "SELECT COUNT(*) FROM orders"] {
            assert_eq!(
                answer(&format!("{select} WHERE {named}")),
                answer(&format!("{select} WHERE {computed}")),
                "{select} WHERE {named}, {state}"
            );
        }
    }
    for (named, computed) in GROUPS_CONDITIONS {
        assert_eq!(
            answer(&format!("{GROUPS} WHERE {named} GROUP BY bucket")),
            answer(&format!("{GROUPS} WHERE {computed} GROUP BY bucket")),
            "grouped, {named}, {state}"
        );
    }
    assert_eq!(
        answer("SELECT COUNT(*), SUM(qty), MAX(line) FROM lines WHERE order_id = 7"),
        answer("SELECT COUNT(*), SUM(qty), MAX(line) FROM lines WHERE order_id + 0 = 7"),
        "a key prefix, {state}"
    );
}

#[test]
fn a_filtered_aggregate_answers_as_the_aggregate_over_every_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    assert_alike(&conn, "committed rows");
    change_in_transaction(&conn);
    assert_alike(&conn, "in a transaction with its own changes");
    conn.execute("ROLLBACK").unwrap();

    // Read in the index's order, the ten largest amounts would sum to exactly 5e16.
    let weights = conn
        .query("SELECT SUM(weight) FROM orders WHERE amount >= 998")
        .unwrap();
    assert_eq!(
        weights.rows,
        [[Value::Real(5.000000000000002e16)]],
        "the sum folds its rows in key order"
    );
}

/// How many rows `sql` scans.
fn rows_read(db: &citadel::Database, conn: &Connection<'_>, sql: &str) -> u64 {
    let scans = db.measure_scans();
    conn.query(sql).unwrap();
    scans.rows_scanned()
}

/// Aggregates whose condition names a few rows by key or index.
const OVER_NAMED_ROWS: [&str; 10] = [
    "SELECT SUM(amount) FROM orders WHERE id = 77",
    "SELECT SUM(amount) FROM orders WHERE id IN (5, 9)",
    "SELECT COUNT(*) FROM orders WHERE id >= 100 AND id < 120",
    "SELECT SUM(amount), MIN(note) FROM orders WHERE id >= 100 AND id < 120",
    "SELECT SUM(amount) FROM orders WHERE customer = 42",
    "SELECT COUNT(*) FROM orders WHERE customer = 42 AND bucket = 0",
    "SELECT SUM(weight) FROM orders WHERE amount >= 998",
    "SELECT bucket, COUNT(*) FROM orders WHERE customer = 42 GROUP BY bucket",
    "SELECT bucket, SUM(amount) FROM orders WHERE id >= 4990 GROUP BY bucket",
    "SELECT SUM(qty) FROM lines WHERE order_id = 7",
];

#[test]
fn a_filtered_aggregate_reads_the_rows_its_condition_names() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in OVER_NAMED_ROWS {
        let read = rows_read(&db, &conn, sql);
        assert!(read <= 40, "{sql} read {read} rows");
    }
}

#[test]
fn a_filtered_aggregate_in_a_transaction_reads_the_rows_its_condition_names() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    change_in_transaction(&conn);
    for sql in OVER_NAMED_ROWS {
        let read = rows_read(&db, &conn, sql);
        assert!(read <= 40, "{sql} read {read} rows");
    }
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn a_byte_limited_aggregate_reads_only_index_matches_and_folds_in_key_order() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, pos INTEGER, weight REAL, body TEXT)",
    )
    .unwrap();
    conn.execute("CREATE INDEX by_group ON t (grp)").unwrap();
    conn.execute("CREATE INDEX by_pos ON t (pos)").unwrap();
    conn.execute("BEGIN").unwrap();
    for id in 0..100 {
        // Ten hits exceed the usual five-fetch cutoff. A table scan would
        // charge the large value of a row outside either index range.
        let weight = match id {
            0 => 1e16,
            1 => -1e16,
            2 => 1.0,
            _ => 0.0,
        };
        let body = if id == 10 {
            "x".repeat(16_384)
        } else {
            String::new()
        };
        let row = [
            Value::Integer(id),
            Value::Integer(id / 10),
            Value::Integer(99 - id),
            Value::Real(weight),
            Value::Text(body.into()),
        ];
        conn.execute_params("INSERT INTO t VALUES ($1, $2, $3, $4, $5)", &row)
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        let reader = Connection::open(&db).unwrap();
        if let Some(begin) = begin {
            reader.execute(begin).unwrap();
        }
        // The second index visits the terms of the sum in reverse. In that
        // order the 1.0 would disappear before the two large terms cancel.
        for condition in ["grp = 0", "pos >= 90"] {
            let sql = format!("SELECT SUM(weight) FROM t WHERE {condition}");
            let budget = ReadBudget::new(128, 4096);
            let page = reader
                .query_params_bounded(&sql, &[], &budget)
                .unwrap_or_else(|err| panic!("{sql} {begin:?}: {err}"));
            assert_eq!(page.rows, [vec![Value::Real(1.0)]], "{sql} {begin:?}");
            let used = 4096 - budget.remaining();
            assert!(used > 0);
            assert!(reader
                .query_params_bounded(&sql, &[], &ReadBudget::new(128, used - 1))
                .is_err());
        }
        if begin.is_some() {
            reader.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn an_index_that_names_most_of_a_table_leaves_the_aggregate_to_one_scan() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let table = ORDERS as u64;
    for sql in [
        "SELECT SUM(amount) FROM orders WHERE customer < 750",
        "SELECT bucket, SUM(amount) FROM orders WHERE customer < 750 GROUP BY bucket",
    ] {
        let read = rows_read(&db, &conn, sql);
        assert!(
            (table..table + 400).contains(&read),
            "{sql} read {read} rows of {table}"
        );
    }
}
