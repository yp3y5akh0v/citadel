//! A column named without a qualifier belongs to one table of its join.

use citadel::DatabaseBuilder;
use citadel_sql::{Connection, SqlError, Value};

/// How a statement reaches the join: the compiled plan, a read transaction, the interpreter
/// (a WITH clause keeps the statement from compiling) and a write transaction.
const MODES: [(Option<&str>, &str); 4] = [
    (None, ""),
    (Some("BEGIN READ ONLY"), ""),
    (None, "WITH unused AS (SELECT 1) "),
    (Some("BEGIN"), ""),
];

/// Orders 10 to 13 with their customers: (10, 3), (11, 1), (12, 2), (13, 1).
const JOINED: &str = "FROM orders o JOIN customers c ON c.id = o.customer_id";

type Answer = Result<Vec<Vec<Value>>, SqlError>;

fn database() -> citadel::Database {
    DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// Orders and customers both have `id`; customers and regions both have `tier`. Order 14 has
/// no customer.
fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, tier INTEGER)",
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, total INTEGER)",
        "CREATE TABLE regions (code INTEGER PRIMARY KEY, tier INTEGER)",
        "INSERT INTO customers VALUES (1, 'Bo', 1), (2, 'al', 2), (3, 'cy', 1)",
        "INSERT INTO orders VALUES (10, 3, 5), (11, 1, 7), (12, 2, 5), (13, 1, 9), (14, NULL, 3)",
        "INSERT INTO regions VALUES (1, 1), (2, 2)",
    ] {
        conn.execute(sql).unwrap();
    }
}

fn ints(rows: &[&[i64]]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|row| row.iter().map(|&value| Value::Integer(value)).collect())
        .collect()
}

fn ask(conn: &Connection<'_>, sql: &str) -> Answer {
    conn.query(sql).map(|result| result.rows)
}

/// What `sql` answers in each mode.
fn in_every_mode(conn: &Connection<'_>, sql: &str) -> Vec<Answer> {
    MODES
        .iter()
        .map(|(begin, prefix)| {
            if let Some(begin) = begin {
                conn.execute(begin).unwrap();
            }
            let answer = ask(conn, &format!("{prefix}{sql}"));
            if conn.in_transaction() {
                conn.execute("ROLLBACK").unwrap();
            }
            answer
        })
        .collect()
}

fn is_shared(answer: &Answer, name: &str) -> bool {
    matches!(answer, Err(SqlError::AmbiguousColumn(column)) if column == name)
}

/// The modes in which `sql` does not refuse `name` as a column two tables share.
fn accepted(conn: &Connection<'_>, sql: &str, name: &str) -> Vec<String> {
    in_every_mode(conn, sql)
        .iter()
        .enumerate()
        .filter(|(_, answer)| !is_shared(answer, name))
        .map(|(mode, answer)| format!("mode {mode}: {sql}: {answer:?}"))
        .collect()
}

/// The modes in which `sql` does not answer `rows`.
fn unanswered(conn: &Connection<'_>, sql: &str, rows: &[Vec<Value>]) -> Vec<String> {
    in_every_mode(conn, sql)
        .iter()
        .enumerate()
        .filter(|(_, answer)| !matches!(answer, Ok(answered) if answered == rows))
        .map(|(mode, answer)| format!("mode {mode}: {sql}: {answer:?}"))
        .collect()
}

#[test]
fn a_name_two_joined_tables_share_is_refused_in_every_clause() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let wrong: Vec<String> = [
        format!("SELECT o.total {JOINED} WHERE id = 11"),
        format!("SELECT o.total {JOINED} WHERE o.total IN (5, id)"),
        format!("SELECT COUNT(*) {JOINED} GROUP BY id"),
        format!("SELECT o.total, COUNT(*) {JOINED} GROUP BY o.total HAVING MAX(id) > 11"),
        format!("SELECT o.total {JOINED} ORDER BY id"),
        format!("SELECT o.total {JOINED} ORDER BY id DESC LIMIT 2"),
        format!("SELECT SUM(o.total) OVER (PARTITION BY id) {JOINED}"),
        format!("SELECT COUNT(id) {JOINED}"),
        format!("SELECT CASE WHEN id > 11 THEN 1 ELSE 0 END {JOINED}"),
        "SELECT o.total FROM orders o JOIN customers c ON id = o.customer_id".to_owned(),
    ]
    .iter()
    .flat_map(|sql| accepted(&conn, sql, "id"))
    .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn an_order_by_name_reads_the_output_column_the_select_list_names() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let wrong: Vec<String> = [
        (
            format!("SELECT c.id {JOINED} ORDER BY id"),
            ints(&[&[1], &[1], &[2], &[3]]),
        ),
        (
            format!("SELECT o.id {JOINED} ORDER BY id DESC"),
            ints(&[&[13], &[12], &[11], &[10]]),
        ),
        (
            format!("SELECT o.id, c.tier {JOINED} ORDER BY id DESC LIMIT 2"),
            ints(&[&[13, 1], &[12, 2]]),
        ),
        (
            format!("SELECT o.id AS placed, c.id {JOINED} ORDER BY id DESC, placed"),
            ints(&[&[10, 3], &[12, 2], &[11, 1], &[13, 1]]),
        ),
    ]
    .iter()
    .flat_map(|(sql, rows)| unanswered(&conn, sql, rows))
    .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn an_order_by_name_stays_shared_when_no_single_output_column_has_it() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let wrong: Vec<String> = [
        format!("SELECT o.id, c.id {JOINED} ORDER BY id"),
        format!("SELECT o.id AS placed {JOINED} ORDER BY id"),
        format!("SELECT o.id + 0 {JOINED} ORDER BY id"),
    ]
    .iter()
    .flat_map(|sql| accepted(&conn, sql, "id"))
    .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_group_by_name_takes_an_alias_only_when_no_table_has_the_name() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let mut wrong = accepted(
        &conn,
        &format!("SELECT o.total AS id, COUNT(*) {JOINED} GROUP BY id"),
        "id",
    );
    wrong.extend(unanswered(
        &conn,
        &format!("SELECT o.total AS amount, COUNT(*) {JOINED} GROUP BY amount ORDER BY amount"),
        &ints(&[&[5, 2], &[7, 1], &[9, 1]]),
    ));
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_name_is_shared_only_among_the_tables_that_can_supply_it() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    // The subquery's own table supplies `id` and `tier`.
    let mut wrong = unanswered(
        &conn,
        &format!(
            "SELECT o.id {JOINED} WHERE EXISTS \
             (SELECT 1 FROM customers WHERE id = o.customer_id AND tier = 1) ORDER BY o.id"
        ),
        &ints(&[&[10], &[11], &[13]]),
    );
    // An ON condition reads the tables joined so far; regions brings its `tier` later.
    let regional = "FROM orders o JOIN customers c ON c.id = o.customer_id AND tier = 1 \
                    JOIN regions r ON r.code = c.tier";
    wrong.extend(unanswered(
        &conn,
        &format!("SELECT o.id {regional} ORDER BY o.id"),
        &ints(&[&[10], &[11], &[13]]),
    ));
    wrong.extend(accepted(
        &conn,
        &format!("SELECT o.id {regional} WHERE tier = 1"),
        "tier",
    ));
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_join_that_reads_a_cte_refuses_a_shared_name() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let recent = "WITH recent AS (SELECT * FROM orders) SELECT";
    let joined = "FROM recent o JOIN customers c ON c.id = o.customer_id";
    for sql in [
        format!("{recent} c.name {joined} WHERE id = 11"),
        format!("{recent} o.total AS id, COUNT(*) {joined} GROUP BY id"),
    ] {
        let answer = ask(&conn, &sql);
        assert!(is_shared(&answer, "id"), "{sql}: {answer:?}");
    }
}

#[test]
fn a_view_over_a_join_refuses_a_shared_name() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let answer = conn
        .execute(&format!(
            "CREATE VIEW totals AS SELECT o.total {JOINED} WHERE id = 11"
        ))
        .and_then(|_| ask(&conn, "SELECT total FROM totals"));
    assert!(is_shared(&answer, "id"), "{answer:?}");
}

#[test]
fn a_qualified_sort_key_keeps_its_columns_collation_and_null_placement() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let names = ["al", "Bo", "Bo", "cy"].map(|name| vec![Value::Text(name.into())]);
    let mut wrong = unanswered(
        &conn,
        &format!("SELECT c.name {JOINED} ORDER BY c.name"),
        &names,
    );
    wrong.extend(unanswered(
        &conn,
        "SELECT c.id FROM orders o LEFT JOIN customers c ON c.id = o.customer_id \
         ORDER BY c.id DESC NULLS FIRST",
        &[
            vec![Value::Null],
            vec![Value::Integer(3)],
            vec![Value::Integer(2)],
            vec![Value::Integer(1)],
            vec![Value::Integer(1)],
        ],
    ));
    wrong.extend(unanswered(
        &conn,
        &format!("SELECT o.id {JOINED} ORDER BY o.id DESC LIMIT 2"),
        &ints(&[&[13], &[12]]),
    ));
    assert!(wrong.is_empty(), "{wrong:#?}");
}
