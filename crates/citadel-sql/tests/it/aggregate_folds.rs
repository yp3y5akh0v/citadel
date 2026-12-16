//! An ungrouped aggregate answers alike with no condition, with one its rows' stored bytes
//! answer and with one that needs their decoded columns.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, SqlError, Value};

fn database() -> citadel::Database {
    DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// Conditions every row passes whose `n` is from 0 to 999: none, one comparison and a
/// conjunction.
const EVERY_ROW: [&str; 3] = ["", " WHERE n >= 0", " WHERE n >= 0 AND n < 1000"];

/// Asserts `select` answers the one row `expected` under each of `conditions`, outside a
/// transaction and inside one.
fn assert_answers(conn: &Connection<'_>, select: &str, conditions: &[&str], expected: &[Value]) {
    for in_transaction in [false, true] {
        if in_transaction {
            conn.execute("BEGIN").unwrap();
        }
        for condition in conditions {
            let sql = format!("{select}{condition}");
            let found = conn
                .query(&sql)
                .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
            assert_eq!(
                found.rows,
                [expected.to_vec()],
                "{sql}, in a transaction: {in_transaction}"
            );
        }
        if in_transaction {
            conn.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn an_aggregate_over_a_key_column_answers_whatever_type_the_key_holds() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE names (name TEXT PRIMARY KEY, n INTEGER)",
        "INSERT INTO names VALUES ('b', 1), ('a', 2), ('c', 3)",
        "CREATE TABLE reals (x REAL PRIMARY KEY, n INTEGER)",
        "INSERT INTO reals VALUES (1.5, 1), (2.5, 2)",
        "CREATE TABLE pairs (a INTEGER, b TEXT, n INTEGER, PRIMARY KEY (a, b))",
        "INSERT INTO pairs VALUES (1, 'x', 1), (1, 'y', 2), (2, 'x', 3)",
        "CREATE TABLE days (d DATE PRIMARY KEY, n INTEGER)",
        "INSERT INTO days VALUES ('2026-01-02', 1), ('2026-03-04', 2)",
        "CREATE TABLE flags (f BOOLEAN PRIMARY KEY, n INTEGER)",
        "INSERT INTO flags VALUES (TRUE, 1), (FALSE, 2)",
    ] {
        conn.execute(sql).unwrap();
    }
    let text = |text: &str| Value::Text(text.into());
    let aggregates = [
        (
            "SELECT COUNT(name), MIN(name), MAX(name) FROM names",
            vec![Value::Integer(3), text("a"), text("c")],
        ),
        (
            "SELECT COUNT(x), SUM(x), AVG(x), MIN(x), MAX(x) FROM reals",
            vec![
                Value::Integer(2),
                Value::Real(4.0),
                Value::Real(2.0),
                Value::Real(1.5),
                Value::Real(2.5),
            ],
        ),
        (
            "SELECT COUNT(b), MIN(b), MAX(b), SUM(a), MAX(a) FROM pairs",
            vec![
                Value::Integer(3),
                text("x"),
                text("y"),
                Value::Integer(4),
                Value::Integer(2),
            ],
        ),
        (
            "SELECT COUNT(d), MIN(d), MAX(d) FROM days",
            vec![Value::Integer(2), Value::Date(20_455), Value::Date(20_516)],
        ),
        (
            "SELECT COUNT(f), MIN(f), MAX(f) FROM flags",
            vec![
                Value::Integer(2),
                Value::Boolean(false),
                Value::Boolean(true),
            ],
        ),
    ];
    for (select, expected) in aggregates {
        assert_answers(&conn, select, &EVERY_ROW, &expected);
    }
}

#[test]
fn aggregates_answer_whatever_order_they_name_their_columns_in() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    // Rows 1 and 2 are older than `d` and read its default.
    for sql in [
        "CREATE TABLE wide (id INTEGER PRIMARY KEY, n INTEGER, a INTEGER, b TEXT, c REAL)",
        "INSERT INTO wide VALUES (1, 1, 10, 'x', 1.5), (2, 2, NULL, NULL, NULL)",
        "ALTER TABLE wide ADD COLUMN d INTEGER DEFAULT 5",
        "INSERT INTO wide VALUES (3, 3, 30, 'z', 2.5, 50), (4, 4, 40, NULL, NULL, NULL)",
    ] {
        conn.execute(sql).unwrap();
    }
    let text = |text: &str| Value::Text(text.into());
    let aggregates = [
        (
            "SELECT SUM(a), MIN(b), MAX(c), SUM(d) FROM wide",
            vec![
                Value::Integer(80),
                text("x"),
                Value::Real(2.5),
                Value::Integer(60),
            ],
        ),
        (
            "SELECT SUM(d), MAX(c), MIN(b), SUM(a) FROM wide",
            vec![
                Value::Integer(60),
                Value::Real(2.5),
                text("x"),
                Value::Integer(80),
            ],
        ),
        (
            "SELECT MIN(a), MAX(a), SUM(a), COUNT(a), AVG(a) FROM wide",
            vec![
                Value::Integer(10),
                Value::Integer(40),
                Value::Integer(80),
                Value::Integer(3),
                Value::Real(80.0 / 3.0),
            ],
        ),
        (
            "SELECT MAX(c), COUNT(*), SUM(a), SUM(id), MIN(c), COUNT(b), SUM(a), MAX(d), MIN(n) \
             FROM wide",
            vec![
                Value::Real(2.5),
                Value::Integer(4),
                Value::Integer(80),
                Value::Integer(10),
                Value::Real(1.5),
                Value::Integer(2),
                Value::Integer(80),
                Value::Integer(50),
                Value::Integer(1),
            ],
        ),
    ];
    for (select, expected) in aggregates {
        assert_answers(&conn, select, &EVERY_ROW, &expected);
    }
}

#[test]
fn a_filtered_aggregate_folds_the_rows_its_condition_keeps() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    // Rows 1 and 2 are older than `w` and `s` and read their defaults.
    for sql in [
        "CREATE TABLE grown (id INTEGER PRIMARY KEY, n INTEGER)",
        "INSERT INTO grown VALUES (1, 1), (2, 2)",
        "ALTER TABLE grown ADD COLUMN w INTEGER DEFAULT 7",
        "ALTER TABLE grown ADD COLUMN s TEXT DEFAULT 'dflt'",
        "INSERT INTO grown VALUES (3, 3, 30, 'zz'), (4, 4, NULL, NULL)",
    ] {
        conn.execute(sql).unwrap();
    }
    let select = "SELECT COUNT(*), SUM(id), COUNT(w), SUM(w), AVG(w), MIN(w), MAX(w), \
                  COUNT(s), MIN(s), MAX(s) FROM grown";
    let text = |text: &str| Value::Text(text.into());

    // Rows 2 to 4, kept by a comparison of stored bytes, by decoded columns and by key.
    assert_answers(
        &conn,
        select,
        &[
            " WHERE n >= 2",
            " WHERE n + 0 >= 2",
            " WHERE n BETWEEN 2 AND 4",
            " WHERE n >= 2 AND n < 1000",
            " WHERE id >= 2",
            " WHERE id IN (2, 3, 4)",
            " WHERE id >= 2 AND n < 1000",
        ],
        &[
            Value::Integer(3),
            Value::Integer(9),
            Value::Integer(2),
            Value::Integer(37),
            Value::Real(18.5),
            Value::Integer(7),
            Value::Integer(30),
            Value::Integer(2),
            text("dflt"),
            text("zz"),
        ],
    );
    // Rows 1 and 2, kept by the default of the column the condition reads.
    assert_answers(
        &conn,
        select,
        &[" WHERE w = 7", " WHERE w = 7 AND n < 1000"],
        &[
            Value::Integer(2),
            Value::Integer(3),
            Value::Integer(2),
            Value::Integer(14),
            Value::Real(7.0),
            Value::Integer(7),
            Value::Integer(7),
            Value::Integer(2),
            text("dflt"),
            text("dflt"),
        ],
    );
}

#[test]
fn a_sum_names_the_type_of_a_value_that_is_no_number() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE labels (id INTEGER PRIMARY KEY, n INTEGER, label TEXT, seen BOOLEAN)",
        "INSERT INTO labels VALUES (1, 1, 'x', TRUE)",
    ] {
        conn.execute(sql).unwrap();
    }
    let assert_refused = |sql: &str, named: &str| {
        let error = conn.query(sql).unwrap_err();
        assert!(
            matches!(
                &error,
                SqlError::TypeMismatch { expected, got } if expected == "numeric" && got == named
            ),
            "{sql}: {error:?}"
        );
    };
    for condition in EVERY_ROW {
        assert_refused(&format!("SELECT SUM(label) FROM labels{condition}"), "TEXT");
        assert_refused(&format!("SELECT AVG(label) FROM labels{condition}"), "TEXT");
        assert_refused(
            &format!("SELECT SUM(seen) FROM labels{condition}"),
            "BOOLEAN",
        );
        assert_refused(
            &format!("SELECT n, SUM(label) FROM labels{condition} GROUP BY n"),
            "TEXT",
        );
    }
}
