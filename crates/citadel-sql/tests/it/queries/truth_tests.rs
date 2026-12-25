//! `IS [NOT] TRUE`, `IS [NOT] FALSE` and `IS [NOT] UNKNOWN` test a truth value and never
//! answer NULL.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{Connection, SqlError, Value};

fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

#[test]
fn a_truth_test_answers_for_true_false_and_unknown() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE flags (id INTEGER PRIMARY KEY, b BOOLEAN, n INTEGER)",
        "INSERT INTO flags VALUES (1, TRUE, 5), (2, FALSE, 0), (3, NULL, NULL)",
    ] {
        conn.execute(sql).unwrap();
    }
    // Per row: IS TRUE, IS NOT TRUE, IS FALSE, IS NOT FALSE, IS UNKNOWN, IS NOT UNKNOWN.
    let answers = [
        [true, false, false, true, false, true],
        [false, true, true, false, false, true],
        [false, true, false, true, true, false],
    ]
    .map(|row| row.map(Value::Boolean).to_vec());
    for operand in ["b", "n", "(n > 1)"] {
        let sql = format!(
            "SELECT {operand} IS TRUE, {operand} IS NOT TRUE, {operand} IS FALSE, \
             {operand} IS NOT FALSE, {operand} IS UNKNOWN, {operand} IS NOT UNKNOWN \
             FROM flags ORDER BY id"
        );
        assert_eq!(conn.query(&sql).unwrap().rows, answers, "{sql}");
    }
    let ids = |condition: &str| {
        let sql = format!("SELECT id FROM flags WHERE {condition} ORDER BY id");
        conn.query(&sql).unwrap().rows
    };
    assert_eq!(ids("b IS TRUE"), [[Value::Integer(1)]]);
    assert_eq!(
        ids("b IS NOT TRUE"),
        [[Value::Integer(2)], [Value::Integer(3)]]
    );
    assert_eq!(ids("n IS FALSE"), [[Value::Integer(2)]]);
    assert_eq!(ids("(n > 1) IS UNKNOWN"), [[Value::Integer(3)]]);
}

#[test]
fn a_truth_test_of_what_is_no_truth_value_is_refused() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for (operand, named) in [("'someday'", "TEXT"), ("DATE '2024-01-01'", "DATE")] {
        for test in [
            "TRUE",
            "NOT TRUE",
            "FALSE",
            "NOT FALSE",
            "UNKNOWN",
            "NOT UNKNOWN",
        ] {
            let sql = format!("SELECT {operand} IS {test}");
            let error = conn.query(&sql).unwrap_err();
            assert!(
                matches!(
                    &error,
                    SqlError::TypeMismatch { expected, got } if expected == "BOOLEAN" && got == named
                ),
                "{sql}: {error:?}"
            );
        }
    }
}
