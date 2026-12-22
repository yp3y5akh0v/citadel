//! A value computed from a statement's constants is a constant to the planner: a key or a
//! range it bounds reads the rows a literal would, and it compares as its expression does.

use citadel::DatabaseBuilder;
use citadel_sql::{Connection, Value};

fn database() -> citadel::Database {
    DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// `t` 1 to 100, `v` ten times the id and indexed. `names` holds 'x', 'X' and 'y' under a
/// binary key.
fn setup(conn: &Connection<'_>) {
    let rows: Vec<String> = (1..=100).map(|id| format!("({id}, {})", id * 10)).collect();
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)".to_owned(),
        "CREATE INDEX t_v ON t (v)".to_owned(),
        format!("INSERT INTO t VALUES {}", rows.join(", ")),
        "CREATE TABLE names (name TEXT PRIMARY KEY, n INTEGER)".to_owned(),
        "INSERT INTO names VALUES ('x', 0), ('X', 0), ('y', 0)".to_owned(),
    ] {
        conn.execute(&sql).unwrap();
    }
    // The statement after a write transaction reloads the catalog; that scan is no query's.
    conn.query("SELECT id FROM t WHERE id = 0").unwrap();
}

fn texts(values: &[&str]) -> Vec<Vec<Value>> {
    values
        .iter()
        .map(|value| vec![Value::Text((*value).into())])
        .collect()
}

#[test]
fn a_computed_bound_reads_the_rows_the_literal_it_equals_reads() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let read = |sql: &str, params: &[Value]| {
        let scans = db.measure_scans();
        let answer = format!("{:?}", conn.execute_params(sql, params));
        (answer, scans.rows_scanned())
    };
    for (computed, literal) in [
        (
            "SELECT v FROM t WHERE id = 4 + 1",
            "SELECT v FROM t WHERE id = 5",
        ),
        (
            "SELECT v FROM t WHERE id = -(-6)",
            "SELECT v FROM t WHERE id = 6",
        ),
        (
            "SELECT v FROM t WHERE id = COALESCE(NULL, 7)",
            "SELECT v FROM t WHERE id = 7",
        ),
        (
            "SELECT v FROM t WHERE id = CASE WHEN 1 = 1 THEN 8 ELSE 9 END",
            "SELECT v FROM t WHERE id = 8",
        ),
        (
            "SELECT COUNT(*) FROM t WHERE id >= 20 AND id < 20 + 10",
            "SELECT COUNT(*) FROM t WHERE id >= 20 AND id < 30",
        ),
        (
            "SELECT v FROM t WHERE id BETWEEN 40 AND 40 + 2 ORDER BY id",
            "SELECT v FROM t WHERE id BETWEEN 40 AND 42 ORDER BY id",
        ),
        (
            "SELECT v FROM t WHERE id IN (50 + 1, 50 + 3) ORDER BY id",
            "SELECT v FROM t WHERE id IN (51, 53) ORDER BY id",
        ),
        (
            "SELECT id FROM t WHERE v = 60 * 10",
            "SELECT id FROM t WHERE v = 600",
        ),
        (
            "SELECT id FROM t WHERE v > 990 + 5 ORDER BY id",
            "SELECT id FROM t WHERE v > 995 ORDER BY id",
        ),
        (
            "UPDATE t SET v = v + 1 WHERE id = 10 + 1",
            "UPDATE t SET v = v + 1 WHERE id = 12",
        ),
        (
            "DELETE FROM t WHERE id = 13 + 1",
            "DELETE FROM t WHERE id = 15",
        ),
    ] {
        assert_eq!(read(computed, &[]), read(literal, &[]), "{computed}");
    }
    assert_eq!(
        read("SELECT v FROM t WHERE id = $1 + 1", &[Value::Integer(70)]),
        read("SELECT v FROM t WHERE id = $1", &[Value::Integer(71)]),
    );
    assert_eq!(
        read(
            "SELECT COUNT(*) FROM t WHERE id >= $1 AND id < $1 + 10",
            &[Value::Integer(80)]
        ),
        read(
            "SELECT COUNT(*) FROM t WHERE id >= $1 AND id < $2",
            &[Value::Integer(80), Value::Integer(90)]
        ),
    );
}

#[test]
fn a_planned_comparison_answers_as_the_same_comparison_evaluated_for_each_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for constant in [
        "4 + 1",
        "2.0 + 3",
        "2.5 + 3",
        "'5' || ''",
        "NULL + 1",
        "1 / 0",
        "-(-5)",
        "COALESCE(NULL, 5)",
        "CAST('5' AS INTEGER) + 0",
        "9223372036854775807 + 1",
        "1e3 - 995",
        "(1 = 1)",
        "ABS(-5)",
        "LENGTH('hello')",
        "CASE WHEN 1 = 2 THEN 4 ELSE 5 END",
    ] {
        for comparison in ["=", "<>", "<", "<=", ">", ">="] {
            for column in ["id", "v"] {
                let planned =
                    format!("SELECT id FROM t WHERE {column} {comparison} {constant} ORDER BY id");
                let for_each_row = format!(
                    "SELECT id FROM t WHERE {column} + 0 {comparison} {constant} ORDER BY id"
                );
                assert_eq!(
                    format!("{:?}", conn.query(&planned)),
                    format!("{:?}", conn.query(&for_each_row)),
                    "{planned}"
                );
            }
        }
    }
    for constant in ["'x' || ''", "LOWER('X')", "UPPER('x')", "NULL || 'x'"] {
        for comparison in ["=", "<>", "<", ">="] {
            let planned =
                format!("SELECT name FROM names WHERE name {comparison} {constant} ORDER BY name");
            let for_each_row = format!(
                "SELECT name FROM names WHERE name || '' {comparison} {constant} ORDER BY name"
            );
            assert_eq!(
                format!("{:?}", conn.query(&planned)),
                format!("{:?}", conn.query(&for_each_row)),
                "{planned}"
            );
        }
    }
}

#[test]
fn a_computed_text_compares_under_the_collation_its_expression_names() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    assert_eq!(
        conn.query(
            "SELECT name FROM names WHERE name = CAST('x' COLLATE NOCASE AS TEXT) ORDER BY name"
        )
        .unwrap()
        .rows,
        texts(&["X", "x"])
    );
}

#[test]
fn a_cast_text_of_new_compares_under_the_collation_of_its_column() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT COLLATE NOCASE)",
        "CREATE TRIGGER bump AFTER INSERT ON items FOR EACH ROW BEGIN \
         UPDATE names SET n = n + 1 WHERE CAST(new.label AS TEXT) = name; END",
        "INSERT INTO items VALUES (1, 'X')",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_eq!(
        conn.query("SELECT name FROM names WHERE n = 1 ORDER BY name")
            .unwrap()
            .rows,
        texts(&["X", "x"])
    );
}
