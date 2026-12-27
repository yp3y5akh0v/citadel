//! Row access must preserve short-circuit evaluation in WHERE.

use citadel_sql::{Connection, SqlError};

use crate::answers::{database, shown};

fn division_by_zero(conn: &Connection<'_>, sql: &str) {
    assert!(
        matches!(conn.query(sql), Err(SqlError::DivisionByZero)),
        "{sql}"
    );
}

#[test]
fn a_key_does_not_hide_an_earlier_error_or_skip_an_unknown_result() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for statement in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, code INTEGER, name TEXT, d INTEGER)",
        "INSERT INTO items VALUES (1, 1, 'red', 1), (2, 2, 'blue', 0), (3, NULL, NULL, 0)",
        "CREATE INDEX by_code ON items(code)",
        "CREATE INDEX by_name ON items(LOWER(name))",
    ] {
        conn.execute(statement).unwrap();
    }
    for key in ["id = 1", "id < 2", "id BETWEEN 1 AND 1"] {
        let sql = format!("SELECT id FROM items WHERE {key} AND 4 / d > 0");
        assert_eq!(shown(&conn, &sql), ["1"], "{sql}");
        division_by_zero(
            &conn,
            &format!("SELECT id FROM items WHERE 4 / d > 0 AND {key}"),
        );
    }
    for key in [
        "code = 1",
        "code < 2",
        "code BETWEEN 1 AND 1",
        "LOWER(name) = 'red'",
    ] {
        for condition in [
            format!("{key} AND 4 / d > 0"),
            format!("4 / d > 0 AND {key}"),
        ] {
            division_by_zero(&conn, &format!("SELECT id FROM items WHERE {condition}"));
        }
    }
}

#[test]
fn a_partial_index_must_not_hide_errors_on_rows_it_omits() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for statement in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, code INTEGER NOT NULL, live INTEGER, d INTEGER)",
        "INSERT INTO items VALUES (1, 7, 1, 4), (2, 7, 0, 0)",
        "CREATE INDEX active_codes ON items(code) WHERE live = 1",
    ] {
        conn.execute(statement).unwrap();
    }
    division_by_zero(
        &conn,
        "SELECT id FROM items WHERE code = 7 AND 4 / d > 0 AND live = 1",
    );
    let guarded = "SELECT id FROM items WHERE code = 7 AND live = 1 AND 4 / d > 0";
    assert_eq!(shown(&conn, guarded), ["1"]);
}

#[test]
fn a_constant_like_pattern_still_requires_a_text_operand() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO items VALUES (1)").unwrap();
    for condition in ["id LIKE '1%'", "id LIKE '1%' AND id = 2"] {
        let sql = format!("SELECT id FROM items WHERE {condition}");
        assert!(
            matches!(conn.query(&sql), Err(SqlError::TypeMismatch { .. })),
            "{sql}"
        );
    }
    assert!(conn
        .query("SELECT id FROM items WHERE id = 2 AND id LIKE '1%'")
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn a_disjunction_after_a_nullable_key_must_still_report_errors() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x INTEGER, d INTEGER, label TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1,1,2,'a'),(2,NULL,0,'b')")
        .unwrap();
    conn.execute("CREATE INDEX by_x ON t(x)").unwrap();
    for tail in [
        "d > 1 OR 2 / d > 0",
        "label <> 'b' OR 2 / d > 0",
        "d IS NULL OR 2 / d > 0",
    ] {
        let sql = format!("SELECT id FROM t WHERE x = 1 AND ({tail})");
        division_by_zero(&conn, &sql);
    }
}
