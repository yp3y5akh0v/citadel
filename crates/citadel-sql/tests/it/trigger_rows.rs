//! A trigger body reads OLD and NEW from the row that fired it.

use citadel::DatabaseBuilder;
use citadel_sql::{Connection, Value};

fn database() -> citadel::Database {
    DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// `items` fires the triggers. `other` has columns of the same names, holding other values,
/// and `extra`, which `items` lacks.
fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, v INTEGER, label TEXT COLLATE NOCASE)",
        "CREATE TABLE other (id INTEGER PRIMARY KEY, v INTEGER, label TEXT, extra INTEGER)",
        "CREATE TABLE audit (id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO other VALUES (1, 100, 'x', 5), (2, 200, 'y', 6)",
    ] {
        conn.execute(sql).unwrap();
    }
}

fn ints(rows: &[&[i64]]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|row| row.iter().map(|&value| Value::Integer(value)).collect())
        .collect()
}

fn rows(conn: &Connection<'_>, sql: &str) -> Vec<Vec<Value>> {
    conn.query(sql).unwrap().rows
}

/// What `table` holds once `statements` ran in a database where `body` fires on `event`.
fn after(event: &str, body: &str, statements: &[&str], table: &str) -> Vec<Vec<Value>> {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    conn.execute(&format!(
        "CREATE TRIGGER fired AFTER {event} ON items FOR EACH ROW BEGIN {body}; END"
    ))
    .unwrap();
    for sql in statements {
        conn.execute(sql).unwrap();
    }
    rows(&conn, &format!("SELECT id, v FROM {table} ORDER BY id"))
}

/// What `audit` holds once `body` ran for the insert of item (7, 55, 'X').
fn audit_after_insert(body: &str) -> Vec<Vec<Value>> {
    after(
        "INSERT",
        body,
        &["INSERT INTO items VALUES (7, 55, 'X')"],
        "audit",
    )
}

#[test]
fn a_select_list_reads_new_beside_a_column_of_the_same_name() {
    for (body, audit) in [
        (
            "INSERT INTO audit SELECT other.id, new.v FROM other",
            ints(&[&[1, 55], &[2, 55]]),
        ),
        (
            "INSERT INTO audit SELECT new.id, new.v FROM other WHERE other.id = 1",
            ints(&[&[7, 55]]),
        ),
        (
            "INSERT INTO audit SELECT new.id + other.id, new.v FROM other",
            ints(&[&[8, 55], &[9, 55]]),
        ),
    ] {
        assert_eq!(audit_after_insert(body), audit, "{body}");
    }
}

#[test]
fn an_aggregate_reads_new_beside_a_column_of_the_same_name() {
    for (body, audit) in [
        (
            "INSERT INTO audit SELECT 1, SUM(new.v) FROM other",
            ints(&[&[1, 110]]),
        ),
        (
            "INSERT INTO audit SELECT 1, MAX(new.v) FROM other",
            ints(&[&[1, 55]]),
        ),
    ] {
        assert_eq!(audit_after_insert(body), audit, "{body}");
    }
}

#[test]
fn a_condition_on_new_is_not_a_condition_on_the_table() {
    // NEW.v is 55 and then 100; NEW.id is 7 and then 8. `other` holds v 100 and id 1.
    let first = "INSERT INTO items VALUES (7, 55, 'X')";
    let second = "INSERT INTO items VALUES (8, 100, 'Z')";
    for (body, statements, other) in [
        (
            "UPDATE other SET v = 0 WHERE new.v = 100",
            &[first][..],
            ints(&[&[1, 100], &[2, 200]]),
        ),
        (
            "UPDATE other SET v = 0 WHERE new.v = 100",
            &[first, second][..],
            ints(&[&[1, 0], &[2, 0]]),
        ),
        (
            "DELETE FROM other WHERE new.id = 1",
            &[first][..],
            ints(&[&[1, 100], &[2, 200]]),
        ),
        (
            "DELETE FROM other WHERE new.id = 8",
            &[first, second][..],
            ints(&[]),
        ),
    ] {
        assert_eq!(after("INSERT", body, statements, "other"), other, "{body}");
    }
}

#[test]
fn old_and_new_are_the_rows_before_and_after_the_change() {
    let insert = "INSERT INTO items VALUES (7, 55, 'X')";
    for (event, body, change, audit) in [
        (
            "UPDATE",
            "INSERT INTO audit SELECT other.id, old.v FROM other WHERE other.id = 1",
            "UPDATE items SET v = 9 WHERE id = 7",
            ints(&[&[1, 55]]),
        ),
        (
            "UPDATE",
            "INSERT INTO audit SELECT other.id, new.v FROM other WHERE other.id = 1",
            "UPDATE items SET v = 9 WHERE id = 7",
            ints(&[&[1, 9]]),
        ),
        (
            "DELETE",
            "INSERT INTO audit SELECT other.id, old.v FROM other WHERE other.id = 2",
            "DELETE FROM items WHERE id = 7",
            ints(&[&[2, 55]]),
        ),
    ] {
        assert_eq!(
            after(event, body, &[insert, change], "audit"),
            audit,
            "{event}: {body}"
        );
    }
}

#[test]
fn a_source_named_new_is_the_source_in_every_expression() {
    assert_eq!(
        audit_after_insert("INSERT INTO audit SELECT new.id, new.v + 0 FROM other new"),
        ints(&[&[1, 100], &[2, 200]])
    );
}

#[test]
fn a_body_statement_returns_its_own_old_and_new() {
    // Only the updated row of `other` has `extra`; the row that fired the trigger does not.
    assert_eq!(
        after(
            "INSERT",
            "UPDATE other SET v = v + 1 WHERE other.id = 1 RETURNING old.extra, new.v",
            &["INSERT INTO items VALUES (7, 55, 'X')"],
            "other",
        ),
        ints(&[&[1, 101], &[2, 200]])
    );
}

#[test]
fn a_nested_trigger_reads_the_row_that_fired_it() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "CREATE TRIGGER outer_fired AFTER INSERT ON items FOR EACH ROW BEGIN \
         UPDATE other SET v = new.v WHERE other.id = 1; END",
        // OLD.v of `other` is 100; `items` holds v 55 for the row the outer trigger saw.
        "CREATE TRIGGER inner_fired AFTER UPDATE ON other FOR EACH ROW BEGIN \
         INSERT INTO audit SELECT items.id, old.v FROM items; END",
        "INSERT INTO items VALUES (7, 55, 'X')",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_eq!(
        rows(&conn, "SELECT id, v FROM audit ORDER BY id"),
        ints(&[&[7, 100]])
    );
    assert_eq!(
        rows(&conn, "SELECT id, v FROM other ORDER BY id"),
        ints(&[&[1, 55], &[2, 200]])
    );
}

#[test]
fn new_compares_with_the_collation_of_its_own_column() {
    // NEW.label is 'X' of a NOCASE column; `other` holds 'x' in a binary one.
    assert_eq!(
        audit_after_insert(
            "INSERT INTO audit SELECT other.id, 1 FROM other WHERE new.label = other.label"
        ),
        ints(&[&[1, 1]])
    );
    assert_eq!(
        audit_after_insert(
            "INSERT INTO audit SELECT other.id, 1 FROM other WHERE other.label = new.label"
        ),
        ints(&[])
    );
}
