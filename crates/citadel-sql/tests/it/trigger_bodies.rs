//! A trigger fires from the SQL it has now: its own condition and its own body, however
//! often the triggers before it and beside it have fired.

use citadel::DatabaseBuilder;
use citadel_sql::{Connection, Value};

fn database() -> citadel::Database {
    DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// `CREATE TRIGGER keep`, which writes `row` into `log` for each inserted item that
/// `condition` lets through.
fn keep(condition: &str, row: &str) -> String {
    format!(
        "CREATE TRIGGER keep AFTER INSERT ON items FOR EACH ROW {condition} BEGIN \
         INSERT INTO log VALUES ({row}); END"
    )
}

/// `keep` copies each inserted item into `log`, and has fired once.
fn setup(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, v INTEGER)",
        "CREATE TABLE log (id INTEGER PRIMARY KEY, v INTEGER)",
        keep("", "new.id, new.v").as_str(),
        "INSERT INTO items VALUES (1, 10)",
    ] {
        conn.execute(sql).unwrap();
    }
}

fn log(conn: &Connection<'_>) -> Vec<Vec<Value>> {
    conn.query("SELECT id, v FROM log ORDER BY id")
        .unwrap()
        .rows
}

fn ints(rows: &[&[i64]]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|row| row.iter().map(|&value| Value::Integer(value)).collect())
        .collect()
}

#[test]
fn a_trigger_created_again_under_its_name_fires_its_new_body() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "DROP TRIGGER keep",
        keep("", "new.id, new.v * 2").as_str(),
        "INSERT INTO items VALUES (2, 10)",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_eq!(log(&conn), ints(&[&[1, 10], &[2, 20]]));
}

#[test]
fn a_trigger_created_again_under_its_name_fires_by_its_new_condition() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "DROP TRIGGER keep",
        keep("WHEN new.v > 10", "new.id, new.v").as_str(),
        "INSERT INTO items VALUES (2, 10)",
        "DROP TRIGGER keep",
        keep("WHEN new.v <= 10", "new.id, new.v").as_str(),
        "INSERT INTO items VALUES (3, 10)",
        "INSERT INTO items VALUES (4, 11)",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_eq!(log(&conn), ints(&[&[1, 10], &[3, 10]]));
}

#[test]
fn a_trigger_whose_replacement_was_rolled_back_fires_its_first_body() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "BEGIN",
        "DROP TRIGGER keep",
        keep("", "new.id, new.v * 2").as_str(),
        "INSERT INTO items VALUES (2, 10)",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_eq!(log(&conn), ints(&[&[1, 10], &[2, 20]]));
    conn.execute("ROLLBACK").unwrap();
    conn.execute("INSERT INTO items VALUES (3, 10)").unwrap();
    assert_eq!(log(&conn), ints(&[&[1, 10], &[3, 10]]));
}

#[test]
fn the_triggers_of_one_table_each_fire_their_own_body_by_their_own_condition() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        "CREATE TRIGGER low AFTER INSERT ON items FOR EACH ROW WHEN new.v < 10 BEGIN \
         INSERT INTO log VALUES (new.id + 100, 1); END",
        "CREATE TRIGGER high AFTER INSERT ON items FOR EACH ROW WHEN new.v >= 10 BEGIN \
         INSERT INTO log VALUES (new.id + 200, 2); END",
        "INSERT INTO items VALUES (2, 5)",
        "INSERT INTO items VALUES (3, 15)",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_eq!(
        log(&conn),
        ints(&[&[1, 10], &[2, 5], &[3, 15], &[102, 1], &[203, 2]])
    );
}

#[test]
fn a_statement_trigger_reads_a_dotted_source_by_its_last_part_at_every_firing() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    for sql in [
        // `names` has a table_name column too, and no row of it names `items`.
        "CREATE TABLE names (id INTEGER PRIMARY KEY, table_name TEXT)",
        "INSERT INTO names VALUES (1, 'other')",
        "CREATE TRIGGER counted AFTER INSERT ON items FOR EACH STATEMENT BEGIN \
         INSERT INTO log SELECT (SELECT MAX(id) FROM items) + 100, \
         (SELECT COUNT(*) FROM names WHERE tables.table_name = 'items') \
         FROM information_schema.tables WHERE table_name = 'items'; END",
        "INSERT INTO items VALUES (2, 20)",
        "INSERT INTO items VALUES (3, 30)",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_eq!(
        log(&conn),
        ints(&[&[1, 10], &[2, 20], &[3, 30], &[102, 1], &[103, 1]])
    );
}
