//! The least and the greatest value of a key's first column are read from the ends of the
//! rows a statement names, in key order, and not folded from all of them.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, Value};

/// `items`: ids 0 to 1023, each in the group `id % 3` under an index. `names`: the texts
/// `key-00` to `key-99` as keys. `pairs`: `a` from 0 to 9 by `b` from 0 to 9. `nothing`: no
/// row.
fn database() -> citadel::Database {
    let db = DatabaseBuilder::new("")
        .passphrase(b"key-end-test")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL)",
        "CREATE INDEX items_grp ON items (grp)",
        "CREATE TABLE names (name TEXT PRIMARY KEY, n INTEGER NOT NULL)",
        "CREATE TABLE pairs (a INTEGER, b INTEGER, PRIMARY KEY (a, b))",
        "CREATE TABLE nothing (id INTEGER PRIMARY KEY)",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    for id in 0..1_024 {
        conn.execute(&format!("INSERT INTO items VALUES ({id}, {})", id % 3))
            .unwrap();
    }
    for n in 0..100 {
        let (a, b) = (n / 10, n % 10);
        conn.execute(&format!("INSERT INTO names VALUES ('key-{n:02}', {n})"))
            .unwrap();
        conn.execute(&format!("INSERT INTO pairs VALUES ({a}, {b})"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    drop(conn);
    db
}

/// A statement, the one row it answers and the rows it reads.
type Read = (&'static str, Vec<Value>, u64);

/// Asserts each statement answers its row and reads its count of rows, outside a
/// transaction, in a read-only one and in a writing one.
fn assert_reads(db: &citadel::Database, statements: &[Read]) {
    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        for (sql, expected, scanned) in statements {
            let conn = Connection::open(db).unwrap();
            if let Some(begin) = begin {
                conn.execute(begin).unwrap();
            }
            let measurement = db.measure_scans();
            let rows = conn.query(sql).unwrap().rows;
            assert_eq!(rows, std::slice::from_ref(expected), "{sql}, {begin:?}");
            assert_eq!(measurement.rows_scanned(), *scanned, "{sql}, {begin:?}");
            drop(measurement);
            if begin.is_some() {
                conn.execute("ROLLBACK").unwrap();
            }
        }
    }
}

fn text(text: &str) -> Value {
    Value::Text(text.into())
}

#[test]
fn the_least_and_the_greatest_key_are_read_from_the_ends_of_a_table() {
    let int = Value::Integer;
    assert_reads(
        &database(),
        &[
            ("SELECT MIN(id) FROM items", vec![int(0)], 1),
            ("SELECT MAX(id) FROM items", vec![int(1_023)], 1),
            (
                "SELECT MAX(id), MIN(id), MAX(id) AS last FROM items",
                vec![int(1_023), int(0), int(1_023)],
                2,
            ),
            (
                "SELECT MIN(name), MAX(name) FROM names",
                vec![text("key-00"), text("key-99")],
                2,
            ),
            ("SELECT MIN(a), MAX(a) FROM pairs", vec![int(0), int(9)], 2),
            (
                "SELECT MIN(id), MAX(id) FROM nothing",
                vec![Value::Null, Value::Null],
                0,
            ),
        ],
    );
}

#[test]
fn the_ends_of_the_rows_a_condition_names_are_read_in_key_order() {
    let int = Value::Integer;
    assert_reads(
        &database(),
        &[
            // A key range that holds the whole condition answers with its first or last row.
            (
                "SELECT MAX(id) FROM items WHERE id < 500",
                vec![int(499)],
                1,
            ),
            (
                "SELECT MIN(id) FROM items WHERE id > 100 AND id <= 200",
                vec![int(101)],
                1,
            ),
            (
                "SELECT MIN(id), MAX(id) FROM items WHERE id >= 10 AND id < 20",
                vec![int(10), int(19)],
                2,
            ),
            // The rest of a condition is tested on each row until one passes.
            (
                "SELECT MAX(id) FROM items WHERE id % 2 = 0",
                vec![int(1_022)],
                2,
            ),
            // Seek within the group's implicit primary-key suffix.
            (
                "SELECT MIN(id) FROM items WHERE id > 100 AND grp = 0",
                vec![int(102)],
                1,
            ),
            // Only the first or last entry of the group is needed.
            (
                "SELECT MAX(id) FROM items WHERE grp = 1",
                vec![int(1_021)],
                1,
            ),
            ("SELECT MIN(id) FROM items WHERE grp = 2", vec![int(2)], 1),
            // Under one value of a key's first column its rows come in the order of the
            // second.
            ("SELECT MAX(b) FROM pairs WHERE a = 3", vec![int(9)], 1),
            (
                "SELECT MIN(b), MAX(b), MIN(a) FROM pairs WHERE a = 4",
                vec![int(0), int(9), int(4)],
                2,
            ),
            // A bound on the second column starts the read at the first row it lets in; any
            // other condition is tested on each row until one passes.
            (
                "SELECT MIN(b) FROM pairs WHERE a = 4 AND b > 6",
                vec![int(7)],
                1,
            ),
            (
                "SELECT MIN(b) FROM pairs WHERE a = 4 AND b * 1 > 6",
                vec![int(7)],
                8,
            ),
            // No row passes on the way from one end, so the other is not read.
            (
                "SELECT MIN(id), MAX(id) FROM items WHERE id % 2 = 5",
                vec![Value::Null, Value::Null],
                1_024,
            ),
            // Nothing lies in a range to read.
            (
                "SELECT MIN(id) FROM items WHERE id > 5000",
                vec![Value::Null],
                0,
            ),
            (
                "SELECT MAX(id) FROM items WHERE id < 0",
                vec![Value::Null],
                0,
            ),
        ],
    );
}

#[test]
fn an_aggregate_no_end_of_the_key_answers_folds_the_rows_it_did_before() {
    let int = Value::Integer;
    assert_reads(
        &database(),
        &[
            // Another aggregate beside them needs every row.
            (
                "SELECT MIN(id), COUNT(*) FROM items",
                vec![int(0), int(1_024)],
                1_024,
            ),
            (
                "SELECT MAX(id), SUM(grp) FROM items",
                vec![int(1_023), int(1_023)],
                1_024,
            ),
            // A column outside the key comes in no order, and a key's second column in none
            // across the values of its first.
            ("SELECT MAX(grp) FROM items", vec![int(2)], 1_024),
            (
                "SELECT MIN(b), MAX(b) FROM pairs",
                vec![int(0), int(9)],
                100,
            ),
            // An index names the rows of several groups group by group, not in key order:
            // the last of them is not the greatest. Too many to fetch one by one, they are
            // found by a read of the table after 52 entries of the index.
            (
                "SELECT MAX(id) FROM items WHERE grp <= 1",
                vec![int(1_023)],
                1_076,
            ),
        ],
    );
}

/// An index names its rows in key order once the columns before the key's in its entries
/// are held to one value each: all of a unique index's, or those ahead of a key column.
#[test]
fn the_ends_of_the_rows_an_index_names_in_key_order_are_the_ends_of_the_key() {
    let db = DatabaseBuilder::new("")
        .passphrase(b"key-end-test")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE codes (id INTEGER PRIMARY KEY, code INTEGER NOT NULL)",
        "CREATE UNIQUE INDEX codes_code ON codes (code)",
        "CREATE TABLE cells (a INTEGER, b INTEGER, x INTEGER NOT NULL, PRIMARY KEY (a, b))",
        "CREATE INDEX cells_x_a ON cells (x, a)",
    ] {
        conn.execute(sql).unwrap();
    }
    // The code of id `n` is `100 - n`; the cell `(a, b)` has the `x` of `(a + b) % 2`.
    for n in 0..20 {
        conn.execute(&format!("INSERT INTO codes VALUES ({n}, {})", 100 - n))
            .unwrap();
        let (a, b) = (n / 4, n % 4);
        conn.execute(&format!(
            "INSERT INTO cells VALUES ({a}, {b}, {})",
            (a + b) % 2
        ))
        .unwrap();
    }
    let int = Value::Integer;
    for (sql, expected) in [
        (
            "SELECT MIN(id), MAX(id) FROM codes WHERE code = 93",
            vec![int(7), int(7)],
        ),
        (
            "SELECT MIN(id), MAX(id) FROM codes WHERE code = 7",
            vec![Value::Null, Value::Null],
        ),
        // The cells of `x = 1` run from (0, 1) to (4, 3).
        (
            "SELECT MIN(a), MAX(a) FROM cells WHERE x = 1",
            vec![int(0), int(4)],
        ),
    ] {
        for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
            if let Some(begin) = begin {
                conn.execute(begin).unwrap();
            }
            let rows = conn.query(sql).unwrap().rows;
            assert_eq!(rows, std::slice::from_ref(&expected), "{sql}, {begin:?}");
            if begin.is_some() {
                conn.execute("ROLLBACK").unwrap();
            }
        }
    }
}

#[test]
fn a_real_key_answers_as_its_fold_does_whatever_its_ends_hold() {
    let db = DatabaseBuilder::new("")
        .passphrase(b"key-end-test")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE levels (level REAL PRIMARY KEY)")
        .unwrap();
    // Arithmetic gives the NaN with the sign bit set, whose key sorts first. A NaN
    // compares equal to every number, so a fold keeps the one it meets first.
    for level in [0.5, 2.5, -f64::NAN] {
        conn.execute_params("INSERT INTO levels VALUES ($1)", &[Value::Real(level)])
            .unwrap();
    }
    let first_bits = |sql: &str| match conn.query(sql).unwrap().rows[0][0] {
        Value::Real(level) => level.to_bits(),
        ref other => panic!("{sql}: {other:?}"),
    };
    for aggregate in ["MIN(level)", "MAX(level)"] {
        assert_eq!(
            first_bits(&format!("SELECT {aggregate} FROM levels")),
            first_bits(&format!("SELECT {aggregate}, COUNT(*) FROM levels")),
            "{aggregate}"
        );
    }
}
