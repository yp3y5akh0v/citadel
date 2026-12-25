//! The least and the greatest value of a column are read from the ends of the rows that a key
//! or an index gives in its order, and not folded from all of them.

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
            // A column outside the keys comes in no order, and a key's second column in none
            // across the values of its first.
            ("SELECT MAX(n) FROM names", vec![int(99)], 100),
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

/// `readings`: 900 of 30 sensors, `at` from 0 to 899 in no order. Every tenth `at` has a level,
/// a half more, and none has a note. `marks`: 0 to 99, those below 50 in an index.
fn indexed_database() -> citadel::Database {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE readings (id INTEGER PRIMARY KEY, sensor INTEGER NOT NULL, \
         at INTEGER NOT NULL, level REAL, note TEXT, code TEXT COLLATE NOCASE NOT NULL)",
        "CREATE INDEX readings_at ON readings (at)",
        "CREATE INDEX readings_sensor ON readings (sensor, at)",
        "CREATE UNIQUE INDEX readings_level ON readings (level)",
        "CREATE INDEX readings_note ON readings (note)",
        "CREATE INDEX readings_sensor_note ON readings (sensor, note)",
        "CREATE INDEX readings_code ON readings (code)",
        "CREATE TABLE marks (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)",
        "CREATE INDEX marks_n ON marks (n) WHERE n < 50",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    for id in 0..900 {
        let at = id * 7 % 900;
        let level = if at % 10 == 0 {
            format!("{at}.5")
        } else {
            "NULL".into()
        };
        let row = format!("{id}, {}, {at}, {level}, NULL, 'c{at:03}'", at % 30);
        conn.execute(&format!("INSERT INTO readings VALUES ({row})"))
            .unwrap();
    }
    for n in 0..100 {
        conn.execute(&format!("INSERT INTO marks VALUES ({n}, {n})"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    drop(conn);
    db
}

#[test]
fn the_ends_of_an_index_hold_the_extremes_of_the_columns_it_sorts() {
    let int = Value::Integer;
    assert_reads(
        &indexed_database(),
        &[
            ("SELECT MAX(at) FROM readings", vec![int(899)], 1),
            (
                "SELECT MIN(at), MAX(at) FROM readings",
                vec![int(0), int(899)],
                2,
            ),
            ("SELECT MAX(sensor) FROM readings", vec![int(29)], 1),
            // Each column by its own index, and the key by the table.
            (
                "SELECT MAX(id), MAX(at), MIN(sensor) FROM readings",
                vec![int(899), int(899), int(0)],
                3,
            ),
            // Under one sensor the entries come in the order of `at`.
            (
                "SELECT MIN(at), MAX(at) FROM readings WHERE sensor = 7",
                vec![int(7), int(877)],
                2,
            ),
            (
                "SELECT MIN(at) FROM readings WHERE sensor = 7 AND at > 500",
                vec![int(517)],
                1,
            ),
            // One read meets the least of both.
            (
                "SELECT MIN(sensor), MIN(at) FROM readings WHERE sensor = 7",
                vec![int(7), int(7)],
                1,
            ),
            (
                "SELECT MAX(at) FROM readings WHERE at < 450",
                vec![int(449)],
                1,
            ),
            (
                "SELECT MIN(at), MAX(at) FROM readings WHERE at > 899",
                vec![Value::Null, Value::Null],
                0,
            ),
            // The index holds every row that the condition selects.
            ("SELECT MAX(n) FROM marks WHERE n < 50", vec![int(49)], 1),
        ],
    );
}

#[test]
fn an_extreme_leaves_out_the_entries_that_hold_null() {
    let (int, real) = (Value::Integer, Value::Real);
    assert_reads(
        &indexed_database(),
        &[
            (
                "SELECT MIN(level), MAX(level) FROM readings",
                vec![real(0.5), real(890.5)],
                2,
            ),
            (
                "SELECT MIN(note), MAX(note) FROM readings",
                vec![Value::Null, Value::Null],
                1,
            ),
            // That no row has a note says nothing about the other columns.
            (
                "SELECT MIN(note), MAX(at) FROM readings",
                vec![Value::Null, int(899)],
                1,
            ),
            (
                "SELECT MIN(note), MIN(sensor) FROM readings WHERE sensor = 7",
                vec![Value::Null, int(7)],
                1,
            ),
        ],
    );
}

#[test]
fn keys_that_sort_in_another_order_than_their_values_answer_no_extreme() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE tags (tag TEXT COLLATE NOCASE PRIMARY KEY)",
        "INSERT INTO tags VALUES ('b'), ('A'), ('C')",
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, doc JSON NOT NULL)",
        "CREATE INDEX docs_doc ON docs (doc)",
        "INSERT INTO docs VALUES (1, '10'), (2, '9')",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);
    let json = |document: &str| Value::Json(document.into());
    assert_reads(
        &db,
        &[
            (
                "SELECT MIN(tag), MAX(tag) FROM tags",
                vec![text("A"), text("C")],
                3,
            ),
            (
                "SELECT MIN(doc), MAX(doc) FROM docs",
                vec![json("9"), json("10")],
                2,
            ),
        ],
    );
}

#[test]
fn an_index_that_sorts_the_rows_by_no_such_column_answers_no_extreme() {
    assert_reads(
        &indexed_database(),
        &[
            // Its keys are the folded codes.
            ("SELECT MAX(code) FROM readings", vec![text("c899")], 900),
            // It leads to the rows in the order of their levels.
            (
                "SELECT MAX(at) FROM readings WHERE level > 800",
                vec![Value::Integer(890)],
                10,
            ),
            // It holds some of the rows.
            ("SELECT MAX(n) FROM marks", vec![Value::Integer(99)], 100),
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
    // Arithmetic gives the NaN with the sign bit set, whose key sorts first.
    for level in [0.5, 2.5, -f64::NAN] {
        conn.execute_params("INSERT INTO levels VALUES ($1)", &[Value::Real(level)])
            .unwrap();
    }
    let first_bits = |sql: &str| match conn.query(sql).unwrap().rows[0][0] {
        Value::Real(level) => level.to_bits(),
        ref other => panic!("{sql}: {other:?}"),
    };
    for (aggregate, expected) in [("MIN(level)", -f64::NAN), ("MAX(level)", 2.5)] {
        for others in ["", ", COUNT(*)"] {
            let sql = format!("SELECT {aggregate}{others} FROM levels");
            assert_eq!(first_bits(&sql), expected.to_bits(), "{sql}");
        }
    }
}
