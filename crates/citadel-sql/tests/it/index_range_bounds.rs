//! An index range reads the entries whose keys lie within its bounds, whatever the index
//! holds before them.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{Connection, Value};

fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"index-range-bounds")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// Creates `readings` with an index on `level` and stores `levels` under the ids 0, 1, ..;
/// a `None` is stored as NULL.
fn readings(conn: &Connection<'_>, index: &str, levels: &[Option<f64>]) {
    conn.execute("CREATE TABLE readings (id INTEGER PRIMARY KEY, level REAL, note TEXT)")
        .unwrap();
    conn.execute(index).unwrap();
    for (id, level) in levels.iter().enumerate() {
        let row = [
            Value::Integer(id as i64),
            level.map_or(Value::Null, Value::Real),
        ];
        conn.execute_params("INSERT INTO readings VALUES ($1, $2, 'read')", &row)
            .unwrap();
    }
}

/// The ids of the rows `condition` selects, read from the table's rows.
fn ids(conn: &Connection<'_>, condition: &str) -> Vec<i64> {
    let sql = format!("SELECT id, note FROM readings WHERE {condition}");
    let mut ids: Vec<i64> = conn
        .query(&sql)
        .unwrap()
        .rows
        .iter()
        .map(|row| match row[0] {
            Value::Integer(id) => id,
            ref other => panic!("{sql}: {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// The levels `condition` selects, read from the index alone.
fn levels(conn: &Connection<'_>, condition: &str) -> Vec<Value> {
    let sql = format!("SELECT level FROM readings WHERE {condition}");
    let rows = conn.query(&sql).unwrap().rows;
    rows.into_iter().map(|mut row| row.remove(0)).collect()
}

/// The numbers among `levels`, in order.
fn numbers(levels: Vec<Value>) -> Vec<f64> {
    let mut numbers: Vec<f64> = levels
        .into_iter()
        .filter_map(|level| match level {
            Value::Real(real) if !real.is_nan() => Some(real),
            _ => None,
        })
        .collect();
    numbers.sort_by(f64::total_cmp);
    numbers
}

#[test]
fn an_index_range_finds_the_numbers_under_its_bound_past_a_nan() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    // Arithmetic gives the NaN with the sign bit set, whose key sorts before every number.
    let stored = [Some(-1.5), Some(0.5), Some(2.5), Some(-f64::NAN)];
    const NAN_ROW: i64 = 3;
    for index in [
        "CREATE INDEX readings_level ON readings (level)",
        "CREATE UNIQUE INDEX readings_level ON readings (level)",
    ] {
        readings(&conn, index, &stored);
        for (condition, found, under) in [
            ("level < 1.0", [0, 1], [-1.5, 0.5]),
            ("level <= 0.5", [0, 1], [-1.5, 0.5]),
            ("level < 3.0 AND level > -1.5", [1, 2], [0.5, 2.5]),
        ] {
            // Whether the NaN itself passes a bound is another question than this one.
            let mut numbered = ids(&conn, condition);
            numbered.retain(|&id| id != NAN_ROW);
            assert_eq!(numbered, found, "{index}: {condition}");
            assert_eq!(
                numbers(levels(&conn, condition)),
                under,
                "{index}: {condition}"
            );
        }
        conn.execute("DROP TABLE readings").unwrap();
    }
}

#[test]
fn an_index_range_with_an_upper_bound_gives_no_row_whose_column_is_null() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    readings(
        &conn,
        "CREATE INDEX readings_level ON readings (level)",
        &[Some(1.0), None, Some(2.0), None, Some(3.0)],
    );
    let reals =
        |values: &[f64]| -> Vec<Value> { values.iter().copied().map(Value::Real).collect() };
    for (condition, found, under) in [
        ("level < 3.0", vec![0, 2], reals(&[1.0, 2.0])),
        ("level <= 3.0", vec![0, 2, 4], reals(&[1.0, 2.0, 3.0])),
        ("level < 3.0 AND level >= 2.0", vec![2], reals(&[2.0])),
        ("level > 1.0", vec![2, 4], reals(&[2.0, 3.0])),
    ] {
        assert_eq!(ids(&conn, condition), found, "{condition}");
        let mut read = levels(&conn, condition);
        read.sort();
        assert_eq!(read, under, "{condition}");
        assert_eq!(
            conn.query(&format!("SELECT COUNT(*) FROM readings WHERE {condition}"))
                .unwrap()
                .rows,
            vec![vec![Value::Integer(found.len() as i64)]],
            "{condition}"
        );
    }
}
