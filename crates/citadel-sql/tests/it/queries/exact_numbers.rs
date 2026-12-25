//! Integers and reals compare and sort by their exact values, also where no real holds the
//! integer, and a NaN has a place in their order.

use citadel::Database;
use citadel_sql::{Connection, Value};

use crate::answers::{database, shown, INTERPRETED};

/// 2^53. No real holds the integer after it.
const LARGE: i64 = 1 << 53;

/// Integers and reals in their order, an integer before the real it equals.
const ORDERED: [Value; 13] = [
    Value::Real(-9_223_372_036_854_775_808.0),
    Value::Integer(-i64::MAX),
    Value::Real(0.5),
    Value::Integer(1),
    Value::Real(1.0),
    Value::Integer(LARGE - 1),
    Value::Integer(LARGE),
    Value::Real(LARGE as f64),
    Value::Integer(LARGE + 1),
    Value::Integer(LARGE + 2),
    Value::Real((LARGE + 2) as f64),
    Value::Integer(i64::MAX),
    Value::Real(9_223_372_036_854_775_808.0),
];

/// The table that holds a number of its type.
fn table_of(number: &Value) -> &'static str {
    match number {
        Value::Integer(_) => "integers",
        _ => "reals",
    }
}

/// A database with the numbers of `ORDERED`, inserted from the greatest to the least.
fn numbers() -> Database {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE integers (i INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE reals (r REAL PRIMARY KEY)")
        .unwrap();
    for number in ORDERED.iter().rev() {
        let insert = format!("INSERT INTO {} VALUES ($1)", table_of(number));
        conn.execute_params(&insert, std::slice::from_ref(number))
            .unwrap();
    }
    drop(conn);
    db
}

#[test]
fn integers_and_reals_sort_together_by_their_exact_values() {
    let db = numbers();
    let conn = Connection::open(&db).unwrap();
    let expected: Vec<_> = ORDERED
        .into_iter()
        .map(|number| vec![Value::Text(table_of(&number).into()), number])
        .collect();
    let union = "SELECT 'integers' AS source, i AS number FROM integers \
                 UNION ALL SELECT 'reals', r FROM reals";
    for sql in [
        format!("{union} ORDER BY number, source"),
        format!("{INTERPRETED}{union} ORDER BY number, source"),
        format!("SELECT source, number FROM ({union}) AS numbers ORDER BY number, source"),
    ] {
        assert_eq!(conn.query(&sql).unwrap().rows, expected, "{sql}");
    }
}

#[test]
fn an_integer_equals_the_real_of_its_exact_value_alone() {
    let db = numbers();
    let conn = Connection::open(&db).unwrap();
    let expected = [1, LARGE, LARGE + 2].map(|integer| vec![Value::Integer(integer)]);
    for query in [
        "SELECT i FROM integers JOIN reals ON i = r ORDER BY i",
        "SELECT i FROM reals JOIN integers ON r = i ORDER BY i",
        "SELECT i FROM integers WHERE i IN (SELECT r FROM reals) ORDER BY i",
        "SELECT i FROM integers WHERE EXISTS (SELECT 1 FROM reals WHERE r = i) ORDER BY i",
        "SELECT i FROM integers WHERE i IN (1.0, 9007199254740992.0, 9007199254740994.0) \
         ORDER BY i",
        "SELECT i FROM integers INTERSECT SELECT r FROM reals ORDER BY 1",
    ] {
        for prefix in ["", INTERPRETED] {
            let sql = format!("{prefix}{query}");
            assert_eq!(conn.query(&sql).unwrap().rows, expected, "{sql}");
        }
    }
    let distinct = "SELECT COUNT(*) FROM (SELECT i FROM integers UNION SELECT r FROM reals) AS n";
    assert_eq!(
        conn.query(distinct).unwrap().rows,
        [[Value::Integer(ORDERED.len() as i64 - 3)]]
    );
}

#[test]
fn a_nan_equals_no_number_and_not_itself() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE readings (id INTEGER PRIMARY KEY, level REAL)")
        .unwrap();
    conn.execute("INSERT INTO readings VALUES (1, 1.5), (2, CAST('nan' AS REAL))")
        .unwrap();
    for (condition, ids) in [
        ("level = CAST('nan' AS REAL)", &[][..]),
        ("level <> CAST('nan' AS REAL)", &["1", "2"]),
        ("level IN (CAST('nan' AS REAL))", &[]),
        ("level NOT IN (CAST('nan' AS REAL))", &["1", "2"]),
        ("level = level", &["1"]),
        ("level <> level", &["2"]),
    ] {
        for prefix in ["", INTERPRETED] {
            let sql = format!("{prefix}SELECT id FROM readings WHERE {condition} ORDER BY id");
            assert_eq!(shown(&conn, &sql), ids, "{sql}");
        }
    }
}

#[test]
fn a_nan_sorts_beyond_the_infinity_of_its_sign() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE readings (id INTEGER PRIMARY KEY, level REAL)")
        .unwrap();
    // The multiples of one number modulo a prime come in no order and only once.
    let mut levels: Vec<f64> = (1..2_000)
        .map(|id| match id % 10 {
            0 => f64::NAN,
            5 => -f64::NAN,
            _ => f64::from(id * 7_919 % 2_003),
        })
        .collect();
    levels.extend([f64::INFINITY, f64::NEG_INFINITY]);
    let insert = conn
        .prepare("INSERT INTO readings VALUES ($1, $2)")
        .unwrap();
    for (id, &level) in (0..).zip(&levels) {
        insert
            .execute(&[Value::Integer(id), Value::Real(level)])
            .unwrap();
    }
    let read = |sql: &str| -> Vec<u64> {
        let rows = conn.query(sql).unwrap().rows;
        rows.iter()
            .map(|row| match row[0] {
                Value::Real(level) => level.to_bits(),
                ref other => panic!("{sql}: {other:?}"),
            })
            .collect()
    };
    levels.sort_by(f64::total_cmp);
    let ascending: Vec<u64> = levels.iter().map(|level| level.to_bits()).collect();
    let descending: Vec<u64> = ascending.iter().rev().copied().collect();
    for index in ["", "CREATE INDEX by_level ON readings (level)"] {
        if !index.is_empty() {
            conn.execute(index).unwrap();
        }
        for (order, expected) in [("level", &ascending), ("level DESC", &descending)] {
            for limit in [300, levels.len()] {
                let sql = format!("SELECT level FROM readings ORDER BY {order} LIMIT {limit}");
                assert_eq!(read(&sql), expected[..limit], "{index}: {sql}");
            }
        }
    }
}
