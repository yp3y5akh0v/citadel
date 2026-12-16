//! A date or time key is bounded by a value its comparison converts as by the date or time
//! the value stands for.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{Connection, ExecutionResult, Value};

fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"temporal-key-test")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// `minutes` is keyed by the sixty minutes from 2024-03-01 10:00 and `logged` holds them
/// under an index; `days` is keyed by the days of February 2024 and `hours` by the hours of
/// a day. A row's `marker` is its minute, its day of the month or its hour.
fn tables(conn: &Connection<'_>) {
    for sql in [
        "CREATE TABLE minutes (at TIMESTAMP PRIMARY KEY, marker INTEGER)",
        "CREATE TABLE logged (id INTEGER PRIMARY KEY, at TIMESTAMP, marker INTEGER)",
        "CREATE INDEX logged_at ON logged (at)",
        "CREATE TABLE days (day DATE PRIMARY KEY, marker INTEGER)",
        "CREATE TABLE hours (clock TIME PRIMARY KEY, marker INTEGER)",
    ] {
        conn.execute(sql).unwrap();
    }
    let insert = |row: String| conn.execute(&format!("INSERT INTO {row}")).unwrap();
    for minute in 0..60 {
        let at = format!("'2024-03-01 10:{minute:02}:00'");
        insert(format!("minutes VALUES ({at}, {minute})"));
        insert(format!("logged VALUES ({minute}, {at}, {minute})"));
    }
    for day in 1..=29 {
        insert(format!("days VALUES ('2024-02-{day:02}', {day})"));
    }
    for hour in 0..24 {
        insert(format!("hours VALUES ('{hour:02}:00:00', {hour})"));
    }
}

/// How a read is run: in no transaction or after one of these statements.
const TRANSACTIONS: [Option<&str>; 3] = [None, Some("BEGIN READ ONLY"), Some("BEGIN")];

/// The markers `condition` selects from `table`, in order, and how many rows the read
/// scanned for them. Each read has a connection of its own, so none is answered from a
/// statement's cached result.
fn read(
    db: &Database,
    begin: Option<&str>,
    table: &str,
    condition: &str,
    params: &[Value],
) -> (Vec<i64>, u64) {
    let conn = Connection::open(db).unwrap();
    if let Some(begin) = begin {
        conn.execute(begin).unwrap();
    }
    let sql = format!("SELECT marker FROM {table} WHERE {condition}");
    let measurement = db.measure_scans();
    let rows = conn.query_params(&sql, params).unwrap().rows;
    let scanned = measurement.rows_scanned();
    if begin.is_some() {
        conn.execute("ROLLBACK").unwrap();
    }
    let mut markers: Vec<i64> = rows
        .iter()
        .map(|row| match row[0] {
            Value::Integer(marker) => marker,
            ref other => panic!("{sql}: {other:?}"),
        })
        .collect();
    markers.sort_unstable();
    (markers, scanned)
}

#[test]
fn a_converted_bound_selects_by_key_as_the_date_or_time_it_stands_for() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    tables(&conn);
    // A table, a condition whose bound the comparison converts, the same condition with
    // the bound in the key's type, and the markers both select.
    let cases: [(&str, &str, &str, Vec<i64>); 15] = [
        (
            "minutes",
            "at >= '2024-03-01 10:50:00'",
            "at >= TIMESTAMP '2024-03-01 10:50:00'",
            (50..60).collect(),
        ),
        (
            "minutes",
            "at = '2024-03-01 10:07:00'",
            "at = TIMESTAMP '2024-03-01 10:07:00'",
            vec![7],
        ),
        (
            "minutes",
            "at BETWEEN '2024-03-01 10:10:00' AND '2024-03-01 10:12:00'",
            "at BETWEEN TIMESTAMP '2024-03-01 10:10:00' AND TIMESTAMP '2024-03-01 10:12:00'",
            vec![10, 11, 12],
        ),
        (
            "minutes",
            "'2024-03-01 10:03:00' > at",
            "TIMESTAMP '2024-03-01 10:03:00' > at",
            vec![0, 1, 2],
        ),
        (
            "minutes",
            "at IN ('2024-03-01 10:01:00', '2024-03-01 10:58:00')",
            "at IN (TIMESTAMP '2024-03-01 10:01:00', TIMESTAMP '2024-03-01 10:58:00')",
            vec![1, 58],
        ),
        (
            "minutes",
            "at >= '2024-03-01T10:57:00Z'",
            "at >= TIMESTAMP '2024-03-01 10:57:00'",
            vec![57, 58, 59],
        ),
        (
            "minutes",
            "at >= 1709290200",
            "at >= TIMESTAMP '2024-03-01 10:50:00'",
            (50..60).collect(),
        ),
        (
            "minutes",
            "at < DATE '2024-03-01'",
            "at < TIMESTAMP '2024-03-01 00:00:00'",
            vec![],
        ),
        (
            "logged",
            "at >= '2024-03-01 10:50:00'",
            "at >= TIMESTAMP '2024-03-01 10:50:00'",
            (50..60).collect(),
        ),
        (
            "logged",
            "at = '2024-03-01 10:07:00'",
            "at = TIMESTAMP '2024-03-01 10:07:00'",
            vec![7],
        ),
        (
            "days",
            "day >= '2024-02-27'",
            "day >= DATE '2024-02-27'",
            vec![27, 28, 29],
        ),
        (
            "days",
            "day = '2024-02-05'",
            "day = DATE '2024-02-05'",
            vec![5],
        ),
        ("days", "day < 19755", "day < DATE '2024-02-02'", vec![1]),
        (
            "hours",
            "clock < '03:00:00'",
            "clock < TIME '03:00:00'",
            vec![0, 1, 2],
        ),
        (
            "hours",
            "clock = '12:00'",
            "clock = TIME '12:00:00'",
            vec![12],
        ),
    ];
    for begin in TRANSACTIONS {
        for (table, converted, typed, markers) in &cases {
            let (found, scanned) = read(&db, begin, table, typed, &[]);
            assert_eq!(&found, markers, "{typed}, {begin:?}");
            assert_eq!(
                read(&db, begin, table, converted, &[]),
                (found, scanned),
                "{converted}, {begin:?}"
            );
        }
        let text = [Value::Text("2024-03-01 10:50:00".into())];
        let typed = "at >= TIMESTAMP '2024-03-01 10:50:00'";
        assert_eq!(
            read(&db, begin, "minutes", "at >= $1", &text),
            read(&db, begin, "minutes", typed, &[]),
            "{begin:?}"
        );
    }
}

#[test]
fn a_bound_that_stands_for_no_date_or_time_selects_as_the_comparison_does() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    tables(&conn);
    // A text that spells no time is compared by type, a timestamp sorting before any text;
    // a date beside a timestamp is compared as the timestamp of its midnight.
    let cases: [(&str, &str, Vec<i64>); 8] = [
        ("minutes", "at > 'soon'", vec![]),
        ("minutes", "at < 'soon'", (0..60).collect()),
        ("minutes", "at = 'soon'", vec![]),
        ("minutes", "at >= NULL", vec![]),
        ("hours", "clock > 'late'", vec![]),
        (
            "days",
            "day >= TIMESTAMP '2024-02-27 12:00:00'",
            vec![28, 29],
        ),
        ("days", "day = TIMESTAMP '2024-02-27 00:00:00'", vec![27]),
        ("days", "day <= TIMESTAMP '2024-02-02 12:00:00'", vec![1, 2]),
    ];
    for begin in TRANSACTIONS {
        for (table, condition, markers) in &cases {
            let (found, _) = read(&db, begin, table, condition, &[]);
            assert_eq!(&found, markers, "{condition}, {begin:?}");
        }
    }
}

#[test]
fn a_write_finds_its_rows_by_a_converted_bound() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    tables(&conn);
    let affected = |sql: &str| match conn.execute(sql).unwrap() {
        ExecutionResult::RowsAffected(count) => count,
        other => panic!("{sql}: {other:?}"),
    };
    assert_eq!(
        affected("UPDATE minutes SET marker = -1 WHERE at = '2024-03-01 10:07:00'"),
        1
    );
    assert_eq!(
        affected("DELETE FROM minutes WHERE at >= '2024-03-01 10:58:00'"),
        2
    );
    assert_eq!(affected("DELETE FROM days WHERE day < '2024-02-03'"), 2);
    let mut expected: Vec<i64> = (0..58).filter(|minute| *minute != 7).collect();
    expected.insert(0, -1);
    assert_eq!(read(&db, None, "minutes", "marker < 100", &[]).0, expected);
    assert_eq!(
        read(&db, None, "days", "marker < 100", &[]).0,
        (3..=29).collect::<Vec<i64>>()
    );
}
