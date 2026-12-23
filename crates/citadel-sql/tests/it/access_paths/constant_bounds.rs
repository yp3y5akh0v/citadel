//! A value computed from a statement's constants is a constant to the planner: a key or a
//! range it bounds reads the rows a literal would, and it compares as its expression does.
//! The clock is such a constant, for it stands still during a statement.

use std::thread::sleep;
use std::time::Duration;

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

/// 240 rows an hour apart around now, in turn for each of 24 users: `at` and its `day` are
/// indexed, and `seen` is `at` without an index.
fn setup_events(conn: &Connection<'_>) {
    let rows: Vec<String> = (0..240)
        .map(|id| {
            let at = format!("NOW() + INTERVAL '{} hours'", id - 120);
            format!("({id}, {}, {at}, DATE({at}), {at})", id % 24)
        })
        .collect();
    for sql in [
        "CREATE TABLE users (id INTEGER PRIMARY KEY)".to_owned(),
        "INSERT INTO users SELECT id - 1 FROM t WHERE id <= 24".to_owned(),
        "CREATE TABLE events (id INTEGER PRIMARY KEY, user_id INTEGER, at TIMESTAMP, day DATE, \
         seen TIMESTAMP)"
            .to_owned(),
        "CREATE INDEX events_at ON events (at)".to_owned(),
        "CREATE INDEX events_day ON events (day)".to_owned(),
        format!("INSERT INTO events VALUES {}", rows.join(", ")),
    ] {
        conn.execute(&sql).unwrap();
    }
    conn.query("SELECT id FROM events WHERE id = 0").unwrap();
}

fn texts(values: &[&str]) -> Vec<Vec<Value>> {
    values
        .iter()
        .map(|value| vec![Value::Text((*value).into())])
        .collect()
}

/// The answer to a statement and how many rows it read.
fn read(
    db: &citadel::Database,
    conn: &Connection<'_>,
    sql: &str,
    params: &[Value],
) -> (String, u64) {
    let scans = db.measure_scans();
    let answer = format!("{:?}", conn.execute_params(sql, params));
    (answer, scans.rows_scanned())
}

#[test]
fn a_computed_bound_reads_the_rows_the_literal_it_equals_reads() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let read = |sql: &str, params: &[Value]| read(&db, &conn, sql, params);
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
fn a_bound_of_the_clock_reads_the_rows_the_time_it_equals_reads() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    setup_events(&conn);
    // Every statement of a transaction sees the same time.
    conn.execute("BEGIN").unwrap();
    for (condition, bounds) in [
        ("at > $1", &["NOW() - INTERVAL '10 hours'"][..]),
        ("at >= $1", &["CURRENT_TIMESTAMP"]),
        ("$1 > at", &["DATETIME('now', 'utc', '-4 days')"]),
        ("at > $1", &["STATEMENT_TIMESTAMP() + INTERVAL '100 hours'"]),
        (
            "at BETWEEN $1 AND $2",
            &["NOW() - INTERVAL '5 hours'", "NOW()"],
        ),
        ("day = $1", &["CURRENT_DATE"]),
        ("day >= $1", &["DATE('now', '+3 days')"]),
        ("day IN ($1, $2)", &["CURRENT_DATE", "CURRENT_DATE + 1"]),
        ("at > $1 AND user_id = 3", &["NOW()"]),
    ] {
        let by_value = format!("SELECT id FROM events WHERE {condition} ORDER BY id");
        let mut by_clock = by_value.clone();
        let mut values = Vec::new();
        for (number, bound) in (1..).zip(bounds) {
            by_clock = by_clock.replace(&format!("${number}"), bound);
            let value = conn.query(&format!("SELECT {bound}")).unwrap();
            values.push(value.rows[0][0].clone());
        }
        let clock = read(&db, &conn, &by_clock, &[]);
        assert_eq!(clock, read(&db, &conn, &by_value, &values), "{by_clock}");
        assert!((1..240).contains(&clock.1), "{by_clock} reads {}", clock.1);
    }
    for (changed, rows) in [
        (
            "UPDATE events SET user_id = 0 WHERE at > NOW() + INTERVAL '117.5 hours'",
            2,
        ),
        (
            "DELETE FROM events WHERE at < NOW() - INTERVAL '118.5 hours'",
            2,
        ),
    ] {
        let (answer, read) = read(&db, &conn, changed, &[]);
        assert_eq!(answer, format!("Ok(RowsAffected({rows}))"), "{changed}");
        assert!(read < 10, "{changed} reads {read}");
    }
}

#[test]
fn a_prepared_bound_follows_the_clock() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    setup_events(&conn);
    let statements = [
        "SELECT id FROM events WHERE at <= NOW()",
        "SELECT id FROM events WHERE seen <= NOW()",
        "SELECT id, COUNT(*) FROM events WHERE seen <= NOW() GROUP BY id",
        "SELECT e.id FROM events e JOIN users u ON u.id = e.user_id WHERE e.seen <= NOW()",
        "UPDATE events SET user_id = 1 WHERE seen <= NOW() RETURNING id",
    ]
    .map(|sql| conn.prepare(sql).unwrap());
    let due = || {
        statements
            .each_ref()
            .map(|statement| statement.query_collect(&[]).unwrap().rows.len())
    };
    let before = due();
    let soon = "NOW() + INTERVAL '30 milliseconds'";
    conn.execute(&format!(
        "INSERT INTO events (id, user_id, at, seen) VALUES (999, 1, {soon}, {soon})"
    ))
    .unwrap();
    sleep(Duration::from_millis(40));
    assert_eq!(due(), before.map(|count| count + 1));
}

#[test]
fn a_bound_that_changes_within_the_statement_is_evaluated_for_each_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    setup_events(&conn);
    for bound in ["id = ABS(RANDOM()) % 240", "at > CLOCK_TIMESTAMP()"] {
        let sql = format!("SELECT id FROM events WHERE {bound}");
        assert_eq!(read(&db, &conn, &sql, &[]).1, 240, "{sql}");
    }
}

#[test]
fn a_subquery_that_reads_the_clock_reads_its_table_once() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    setup_events(&conn);
    let later = "SELECT 1 FROM events e WHERE e.user_id = u.id AND e.at > NOW()";
    for (exists, expected) in [("EXISTS", 24), ("NOT EXISTS", 0)] {
        let sql = format!("SELECT COUNT(*) FROM users u WHERE {exists} ({later})");
        let rows = conn.query(&sql).unwrap().rows;
        assert_eq!(rows, [[Value::Integer(expected)]], "{sql}");
        let (_, read) = read(&db, &conn, &sql, &[]);
        assert!(read <= 24 + 240, "{sql} reads {read}");
    }
}

#[test]
fn a_planned_comparison_answers_as_the_same_comparison_evaluated_for_each_row() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    setup(&conn);
    let rows: Vec<String> = (1..=20)
        .map(|id| {
            let name = ["x", "X", "y"][id % 3];
            format!("({id}, {id}, '{name}', '2024-01-{id:02} 03:00:00', '2024-01-{id:02}')")
        })
        .collect();
    for sql in [
        "CREATE TABLE plain (id INTEGER PRIMARY KEY, n INTEGER, name TEXT, at TIMESTAMP, day DATE)"
            .to_owned(),
        format!("INSERT INTO plain VALUES {}", rows.join(", ")),
        "INSERT INTO plain (id) VALUES (21)".to_owned(),
    ] {
        conn.execute(&sql).unwrap();
    }
    let numbers = [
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
    ];
    let texts = ["'x' || ''", "LOWER('X')", "UPPER('x')", "NULL || 'x'"];
    let times = [
        "'2024-01-05' || ''",
        "'2024-01-05 ' || '03:00:00'",
        "DATE '2024-01-04' + 1",
        "DATE('2024-01-01', '+4 days')",
        "DATETIME('2024-01-05', '+3 hours')",
        "TIMESTAMP '2024-01-05 00:00:00' + INTERVAL '3 hours'",
        "NULL || ''",
        "'no ' || 'date'",
    ];
    for (table, column, constants) in [
        ("t", "id", &numbers[..]),
        ("t", "v", &numbers),
        ("names", "name", &texts),
        ("plain", "n", &numbers),
        ("plain", "name", &texts),
        ("plain", "at", &times),
        ("plain", "day", &times),
    ] {
        // Neither a plan nor a comparison of stored bytes takes a column out of a function.
        let in_function = format!("COALESCE({column}, NULL)");
        for constant in constants {
            for comparison in [
                "value = constant",
                "value <> constant",
                "value < constant",
                "value <= constant",
                "value > constant",
                "value >= constant",
                "constant < value",
                "value BETWEEN constant AND constant",
                "value NOT BETWEEN constant AND constant",
            ] {
                let comparison = comparison.replace("constant", constant);
                let answer = |value: &str| {
                    let condition = comparison.replace("value", value);
                    let sql =
                        format!("SELECT {column} FROM {table} WHERE {condition} ORDER BY {column}");
                    format!("{:?}", conn.query(&sql))
                };
                assert_eq!(
                    answer(column),
                    answer(&in_function),
                    "{table}.{column}: {comparison}"
                );
            }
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
