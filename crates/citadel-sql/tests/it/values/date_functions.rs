//! The date and time functions: time values, modifiers and formats.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{Connection, Value};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use crate::cell::{cells, sqlite_rows, Cell, Rows};
use crate::draw::Draw;

fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"date-functions")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

fn row(conn: &Connection<'_>, sql: &str) -> Vec<Value> {
    let result = conn.query(sql);
    let mut result = result.unwrap_or_else(|error| panic!("{sql}: {error}"));
    result.rows.remove(0)
}

fn error(conn: &Connection<'_>, sql: &str) -> String {
    match conn.query(sql) {
        Ok(result) => panic!("{sql} gives {:?}", result.rows),
        Err(error) => error.to_string(),
    }
}

/// Checks lines of the form `call -> the text of its value`.
fn check(conn: &Connection<'_>, lines: &str) {
    for line in lines.trim().lines() {
        let (call, expected) = line.split_once("->").unwrap();
        let found = row(conn, &format!("SELECT {call}")).remove(0);
        assert_eq!(found.to_string(), expected.trim(), "{call}");
    }
}

/// A clock time, exact to the millisecond.
fn clock(rng: &mut StdRng) -> String {
    let (hour, minute) = (rng.below(24), rng.below(60));
    let (second, millis) = (rng.below(60), rng.below(1000));
    match rng.below(3) {
        0 => format!("{hour:02}:{minute:02}"),
        1 => format!("{hour:02}:{minute:02}:{second:02}"),
        _ => format!("{hour:02}:{minute:02}:{second:02}.{millis:03}"),
    }
}

/// Often one of the days that not every month has.
fn date(rng: &mut StdRng) -> String {
    let (year, month) = (rng.gen_range(1890..2110), rng.gen_range(1..=12));
    let last = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][month - 1];
    let leap = month == 2 && year % 4 == 0 && year != 1900 && year != 2100;
    let last = last + usize::from(leap);
    let day = if rng.one_in(3) {
        last
    } else {
        rng.gen_range(1..=last)
    };
    format!("{year:04}-{month:02}-{day:02}")
}

/// A time value and the modifier that says what it counts, if it is a number.
fn time_value(rng: &mut StdRng) -> (String, Option<&'static str>) {
    let seconds = rng.gen_range(-2_000_000_000..4_000_000_000_i64);
    // In our days or in all the years that SQLite defines, 0 to 9999, without their ends, which a
    // modifier could leave.
    let days = if rng.one_in(2) {
        2_400_000..2_500_000
    } else {
        1_760_000..5_330_000
    };
    let day = rng.gen_range(days) as f64 + rng.below(1_000_000) as f64 / 1e6;
    let millis = rng.below(1000);
    let zone = rng.pick(&["", "", "Z", "+02:00", "-05:30", "+00:00"]);
    let separator = rng.pick(&[" ", "T"]);
    match rng.below(9) {
        0 | 1 => (format!("'{}'", date(rng)), None),
        2 | 3 => {
            let (date, clock) = (date(rng), clock(rng));
            (format!("'{date}{separator}{clock}{zone}'"), None)
        }
        4 => (format!("'{}'", clock(rng)), None),
        5 => (seconds.to_string(), Some("unixepoch")),
        6 => (format!("{seconds}.{millis:03}"), Some("unixepoch")),
        7 => (format!("'{seconds}'"), Some("unixepoch")),
        _ => (format!("{day:?}"), Some(rng.pick(&["julianday", "auto"]))),
    }
}

/// One modifier, or a move by months and what to do about a day that its month lacks.
fn modifiers(rng: &mut StdRng) -> Vec<String> {
    let sign = rng.pick(&["+", "-"]);
    let plural = rng.pick(&["", "s"]);
    match rng.below(12) {
        0..=2 => {
            let (years, months) = (rng.below(12), rng.below(12));
            let mut modifiers = vec![match rng.below(3) {
                0 => format!("{sign}{} month{plural}", rng.below(30)),
                1 => format!("{sign}{years} year{plural}"),
                _ => format!("{sign}{years:04}-{months:02}-00"),
            }];
            if rng.one_in(2) {
                modifiers.push(rng.pick(&["floor", "ceiling"]).into());
            }
            modifiers
        }
        3 | 4 => {
            let unit = rng.pick(&["second", "minute", "hour", "day", "month", "year"]);
            let sign = rng.pick(&["+", "-", ""]);
            let part = rng.pick(&["", ".5", ".25", ".125"]);
            vec![format!("{sign}{}{part} {unit}{plural}", rng.below(40))]
        }
        5 => vec![format!("{}{}", rng.pick(&["+", "-", ""]), clock(rng))],
        6 => {
            let (years, months, days) = (rng.below(30), rng.below(12), rng.below(31));
            let date = format!("{sign}{years:04}-{months:02}-{days:02}");
            vec![if rng.one_in(2) {
                date
            } else {
                format!("{date} {}", clock(rng))
            }]
        }
        7 | 8 => {
            let end = rng.pick(&["start", "end"]);
            vec![format!("{end} of {}", rng.pick(&["day", "month", "year"]))]
        }
        9 | 10 => vec![format!("weekday {sign}{}", rng.below(7))],
        _ => vec![rng.pick(&["subsec", "ceiling"]).into()],
    }
}

/// A time value and its modifiers as the arguments of a call.
fn arguments(rng: &mut StdRng) -> String {
    let (value, counts) = time_value(rng);
    let moves = rng.below(4);
    let moves = (0..moves).flat_map(|_| modifiers(rng));
    let given = counts.map(String::from).into_iter().chain(moves);
    given.fold(value, |list, modifier| format!("{list}, '{modifier}'"))
}

/// What both engines answer. An error of Citadel is a NULL of SQLite.
fn answers(conn: &Connection<'_>, sqlite: &rusqlite::Connection, sql: &str) -> [Rows; 2] {
    let expected = sqlite_rows(sqlite, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    let found = conn.query(sql).map(|result| cells(&result.rows).unwrap());
    let found = found.unwrap_or_else(|error| {
        let nulls = vec![Cell::Null; expected[0].len()];
        assert_eq!(expected, [nulls], "{sql}: {error}");
        expected.clone()
    });
    [found, expected]
}

/// Every letter that SQLite knows but the Julian day.
const FORMAT: &str =
    "%Y-%m-%d %H:%M:%f|%e|%F|%g|%G|%I|%j|%k|%l|%p|%P|%R|%s|%S|%T|%u|%U|%V|%w|%W|%%";

#[test]
fn random_calls_give_what_sqlite_gives() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    let sqlite = rusqlite::Connection::open_in_memory().unwrap();
    let mut rng = StdRng::seed_from_u64(20_261_222);
    let mut nulls = 0;
    for _ in 0..6_000 {
        let arguments = arguments(&mut rng);
        // The end of a day is its last millisecond there and its last microsecond here.
        let exact = if arguments.contains("end of") {
            String::new()
        } else {
            format!(
                ", CAST(STRFTIME('%J', {arguments}) AS REAL), JULIANDAY({arguments}), \
                 UNIXEPOCH({arguments}), UNIXEPOCH({arguments}, 'subsec')"
            )
        };
        let sql = format!(
            "SELECT STRFTIME('{FORMAT}', {arguments}), \
             STRFTIME('%s', {arguments}, 'subsec'){exact}"
        );
        let [found, expected] = answers(&conn, &sqlite, &sql);
        assert_eq!(found, expected, "{sql}");
        nulls += usize::from(expected[0][0] == Cell::Null);
    }
    assert!(nulls < 60, "{nulls} calls without an answer");
}

/// DATE, TIME and DATETIME give values, not texts, so their texts are compared.
#[test]
fn dates_and_times_are_values_of_the_same_moment() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    let sqlite = rusqlite::Connection::open_in_memory().unwrap();
    let mut rng = StdRng::seed_from_u64(7);
    for _ in 0..2_000 {
        let arguments = arguments(&mut rng);
        let ours = format!(
            "SELECT STRFTIME('%F', DATE({arguments})), STRFTIME('%H:%M:%f', TIME({arguments})), \
             STRFTIME('%F %H:%M:%f', DATETIME({arguments}))"
        );
        let theirs = format!(
            "SELECT date({arguments}), time({arguments}, 'subsec'), \
             datetime({arguments}, 'subsec')"
        );
        let expected = sqlite_rows(&sqlite, &theirs).unwrap();
        if expected[0][0] != Cell::Null {
            let found = cells(&[row(&conn, &ours)]).unwrap();
            assert_eq!(found, expected, "{ours}");
        }
    }
}

#[test]
fn floor_takes_back_what_the_move_right_before_it_ran_over() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    let sqlite = rusqlite::Connection::open_in_memory().unwrap();
    for between in [
        "",
        "'floor', ",
        "'ceiling', ",
        "'subsec', ",
        "'+1 day', ",
        "'+00:01', ",
        "'+0000-01-00', ",
        "'weekday 0', ",
        "'start of month', ",
        "'end of month', ",
    ] {
        let sql = format!("SELECT STRFTIME('%F', '2024-01-31', '+1 month', {between}'floor')");
        let [found, expected] = answers(&conn, &sqlite, &sql);
        assert_eq!(found, expected, "{sql}");
    }
}

#[test]
fn a_difference_is_a_modifier_that_leads_from_one_time_to_the_other() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    let sqlite = rusqlite::Connection::open_in_memory().unwrap();
    let mut rng = StdRng::seed_from_u64(11);
    for _ in 0..3_000 {
        let [a, b] = [(); 2].map(|()| format!("'{} {}'", date(&mut rng), clock(&mut rng)));
        let sql = format!("SELECT TIMEDIFF({a}, {b})");
        let [found, expected] = answers(&conn, &sqlite, &sql);
        assert_eq!(found, expected, "{sql}");
        let sql = format!("SELECT DATETIME({b}, TIMEDIFF({a}, {b})) = DATETIME({a})");
        assert_eq!(row(&conn, &sql), [Value::Boolean(true)], "{sql}");
    }
    check(
        &conn,
        "TIMEDIFF('2024-01-11', '2024-01-01') -> +0000-00-10 00:00:00.000
         TIMEDIFF('2024-03-01 00:00:00.000001', '2023-12-31 23:59:59.999999') -> +0000-01-29 00:00:00.000002
         DATETIME('2023-12-31 23:59:59.999999', '+0000-01-29 00:00:00.000002') -> 2024-03-01 00:00:00.000001
         TIMEDIFF('2023-12-31 23:59:59.999999', '2024-03-01 00:00:00.000001') -> -0000-02-00 00:00:00.000002
         DATETIME('2024-03-01 00:00:00.000001', '-0000-02-00 00:00:00.000002') -> 2023-12-31 23:59:59.999999",
    );
}

#[test]
fn what_sqlite_gives_null_for_is_an_error() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    let sqlite = rusqlite::Connection::open_in_memory().unwrap();
    for modifier in [
        "",
        "tomorrow",
        "7days",
        "+1 week",
        "+1 day ago",
        " +1 day",
        "+ 1 day",
        "inf days",
        "weekday 7",
        "weekday 1.5",
        "weekday",
        "start of week",
        "end of  day",
        "0001-00-00",
        "+0001-12-00",
        "+0001-00-31",
        "+0001-00-00 -01:00",
        "unixepoch",
        "julianday",
    ] {
        let sql = format!("SELECT DATETIME('2024-01-15', '{modifier}')");
        assert_eq!(sqlite_rows(&sqlite, &sql).unwrap(), [[Cell::Null]], "{sql}");
        let message = error(&conn, &sql);
        assert!(message.contains(&format!("'{modifier}'")), "{message}");
    }
    for arguments in [
        "0, '+1 day', 'unixepoch'",
        "1e12, 'julianday'",
        "1e12, 'auto'",
        "'2024-02-30 25:00'",
        "'not a date'",
    ] {
        for function in ["DATE", "TIME", "DATETIME", "JULIANDAY", "UNIXEPOCH"] {
            let sql = format!("SELECT {function}({arguments})");
            assert_eq!(sqlite_rows(&sqlite, &sql).unwrap(), [[Cell::Null]], "{sql}");
            error(&conn, &sql);
        }
    }
    error(&conn, "SELECT STRFTIME('%Y %', '2024-01-15')");
    error(&conn, "SELECT STRFTIME(1, '2024-01-15')");
    error(&conn, "SELECT DATE('2024-01-15', 1)");
}

#[test]
fn a_null_argument_gives_null() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    check(
        &conn,
        "DATE(NULL) -> NULL
         TIME(NULL, 'start of day') -> NULL
         DATETIME('2024-01-15', NULL) -> NULL
         DATETIME('2024-01-15', '+1 day', NULL) -> NULL
         JULIANDAY(NULL) -> NULL
         UNIXEPOCH(NULL, 'subsec') -> NULL
         STRFTIME(NULL, '2024-01-15') -> NULL
         STRFTIME('%Y', NULL) -> NULL
         TIMEDIFF(NULL, '2024-01-15') -> NULL
         TIMEDIFF('2024-01-15', NULL) -> NULL",
    );
}

/// SQLite takes a number alone for a Julian day. Here DATE and DATETIME take an INTEGER for Unix
/// time, and no other call guesses.
#[test]
fn a_number_says_what_it_counts() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    check(
        &conn,
        "DATE(1700000000) -> 2023-11-14
         DATETIME(1700000000) -> 2023-11-14 22:13:20
         DATETIME(1700000000, '+1 hour') -> 2023-11-14 23:13:20
         DATETIME(1700000000, 'unixepoch') -> 2023-11-14 22:13:20
         DATETIME(1700000000.5, 'unixepoch') -> 2023-11-14 22:13:20.500000
         DATETIME('1700000000', 'unixepoch') -> 2023-11-14 22:13:20
         DATETIME('1700000000.5', 'auto') -> 2023-11-14 22:13:20.500000
         DATETIME(2460000.5, 'auto') -> 2023-02-25 00:00:00
         DATE(2460000, 'julianday') -> 2023-02-24
         TIME(1700000000, 'unixepoch') -> 22:13:20",
    );
    for call in [
        "DATE(2460000.5)",
        "DATETIME(1.5, '+1 day')",
        "TIME(1700000000)",
        "JULIANDAY(2460000)",
        "UNIXEPOCH(1700000000)",
        "STRFTIME('%Y', 1700000000)",
    ] {
        let message = error(&conn, &format!("SELECT {call}"));
        for modifier in ["unixepoch", "julianday", "auto"] {
            assert!(message.contains(modifier), "{call}: {message}");
        }
    }
}

/// SQLite forgets the zone of a time without a date at `weekday`, so these are not compared.
#[test]
fn a_time_alone_may_have_a_zone() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    check(
        &conn,
        "TIME('10:07:21-05:30') -> 15:37:21
         DATETIME('23:30-02:00') -> 2000-01-02 01:30:00
         DATETIME('23:30-02:00', 'weekday 0') -> 2000-01-02 01:30:00
         DATETIME('10:07:21.5Z', 'utc') -> 2000-01-01 10:07:21.500000",
    );
}

#[test]
fn the_examples_of_the_readme_hold() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    check(
        &conn,
        "DATE('2024-01-31', '+1 month', 'floor') -> 2024-02-29
         DATETIME(1700000000, 'unixepoch', 'start of month') -> 2023-11-01 00:00:00
         TIMEDIFF('2024-03-15', '2024-01-01') -> +0000-02-14 00:00:00.000
         STRFTIME('%A, %d %B', '2024-03-15') -> Friday, 15 March",
    );
}

#[test]
fn values_keep_their_microseconds() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    check(
        &conn,
        "DATETIME(TIMESTAMP '2024-01-31 10:00:00.123456', '+1 month') -> 2024-03-02 10:00:00.123456
         DATETIME(TIMESTAMP '2024-01-31 10:00:00.123456', '+1 month', 'floor') -> 2024-02-29 10:00:00.123456
         DATETIME('2024-02-10', 'end of month') -> 2024-02-29 23:59:59.999999
         DATETIME(DATE '2024-02-10', '+0.000001 seconds') -> 2024-02-10 00:00:00.000001
         TIME(TIME '10:30:00.5', '+01:45') -> 12:15:00.500000
         TIME(TIME '24:00:00') -> 24:00:00
         DATE(TIME '10:30:00') -> 2000-01-01
         STRFTIME('%f', TIMESTAMP '2024-01-01 00:00:59.999999') -> 59.999
         UNIXEPOCH(TIMESTAMP '1969-12-31 23:59:58.5') -> -2
         UNIXEPOCH(TIMESTAMP '1969-12-31 23:59:58.5', 'subsec') -> -1.5
         STRFTIME('%s', TIMESTAMP '1969-12-31 23:59:58.5') -> -2
         STRFTIME('%B %d, %Y', DATE '9999-12-31') -> December 31, 9999
         STRFTIME('%G-W%V-%u', '9999-12-31') -> 9999-W52-5
         STRFTIME('%F', '9999-12-31', '+1 day') -> 10000-01-01
         STRFTIME('%F', DATE '0044-03-15 BC') -> -0043-03-15
         STRFTIME('%Y %J', 0, 'julianday') -> -4713 0
         STRFTIME('%J', '1928-12-31 16:40') -> 2425612.194444444
         DATE(DATE 'infinity', 'start of month', '+1 day') -> infinity
         DATETIME(TIMESTAMP '-infinity', 'localtime', 'floor') -> -infinity",
    );
}

#[test]
fn now_and_the_local_zone_follow_the_session() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in ["SET TIME ZONE '+10:00'", "BEGIN"] {
        conn.execute(sql).unwrap();
    }
    let same = "DATETIME('now') = LOCALTIMESTAMP
        DATETIME() = LOCALTIMESTAMP
        DATETIME('subsec') = LOCALTIMESTAMP
        DATETIME('now', 'localtime') = LOCALTIMESTAMP
        DATETIME('now', 'utc') = CURRENT_TIMESTAMP
        DATE('now', '+1 day') = DATE(LOCALTIMESTAMP, '+1 day')
        JULIANDAY('now') = JULIANDAY(CURRENT_TIMESTAMP)
        JULIANDAY() = JULIANDAY(CURRENT_TIMESTAMP)
        UNIXEPOCH('now') = UNIXEPOCH(CURRENT_TIMESTAMP)
        UNIXEPOCH('subsec') = UNIXEPOCH(CURRENT_TIMESTAMP, 'subsec')
        STRFTIME('%s %F %T') = STRFTIME('%s %F %T', CURRENT_TIMESTAMP)
        STRFTIME('%F %T', 'now', 'localtime') = STRFTIME('%F %T', LOCALTIMESTAMP)";
    for comparison in same.lines() {
        let sql = format!("SELECT {comparison}");
        assert_eq!(row(&conn, &sql), [Value::Boolean(true)], "{comparison}");
    }
    conn.execute("COMMIT").unwrap();
    check(
        &conn,
        "DATETIME('2024-01-01 20:00:00', 'localtime') -> 2024-01-02 06:00:00
         DATETIME('2024-01-01 20:00:00', 'localtime', 'localtime') -> 2024-01-02 06:00:00
         DATETIME('2024-01-01 20:00:00', 'utc') -> 2024-01-01 10:00:00
         DATETIME('2024-01-01 20:00:00Z', 'utc') -> 2024-01-01 20:00:00
         DATETIME('2024-01-01 20:00:00+02:00', 'utc') -> 2024-01-01 18:00:00",
    );
}

/// On 2024-11-03 clocks in New York showed 01:30 twice, at 05:30 and at 06:30 UTC.
#[test]
fn a_local_time_that_comes_twice_leads_back_to_where_it_came_from() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("SET TIME ZONE 'America/New_York'").unwrap();
    check(
        &conn,
        "DATETIME('2024-11-03 05:30:00', 'localtime') -> 2024-11-03 01:30:00
         DATETIME('2024-11-03 06:30:00', 'localtime') -> 2024-11-03 01:30:00
         DATETIME('2024-11-03 05:30:00', 'localtime', 'utc') -> 2024-11-03 05:30:00
         DATETIME('2024-11-03 06:30:00', 'localtime', 'utc') -> 2024-11-03 06:30:00
         DATETIME('2024-01-15 12:00:00', 'localtime', '+6 months', 'utc') -> 2024-07-15 11:00:00",
    );
}

/// An index entry or a stored column is worked out once, so it cannot follow the clock.
#[test]
fn a_definition_does_not_read_the_clock() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, day TEXT)")
        .unwrap();
    for call in [
        "STRFTIME('%Y')",
        "STRFTIME('%Y', 'now')",
        "JULIANDAY('NOW')",
        "UNIXEPOCH('subsec')",
        "DATE(day, 'localtime')",
        "DATETIME(day, '+1 day', 'UTC')",
    ] {
        let index = format!("CREATE INDEX i ON t ({call})");
        assert!(conn.execute(&index).is_err(), "{index}");
        let column = format!(
            "CREATE TABLE u (id INTEGER PRIMARY KEY, day TEXT, \
             d TEXT GENERATED ALWAYS AS ({call}) STORED)"
        );
        assert!(conn.execute(&column).is_err(), "{column}");
    }
    for sql in [
        "CREATE INDEX i ON t (DATE(day, 'start of month'))",
        "INSERT INTO t VALUES (1, '2024-05-17')",
    ] {
        conn.execute(sql).unwrap();
    }
    let found = conn
        .query("SELECT id FROM t WHERE DATE(day, 'start of month') = DATE '2024-05-01'")
        .unwrap();
    assert_eq!(found.rows, [[Value::Integer(1)]]);
}
