//! A pattern that begins with a text reads only the keys that begin with it, in either case.

use citadel_sql::{Connection, Value};

use crate::answers::{database, shown};

const ROWS: i64 = 5_000;

const TEXTS: &[&str] = &[
    "", "a", "A", "ab", "AB", "aB", "Abc", "aBCd", "abd", "b", "Z", "z", "{", "é", "éa", "É",
    "ab ", "ab  c", "a_b", "a%b", "-ab", "-AB", "1ab", "abcde", "ABCDF",
];

/// Patterns with `!` for an escape.
const PATTERNS: &[&str] = &[
    "a%", "AB%", "abc%", "ab", "z%", "é%", "ab %", "a!_%", "a!%b", "_b%", "%b", "%", "", "{%",
    "-A%", "1a%b", "abcd%", "a_c%", "ab%d_",
];

fn quoted(text: &str) -> String {
    format!("'{text}'")
}

#[test]
fn an_index_finds_what_a_pattern_matches() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    let rows: Vec<String> = (0..)
        .zip(TEXTS)
        .map(|(id, text)| format!("({id}, {})", quoted(text)))
        .collect();
    for collation in ["BINARY", "NOCASE", "RTRIM"] {
        for sql in [
            format!("CREATE TABLE plain (id INTEGER PRIMARY KEY, name TEXT COLLATE {collation})"),
            format!("CREATE TABLE held (id INTEGER PRIMARY KEY, name TEXT COLLATE {collation})"),
            "CREATE INDEX by_name ON held (name)".to_owned(),
            format!("INSERT INTO plain VALUES {}", rows.join(", ")),
            "INSERT INTO held SELECT id, name FROM plain".to_owned(),
        ] {
            conn.execute(&sql).unwrap();
        }
        for pattern in PATTERNS {
            let like = format!("LIKE {} ESCAPE '!'", quoted(pattern));
            for rest in [
                format!("name {like} ORDER BY id"),
                format!("name NOT {like} ORDER BY id"),
                format!("name {like} AND id > 5 AND name <> 'ab' ORDER BY id"),
                format!("name {like} ORDER BY name, id LIMIT 4"),
                format!("name {like} ORDER BY name DESC, id LIMIT 4"),
            ] {
                let answer =
                    |table: &str| shown(&conn, &format!("SELECT id FROM {table} WHERE {rest}"));
                assert_eq!(answer("held"), answer("plain"), "{collation}: {rest}");
            }
        }
        conn.execute("DROP TABLE plain").unwrap();
        conn.execute("DROP TABLE held").unwrap();
    }
}

#[test]
fn a_text_key_finds_what_a_pattern_matches() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE names (name TEXT PRIMARY KEY)")
        .unwrap();
    for text in TEXTS {
        let insert = format!("INSERT INTO names VALUES ({})", quoted(text));
        conn.execute(&insert).unwrap();
    }
    for pattern in PATTERNS {
        let like = format!("LIKE {} ESCAPE '!'", quoted(pattern));
        let found = format!("SELECT name FROM names WHERE name {like} ORDER BY name");
        // An operand that is no column has no key.
        let tested = format!("SELECT name FROM names WHERE name || '' {like} ORDER BY name");
        assert_eq!(shown(&conn, &found), shown(&conn, &tested), "{found}");
    }
}

/// The numbers of the rows that begin and end with these digits.
fn numbers_with(start: &str, end: &str) -> Vec<i64> {
    let shown = |id: &i64| id.to_string();
    (0..ROWS)
        .filter(|id| shown(id).starts_with(start) && shown(id)[start.len()..].ends_with(end))
        .collect()
}

#[test]
fn a_prefix_reads_few_of_many_rows() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for collation in ["BINARY", "NOCASE"] {
        for sql in [
            format!("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT COLLATE {collation})"),
            "CREATE INDEX by_name ON items (name)".to_owned(),
            "BEGIN".to_owned(),
        ] {
            conn.execute(&sql).unwrap();
        }
        let insert = conn.prepare("INSERT INTO items VALUES ($1, $2)").unwrap();
        for id in 0..ROWS {
            let name = if id % 2 == 0 { "Name" } else { "NAME" };
            let name = format!("{name} {id}");
            insert
                .execute(&[Value::Integer(id), Value::Text(name.into())])
                .unwrap();
        }
        conn.execute("COMMIT").unwrap();
        let sql = "SELECT id FROM items WHERE name LIKE $1 ORDER BY id";
        let statement = conn.prepare(sql).unwrap();
        for (pattern, expected, most) in [
            ("name 499_", (4990..5000).collect::<Vec<i64>>(), 60),
            ("name 12%4", numbers_with("12", "4"), 160),
            ("other%", vec![], 0),
        ] {
            let measured = db.measure_scans();
            let params = [Value::Text(pattern.into())];
            let rows = statement.query_collect(&params).unwrap().rows;
            let expected: Vec<_> = expected.iter().map(|&id| [Value::Integer(id)]).collect();
            assert_eq!(rows, expected, "{collation}: {pattern}");
            let read = measured.rows_scanned();
            assert!(read <= most, "{collation}: {pattern} read {read} entries");
        }
        conn.execute("DROP TABLE items").unwrap();
    }
}

#[test]
fn a_prefix_cannot_bypass_an_error_on_an_unmatched_or_null_name() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, d INTEGER)",
        "CREATE INDEX by_name ON t (name)",
        "INSERT INTO t VALUES (1, 'red', 4), (2, 'blue', 0)",
    ] {
        conn.execute(sql).unwrap();
    }
    let filtered = "SELECT id FROM t WHERE name LIKE 'red%' AND 4 / d > 0";
    assert_eq!(shown(&conn, filtered), ["1"]);
    let before = "SELECT id FROM t WHERE 4 / d > 0 AND name LIKE 'red%'";
    assert!(matches!(
        conn.query(before),
        Err(citadel_sql::SqlError::DivisionByZero)
    ));
    conn.execute("UPDATE t SET name = NULL WHERE id = 2")
        .unwrap();
    assert!(matches!(
        conn.query(filtered),
        Err(citadel_sql::SqlError::DivisionByZero)
    ));
}

#[test]
fn sparse_prefixes_skip_unrelated_keys_in_both_directions() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX by_name ON items(name)").unwrap();
    conn.execute("BEGIN").unwrap();
    let insert = conn.prepare("INSERT INTO items VALUES ($1, $2)").unwrap();
    // The two groups straddle a gap in the binary key order. A backward
    // seek to the first key of the previous prefix would skip all of it.
    for id in 0..1028 {
        let text = match id {
            0 => "AAx".to_owned(),
            1 => "AAy".to_owned(),
            2 => "aAx".to_owned(),
            3 => "aAy".to_owned(),
            _ => format!("Middle {id}"),
        };
        insert
            .execute(&[Value::Integer(id), Value::Text(text.into())])
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    for (order, expected) in [
        ("ASC", ["0", "1", "2", "3"]),
        ("DESC", ["3", "2", "1", "0"]),
    ] {
        let query =
            format!("SELECT id FROM items WHERE name LIKE 'aa%' ORDER BY name {order} LIMIT 8");
        let measured = db.measure_scans();
        assert_eq!(shown(&conn, &query), expected);
        let visited = measured.rows_scanned();
        assert!(visited < 64, "{query} read {visited} entries");
    }
}

#[test]
fn a_prefix_follows_the_fixed_columns_of_a_composite_index() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE codes (id INTEGER PRIMARY KEY, owner INTEGER NOT NULL, label TEXT NOT NULL)",
        "CREATE INDEX by_owner ON codes(owner, label)",
        "INSERT INTO codes VALUES (1,7,'ABcd'),(2,7,'abc'),(3,8,'ABC'),(4,7,'ax'),(5,7,'AbE')",
    ] {
        conn.execute(sql).unwrap();
    }
    let query = "SELECT id FROM codes WHERE owner=7 AND label LIKE 'ab%'";
    let plan = shown(&conn, &format!("EXPLAIN {query}")).join(" ");
    assert!(
        plan.contains("by_owner") && plan.contains("label >= ?"),
        "{plan}"
    );
    for (direction, expected) in [("ASC", ["1", "5", "2"]), ("DESC", ["2", "5", "1"])] {
        let sql = format!("{query} ORDER BY label {direction}");
        assert_eq!(shown(&conn, &sql), expected, "{sql}");
    }
}

#[test]
fn each_row_supplies_its_own_pattern() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE phrases (id INTEGER PRIMARY KEY, phrase TEXT, pattern TEXT)")
        .unwrap();
    conn.execute(
        "INSERT INTO phrases VALUES \
                  (1, '', '%%'), (2, '%', '%%'), (3, 'ab', 'a_'), (4, 'a_', 'a!_'), \
                  (5, 'aa', 'a!_'), (6, 'a', NULL), (7, NULL, '%'), (8, 'aZtail', 'a%_')",
    )
    .unwrap();
    for (escape, expected, rejected) in [
        ("%", vec!["2", "3"], vec!["1", "4", "5", "8"]),
        ("!", vec!["1", "2", "3", "4", "8"], vec!["5"]),
    ] {
        for (op, ids) in [("LIKE", expected), ("NOT LIKE", rejected)] {
            let sql = format!(
                "SELECT id FROM phrases WHERE phrase {op} pattern ESCAPE '{escape}' ORDER BY id"
            );
            assert_eq!(shown(&conn, &sql), ids, "{sql}");
        }
    }
}
