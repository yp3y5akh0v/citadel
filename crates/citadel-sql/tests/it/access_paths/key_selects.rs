//! A select that names its rows by key answers as its condition and its select list say,
//! whether the key holds the whole condition or leaves a part of it to test.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{Connection, Value};

fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"key-selects")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

/// A row of the tables under test: its id, name, quantity and tag.
type Item = (i64, Option<&'static str>, Option<i64>, &'static str);

const ITEMS: [Item; 6] = [
    (1, Some("ant"), Some(10), "none"),
    (2, None, Some(20), "none"),
    (3, Some("cat"), None, "none"),
    (4, Some("dog"), Some(40), "none"),
    (5, Some("eel"), Some(50), "red"),
    (6, Some("fox"), Some(60), "blue"),
];

fn id(item: &Item) -> Value {
    Value::Integer(item.0)
}

fn name(item: &Item) -> Value {
    item.1.map_or(Value::Null, |name| Value::Text(name.into()))
}

fn quantity(item: &Item) -> Value {
    item.2.map_or(Value::Null, Value::Integer)
}

fn tag(item: &Item) -> Value {
    Value::Text(item.3.into())
}

fn quantity_plus_id(item: &Item) -> Value {
    item.2
        .map_or(Value::Null, |qty| Value::Integer(qty + item.0))
}

fn every_column(item: &Item) -> Vec<Value> {
    vec![id(item), name(item), quantity(item), tag(item)]
}

/// What a select list gives for a row.
type Selected = fn(&Item) -> Vec<Value>;

/// Whether a row passes a condition.
type Passes = fn(&Item) -> bool;

/// A select list and the values it gives for a row.
const SELECT_LISTS: [(&str, Selected); 7] = [
    ("*", every_column),
    ("id, qty", |item| vec![id(item), quantity(item)]),
    ("qty, id", |item| vec![quantity(item), id(item)]),
    ("tag", |item| vec![tag(item)]),
    ("name, name", |item| vec![name(item), name(item)]),
    ("qty + id", |item| vec![quantity_plus_id(item)]),
    ("tag, name", |item| vec![tag(item), name(item)]),
];

/// A condition and the rows that pass it. The first seven are held whole by a key plan;
/// the last two leave a part to test on each row the key names.
const CONDITIONS: [(&str, Passes); 9] = [
    ("id = 3", |item| item.0 == 3),
    ("id >= 2 AND id < 5", |item| (2..5).contains(&item.0)),
    ("id BETWEEN 2 AND 4", |item| (2..=4).contains(&item.0)),
    ("id > 4", |item| item.0 > 4),
    ("id <= 2", |item| item.0 <= 2),
    ("id IN (1, 6)", |item| matches!(item.0, 1 | 6)),
    ("id = 9", |_| false),
    ("id >= 2 AND qty > 15", |item| {
        item.0 >= 2 && item.2.is_some_and(|qty| qty > 15)
    }),
    ("id IN (1, 3, 6) AND tag = 'none'", |item| {
        matches!(item.0, 1 | 3 | 6) && item.3 == "none"
    }),
];

/// `bare` stores every column of `ITEMS`; `grown` stores the tags of its first four rows
/// as the default of a column added after them.
fn tables(conn: &Connection<'_>) {
    let literal = |value: Value| match value {
        Value::Null => "NULL".to_string(),
        Value::Text(text) => format!("'{text}'"),
        other => other.to_string(),
    };
    let stored = |item: &Item, columns: Selected| {
        let values: Vec<String> = columns(item).into_iter().map(literal).collect();
        values.join(", ")
    };
    conn.execute("CREATE TABLE bare (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER, tag TEXT)")
        .unwrap();
    conn.execute("CREATE TABLE grown (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)")
        .unwrap();
    for item in &ITEMS[..4] {
        let row = stored(item, |item| vec![id(item), name(item), quantity(item)]);
        conn.execute(&format!("INSERT INTO grown VALUES ({row})"))
            .unwrap();
    }
    conn.execute("ALTER TABLE grown ADD COLUMN tag TEXT DEFAULT 'none'")
        .unwrap();
    for item in &ITEMS[4..] {
        let row = stored(item, every_column);
        conn.execute(&format!("INSERT INTO grown VALUES ({row})"))
            .unwrap();
    }
    for item in &ITEMS {
        let row = stored(item, every_column);
        conn.execute(&format!("INSERT INTO bare VALUES ({row})"))
            .unwrap();
    }
}

#[test]
fn a_select_by_key_gives_its_select_list_for_the_rows_that_pass_its_condition() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    tables(&conn);
    for table in ["bare", "grown"] {
        for (select_list, values) in SELECT_LISTS {
            for (condition, passes) in CONDITIONS {
                let sql = format!("SELECT {select_list} FROM {table} WHERE {condition}");
                let mut expected: Vec<Vec<Value>> = ITEMS
                    .iter()
                    .filter(|item| passes(item))
                    .map(values)
                    .collect();
                expected.sort();
                for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
                    for prepared in [false, true] {
                        if let Some(begin) = begin {
                            conn.execute(begin).unwrap();
                        }
                        let mut rows = if prepared {
                            conn.prepare(&sql).unwrap().query_collect(&[]).unwrap().rows
                        } else {
                            conn.query(&sql).unwrap().rows
                        };
                        if begin.is_some() {
                            conn.execute("ROLLBACK").unwrap();
                        }
                        rows.sort();
                        assert_eq!(rows, expected, "{sql}, {begin:?}, prepared={prepared}");
                    }
                }
            }
        }
    }
}

#[test]
fn a_select_by_a_text_key_or_a_key_of_two_columns_gives_the_rows_the_key_names() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE words (word TEXT PRIMARY KEY, n INTEGER)",
        "INSERT INTO words VALUES ('ant', 1), ('bee', 2), ('cat', 3), ('dog', 4), ('', 0)",
        "CREATE TABLE cells (x INTEGER, y TEXT, n INTEGER, PRIMARY KEY (x, y))",
        "INSERT INTO cells VALUES (1, 'a', 11), (1, 'b', 12), (2, 'a', 21), (2, 'b', 22)",
    ] {
        conn.execute(sql).unwrap();
    }
    let numbers = |values: &[i64]| -> Vec<Vec<Value>> {
        values.iter().map(|&n| vec![Value::Integer(n)]).collect()
    };
    // A select and the `n` of the rows it gives.
    let selects: [(&str, &str, &[i64]); 8] = [
        ("words", "word >= 'bee' AND word < 'dog'", &[2, 3]),
        ("words", "word > 'bee'", &[3, 4]),
        ("words", "word <= 'ant'", &[0, 1]),
        ("words", "word = 'cat'", &[3]),
        ("words", "word = ''", &[0]),
        ("words", "word IN ('dog', 'ant', 'emu')", &[1, 4]),
        ("cells", "x = 2 AND y = 'a'", &[21]),
        ("cells", "y = 'b' AND x = 1", &[12]),
    ];
    for (table, condition, expected) in selects {
        let select = format!("SELECT n FROM {table} WHERE {condition}");
        let mut rows = conn.query(&select).unwrap().rows;
        rows.sort();
        assert_eq!(rows, numbers(expected), "{select}");
    }
}
