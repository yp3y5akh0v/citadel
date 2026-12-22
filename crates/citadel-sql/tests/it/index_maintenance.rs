//! Whatever is written, each index holds what building it from the rows would put there.

use std::ops::Range;

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{Connection, SqlError, TableSchema, Value};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};

struct Table {
    name: &'static str,
    columns: &'static str,
    /// The columns that are not generated.
    written: &'static str,
    /// A column that is added when there are rows already, and the rest of its definition.
    added: Option<(&'static str, &'static str)>,
    /// The kind of each index, and what it says behind the name of the table.
    indexes: &'static [(&'static str, &'static str)],
}

const ITEMS: Table = Table {
    name: "items",
    columns: "id INTEGER PRIMARY KEY, code INTEGER, owner INTEGER, name TEXT, amount INTEGER, \
              note TEXT, tags JSONB, share INTEGER GENERATED ALWAYS AS (amount / 10) STORED",
    written: "id, code, owner, name, amount, note, tags",
    added: Some(("rank", "INTEGER DEFAULT 5")),
    indexes: &[
        ("INDEX", "(rank)"),
        ("INDEX", "(share)"),
        ("INDEX", "(owner)"),
        ("UNIQUE INDEX", "(code)"),
        ("UNIQUE INDEX", "(name COLLATE NOCASE)"),
        ("INDEX", "(owner, name)"),
        ("INDEX", "(owner + amount)"),
        ("INDEX", "(owner) WHERE amount > 50"),
        ("UNIQUE INDEX", "(code, owner) WHERE amount > 50"),
        ("INDEX", "USING gin (tags)"),
        ("INDEX", "USING fts (note)"),
    ],
};

const PARTS: Table = Table {
    name: "parts",
    columns: "id INTEGER PRIMARY KEY, label TEXT, \
              item INTEGER REFERENCES items (id) ON UPDATE CASCADE ON DELETE CASCADE",
    written: "id, label, item",
    added: None,
    indexes: &[
        ("INDEX", "(item, label)"),
        ("UNIQUE INDEX", "(label, item)"),
    ],
};

const DOCUMENTS: Table = Table {
    name: "documents",
    columns: "id INTEGER PRIMARY KEY, body TEXT",
    written: "id, body",
    added: None,
    indexes: &[("INDEX", "USING fts (body)")],
};

impl Table {
    fn create(&self, conn: &Connection<'_>, name: &str) {
        run(conn, &format!("CREATE TABLE {name} ({})", self.columns));
    }

    fn add_column(&self, conn: &Connection<'_>, table: &str) {
        if let Some((name, definition)) = self.added {
            let sql = format!("ALTER TABLE {table} ADD COLUMN {name} {definition}");
            run(conn, &sql);
        }
    }

    fn create_index(&self, conn: &Connection<'_>, table: &str, at: usize) {
        let (kind, rest) = self.indexes[at];
        let sql = format!("CREATE {kind} {table}_{at} ON {table} {rest}");
        run(conn, &sql);
    }

    /// `INSERT INTO` this table, up to its rows.
    fn insert(&self) -> String {
        format!("INSERT INTO {} ({})", self.name, self.written)
    }

    fn check(&self, db: &Database, conn: &Connection<'_>, context: &str) {
        run(conn, "DROP TABLE IF EXISTS rebuilt");
        self.create(conn, "rebuilt");
        self.add_column(conn, "rebuilt");
        let added = self.added.map(|(name, _)| name);
        let columns = Vec::from_iter([self.written].into_iter().chain(added)).join(", ");
        let copy = format!("INSERT INTO rebuilt ({columns}) SELECT {columns} FROM ");
        run(conn, &(copy + self.name));
        for (at, (kind, rest)) in self.indexes.iter().enumerate() {
            self.create_index(conn, "rebuilt", at);
            let (kept, built) = (entries(db, self.name, at), entries(db, "rebuilt", at));
            assert!(
                kept == built,
                "{context}\n{kind} {rest}: {} entries, {} when built",
                kept.len(),
                built.len(),
            );
        }
    }
}

fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"index-maintenance")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

fn run(conn: &Connection<'_>, sql: &str) {
    conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn entries(db: &Database, table: &str, at: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    let index = TableSchema::index_table_name(table, &format!("{table}_{at}"));
    let mut entries = Vec::new();
    db.begin_read()
        .table_for_each(&index, |key, value| {
            entries.push((key.to_vec(), value.to_vec()));
            Ok(())
        })
        .unwrap();
    entries
}

const WORDS: [&str; 8] = ["red", "green", "fox", "runs", "the", "cat", "blue", "jumps"];

fn or_null(rng: &mut StdRng, value: String) -> String {
    if rng.gen_ratio(1, 8) {
        "NULL".into()
    } else {
        value
    }
}

/// A row that breaks no unique index as long as no other one is given its code.
fn row(rng: &mut StdRng, id: usize, code: usize) -> String {
    let item = ["item", "Item", "ITEM"][code % 3];
    let words: Vec<&str> = (0..id % 6).map(|at| WORDS[(id * 5 + at) % 8]).collect();
    let (color, wide, high) = (WORDS[id % 8], id % 5, id % 7);
    let tags = format!(r#"{{"color":"{color}","sizes":[{wide},{high}]}}"#);
    let values = [
        code.to_string(),
        (id % 12).to_string(),
        format!("'{item}{code}'"),
        (id * 37 % 101).to_string(),
        format!("'{}'", words.join(" ")),
        format!("CAST('{tags}' AS JSONB)"),
    ];
    let values = values.map(|value| or_null(rng, value));
    format!("({id}, {})", values.join(", "))
}

fn some_rows(rng: &mut StdRng, ids: Range<usize>, codes: Range<usize>) -> String {
    let count = rng.gen_range(1..40);
    let mut any_row = |_| {
        let (id, code) = (rng.gen_range(ids.clone()), rng.gen_range(codes.clone()));
        row(rng, id, code)
    };
    let rows: Vec<String> = (0..count).map(&mut any_row).collect();
    rows.join(", ")
}

/// The new values that an UPDATE may give each column.
const CHANGES: [(&str, &[&str]); 8] = [
    ("rank", &["rank + 1", "9", "NULL"]),
    ("id", &["id + 1", "id + 1000", "-id - 1"]),
    ("code", &["code + 2", "code + 5000", "NULL"]),
    ("owner", &["owner + 1", "7", "NULL"]),
    ("name", &["name || 'x'", "upper(name)", "NULL"]),
    ("amount", &["100 - amount", "amount + 7", "NULL"]),
    ("note", &["'the red fox'", "note || ' green green'", "NULL"]),
    ("tags", &["NULL", r#"CAST('{"color":"grey"}' AS JSONB)"#]),
];

fn assignments(rng: &mut StdRng) -> String {
    let count = rng.gen_range(1..4);
    let columns: Vec<_> = CHANGES.choose_multiple(rng, count).collect();
    let changes: Vec<String> = columns
        .into_iter()
        .map(|(column, values)| format!("{column} = {}", values.choose(rng).unwrap()))
        .collect();
    changes.join(", ")
}

fn key_range(rng: &mut StdRng) -> String {
    let from = rng.gen_range(-300..900);
    format!("id BETWEEN {from} AND {}", from + rng.gen_range(1..400))
}

fn predicate(rng: &mut StdRng) -> String {
    match rng.gen_range(0..9) {
        0..=2 => format!("id = {}", rng.gen_range(0..300)),
        3 | 4 => key_range(rng),
        5 => format!("owner = {}", rng.gen_range(0..13)),
        6 => format!("code > {}", rng.gen_range(-900..2_700)),
        7 => "amount > 50".into(),
        _ => "id % 3 = 0".into(),
    }
}

fn statement(rng: &mut StdRng) -> String {
    let insert = ITEMS.insert();
    match rng.gen_range(0..14) {
        0 => format!("{insert} VALUES {}", some_rows(rng, 0..2_000, 0..20_000)),
        1 => format!(
            "{insert} VALUES {} ON CONFLICT DO NOTHING",
            some_rows(rng, 0..2_000, 0..20_000)
        ),
        2 => format!(
            "{insert} VALUES {} ON CONFLICT (id) DO UPDATE \
             SET owner = excluded.owner, amount = items.amount + 1, note = excluded.note",
            some_rows(rng, 0..2_000, 0..20_000)
        ),
        3 | 4 => format!(
            "{insert} VALUES {} ON CONFLICT (code) DO UPDATE SET {} WHERE items.amount > 20",
            some_rows(rng, 10_000..90_000, 0..600),
            assignments(rng)
        ),
        5 => format!(
            "{insert} SELECT id + 5000, code + 50000, owner, name || id, amount, note, tags \
             FROM items WHERE {}",
            predicate(rng)
        ),
        6 | 7 => format!("DELETE FROM items WHERE {}", predicate(rng)),
        // The rows would stay as long as they are, were it not for the index.
        8 | 9 => {
            let column = ["owner", "rank"].choose(rng).unwrap();
            let range = key_range(rng);
            format!("UPDATE items SET {column} = {column} + 1 WHERE {range}")
        }
        _ => format!(
            "UPDATE items SET {} WHERE {}",
            assignments(rng),
            predicate(rng)
        ),
    }
}

fn execute(conn: &Connection<'_>, sql: &str, prepared: bool) -> Result<(), SqlError> {
    if prepared {
        conn.prepare(sql)?.execute(&[])?;
    } else {
        conn.execute(sql)?;
    }
    Ok(())
}

/// Runs several statements in one transaction, which the first one that fails takes back.
fn execute_all(conn: &Connection<'_>, all: &[String], prepared: bool) -> Result<(), SqlError> {
    if let [one] = all {
        return execute(conn, one, prepared);
    }
    run(conn, "BEGIN");
    let outcome = all.iter().try_for_each(|sql| execute(conn, sql, prepared));
    let end = ["ROLLBACK", "COMMIT"][usize::from(outcome.is_ok())];
    run(conn, end);
    outcome
}

#[test]
fn indexes_hold_what_building_them_from_the_rows_gives() {
    let mut changed = 0;
    for seed in 0..6 {
        let mut rng = StdRng::seed_from_u64(seed);
        let db = database();
        let conn = Connection::open(&db).unwrap();
        let tables = &[ITEMS, PARTS][..1 + seed as usize % 2];
        for table in tables {
            table.create(&conn, table.name);
        }
        let first: Vec<String> = (0..300).map(|id| row(&mut rng, id, id * 2)).collect();
        let first = format!("{} VALUES {}", ITEMS.insert(), first.join(", "));
        run(&conn, &first);
        if tables.len() == 2 {
            let parts = "SELECT id, 'part' || id % 40, id FROM items WHERE id % 4 > 0";
            run(&conn, &format!("{} {parts}", PARTS.insert()));
        }
        for table in tables {
            table.add_column(&conn, table.name);
            (0..table.indexes.len()).for_each(|at| table.create_index(&conn, table.name, at));
        }
        for round in 0..8 {
            let count = rng.gen_range(1..4);
            let statements: Vec<String> = (0..count).map(|_| statement(&mut rng)).collect();
            let outcome = execute_all(&conn, &statements, rng.gen());
            let context = format!("seed {seed}, round {round}, {outcome:?}: {statements:#?}");
            match outcome {
                Ok(()) => changed += 1,
                Err(SqlError::DuplicateKey | SqlError::UniqueViolation(_)) => {}
                Err(_) => panic!("{context}"),
            }
            for table in tables {
                table.check(&db, &conn, &context);
            }
        }
    }
    assert!(changed >= 24, "only {changed} of 48 rounds changed rows");
}

/// The index counts the documents whose positions run past what a posting can hold.
#[test]
fn one_statement_counts_all_documents_that_overflow_or_no_longer_do() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    DOCUMENTS.create(&conn, "documents");
    DOCUMENTS.create_index(&conn, "documents", 0);
    let long = [Value::Text("cat ".repeat(16_400).into())];
    let insert = "INSERT INTO documents VALUES (1, $1), (2, $1), (3, 'fox'), (4, $1), (5, 'red')";
    let swap = "UPDATE documents SET body = CASE WHEN id < 3 THEN 'fox' ELSE $1 END WHERE id < 5";
    for (sql, parameters) in [
        (insert, &long[..]),
        ("UPDATE documents SET body = body || ' runs'", &[]),
        (swap, &long),
        ("UPDATE documents SET id = id + 1", &[]),
        ("DELETE FROM documents WHERE id > 4", &[]),
    ] {
        conn.prepare(sql).unwrap().execute(parameters).unwrap();
        DOCUMENTS.check(&db, &conn, sql);
    }
}
