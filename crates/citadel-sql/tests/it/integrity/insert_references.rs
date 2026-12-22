//! The references of inserted rows are judged by what the whole statement leaves, its triggers
//! included. SQLite confirms each verdict and the rows behind it.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, SqlError, Value};

const TABLES: [&str; 6] = [
    "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
    "CREATE TABLE children (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES parents (id), \
     n INTEGER UNIQUE)",
    "CREATE TABLE nodes (id INTEGER PRIMARY KEY, up INTEGER REFERENCES nodes (id), \
     code INTEGER UNIQUE, up_code INTEGER REFERENCES nodes (code))",
    "CREATE TABLE source (id INTEGER PRIMARY KEY, up INTEGER)",
    "INSERT INTO parents VALUES (1), (2)",
    "INSERT INTO children VALUES (10, 1, 100)",
];

/// What else is there, the statement, and whether its rows may stay.
struct Case {
    setup: &'static [&'static str],
    statement: &'static str,
    accepted: bool,
}

const fn case(setup: &'static [&'static str], statement: &'static str, accepted: bool) -> Case {
    Case {
        setup,
        statement,
        accepted,
    }
}

const ROWS_OF_ONE_STATEMENT: &[Case] = &[
    case(
        &[],
        "INSERT INTO nodes (id, up) VALUES (1, 2), (2, NULL)",
        true,
    ),
    case(
        &[],
        "INSERT INTO nodes (id, up) VALUES (1, 2), (2, 3), (3, 1)",
        true,
    ),
    case(
        &[],
        "INSERT INTO nodes VALUES (1, 1, 7, 8), (2, NULL, 8, 7)",
        true,
    ),
    case(
        &["INSERT INTO source VALUES (1, 3), (2, 1), (3, NULL)"],
        "INSERT INTO nodes (id, up) SELECT id, up FROM source ORDER BY id",
        true,
    ),
    case(
        &[],
        "INSERT INTO nodes (id, up) VALUES (1, 2), (2, 9)",
        false,
    ),
    case(
        &[],
        "INSERT INTO nodes VALUES (1, NULL, 7, 9), (2, NULL, 8, 7)",
        false,
    ),
    case(
        &[],
        "INSERT INTO children VALUES (11, 1, 1), (12, 9, 2)",
        false,
    ),
];

const TRIGGERS: &[Case] = &[
    case(
        &["CREATE TRIGGER t BEFORE INSERT ON children FOR EACH ROW \
           BEGIN INSERT INTO parents VALUES (NEW.parent); END"],
        "INSERT INTO children VALUES (11, 5, 1), (12, 6, 2)",
        true,
    ),
    case(
        &["CREATE TRIGGER t AFTER INSERT ON children FOR EACH ROW \
           BEGIN INSERT INTO parents VALUES (NEW.parent); END"],
        "INSERT INTO children VALUES (11, 5, 1), (12, 6, 2)",
        true,
    ),
    case(
        &["CREATE TRIGGER t BEFORE INSERT ON children FOR EACH ROW \
           BEGIN DELETE FROM parents WHERE id = NEW.parent; END"],
        "INSERT INTO children VALUES (11, 2, 1)",
        false,
    ),
    case(
        &["CREATE TRIGGER t AFTER INSERT ON children FOR EACH ROW \
           WHEN NEW.parent = 9 BEGIN DELETE FROM children WHERE id = NEW.id; END"],
        "INSERT INTO children VALUES (11, 9, 1), (12, 2, 2)",
        true,
    ),
    case(
        &["CREATE TRIGGER t AFTER INSERT ON children FOR EACH ROW \
           BEGIN UPDATE children SET parent = 2 WHERE id = NEW.id; END"],
        "INSERT INTO children VALUES (11, 9, 1), (12, 8, 2)",
        true,
    ),
    case(
        &["CREATE TRIGGER t AFTER INSERT ON children FOR EACH ROW \
           BEGIN INSERT INTO parents VALUES (NEW.parent + 1); END"],
        "INSERT INTO children VALUES (11, 5, 1)",
        false,
    ),
];

/// A proposed row that is not inserted refers to nothing.
const CONFLICTS: &[Case] = &[
    case(
        &[],
        "INSERT INTO children VALUES (10, 9, 1) ON CONFLICT DO NOTHING",
        true,
    ),
    case(
        &[],
        "INSERT INTO children VALUES (11, 9, 100) ON CONFLICT (n) DO NOTHING",
        true,
    ),
    case(
        &[],
        "INSERT INTO children VALUES (11, 9, 1) ON CONFLICT DO NOTHING",
        false,
    ),
    case(
        &[],
        "INSERT INTO children VALUES (10, 9, 5) ON CONFLICT (id) DO UPDATE SET n = excluded.n",
        true,
    ),
    case(
        &[],
        "INSERT INTO children VALUES (11, 9, 100) ON CONFLICT (n) DO UPDATE SET n = 6",
        true,
    ),
    case(
        &[],
        "INSERT INTO children VALUES (10, 9, 5) ON CONFLICT (id) \
         DO UPDATE SET parent = excluded.parent",
        false,
    ),
    case(
        &[],
        "INSERT INTO children VALUES (11, 2, 1), (12, 9, 2) \
         ON CONFLICT (id) DO UPDATE SET n = excluded.n",
        false,
    ),
    case(
        &["INSERT INTO nodes (id, up) VALUES (1, NULL)"],
        "INSERT INTO nodes (id, up) VALUES (1, 9), (3, 2), (2, 1) \
         ON CONFLICT (id) DO UPDATE SET code = 4",
        true,
    ),
    case(
        &["INSERT INTO nodes (id, up) VALUES (1, NULL)"],
        "INSERT INTO nodes (id, up) VALUES (2, 1), (1, NULL) \
         ON CONFLICT (id) DO UPDATE SET id = 5",
        false,
    ),
];

const CONTENTS: [&str; 3] = [
    "SELECT * FROM parents ORDER BY id",
    "SELECT * FROM children ORDER BY id",
    "SELECT * FROM nodes ORDER BY id",
];

type Rows = Vec<Vec<Option<i64>>>;

/// How the statement reaches the writer.
#[derive(Clone, Copy, Debug)]
enum Run {
    Plain,
    Prepared,
    Transaction,
}

fn in_citadel(case: &Case, how: Run) -> (bool, Vec<Rows>) {
    let db = DatabaseBuilder::new("")
        .passphrase(b"insert-references")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in TABLES.iter().chain(case.setup) {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let outcome = match how {
        Run::Plain => conn.execute(case.statement).map(|_| ()),
        Run::Prepared => conn
            .prepare(case.statement)
            .and_then(|statement| statement.execute(&[]))
            .map(|_| ()),
        Run::Transaction => {
            conn.execute("BEGIN").unwrap();
            let outcome = conn.execute(case.statement).map(|_| ());
            let end = ["ROLLBACK", "COMMIT"][usize::from(outcome.is_ok())];
            conn.execute(end).unwrap();
            outcome
        }
    };
    if let Err(error) = &outcome {
        let refused = matches!(error, SqlError::ForeignKeyViolation(_));
        assert!(refused, "{}: {error}", case.statement);
    }
    let number = |value: &Value| match value {
        Value::Null => None,
        Value::Integer(number) => Some(*number),
        other => panic!("{other:?}"),
    };
    let contents = CONTENTS.map(|sql| {
        let rows = conn.query(sql).unwrap().rows;
        rows.iter()
            .map(|row| row.iter().map(number).collect())
            .collect()
    });
    (outcome.is_ok(), contents.to_vec())
}

fn in_sqlite(case: &Case) -> (bool, Vec<Rows>) {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch("PRAGMA foreign_keys = ON").unwrap();
    for sql in TABLES.iter().chain(case.setup) {
        conn.execute_batch(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let accepted = conn.execute_batch(case.statement).is_ok();
    let contents = CONTENTS.map(|sql| {
        let mut statement = conn.prepare(sql).unwrap();
        let columns = statement.column_count();
        let row = |row: &rusqlite::Row<'_>| (0..columns).map(|at| row.get(at)).collect();
        let rows = statement.query_map([], row).unwrap();
        rows.collect::<Result<Rows, _>>().unwrap()
    });
    (accepted, contents.to_vec())
}

fn check(cases: &[Case]) {
    for case in cases {
        let (accepted, contents) = in_sqlite(case);
        assert_eq!(accepted, case.accepted, "SQLite: {}", case.statement);
        for how in [Run::Plain, Run::Prepared, Run::Transaction] {
            let ours = in_citadel(case, how);
            let shape = format!("{how:?}: {:?} {}", case.setup, case.statement);
            assert_eq!(ours, (accepted, contents.clone()), "{shape}");
        }
    }
}

#[test]
fn rows_of_one_statement_may_refer_to_each_other_in_any_order() {
    check(ROWS_OF_ONE_STATEMENT);
}

#[test]
fn a_trigger_may_create_or_remove_what_a_row_refers_to() {
    check(TRIGGERS);
}

#[test]
fn a_proposed_row_that_is_not_inserted_refers_to_nothing() {
    check(CONFLICTS);
}

#[test]
fn a_row_whose_parent_cannot_come_any_more_is_refused_before_it_is_written() {
    let db = DatabaseBuilder::new("")
        .passphrase(b"insert-references")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in TABLES {
        conn.execute(sql).unwrap();
    }
    conn.execute("BEGIN").unwrap();
    for sql in [
        "INSERT INTO children VALUES (11, 9, 1)",
        "INSERT INTO children VALUES (11, 9, 1), (12, 1, 2)",
        "INSERT INTO nodes (id, up) VALUES (1, 9)",
    ] {
        let refused = conn.execute(sql);
        assert!(
            matches!(refused, Err(SqlError::ForeignKeyViolation(_))),
            "{sql}: {refused:?}"
        );
    }
    conn.execute("INSERT INTO children VALUES (11, 2, 1)")
        .unwrap();
    conn.execute("COMMIT").unwrap();
    let rows = conn.query("SELECT id FROM children").unwrap().rows;
    assert_eq!(rows, [10, 11].map(|id| [Value::Integer(id)]));
}
