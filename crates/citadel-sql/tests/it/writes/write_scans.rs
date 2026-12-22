//! An UPDATE or DELETE whose condition no key answers alone changes exactly the rows that
//! pass it, however it runs: plain or prepared, alone or inside a transaction, over a
//! table with or without an index.

use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, ExecutionResult, SqlError, Value};

/// A row of `ledger`.
#[derive(Clone, Debug, PartialEq)]
struct Entry {
    id: i64,
    amount: i64,
    note: Option<String>,
}

/// The hundred rows every database starts with: amounts 0 to 9 in turn, and no note on
/// every seventh row.
fn entries() -> Vec<Entry> {
    (0..100)
        .map(|id| Entry {
            id,
            amount: id % 10,
            note: (id % 7 != 0).then(|| format!("n{id}")),
        })
        .collect()
}

/// `ledger` with its hundred rows, after `more` has run.
fn database(more: &[&str]) -> citadel::Database {
    let db = DatabaseBuilder::new("")
        .passphrase(b"write-scan-test")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL, note TEXT)",
    )
    .unwrap();
    conn.execute("BEGIN").unwrap();
    for entry in entries() {
        let note = match entry.note {
            Some(note) => Value::Text(note.into()),
            None => Value::Null,
        };
        conn.execute_params(
            "INSERT INTO ledger VALUES ($1, $2, $3)",
            &[Value::Integer(entry.id), Value::Integer(entry.amount), note],
        )
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();
    for sql in more {
        conn.execute(sql).unwrap();
    }
    drop(conn);
    db
}

/// The rows of `ledger` in key order.
fn stored(conn: &Connection<'_>) -> Vec<Entry> {
    conn.query("SELECT id, amount, note FROM ledger ORDER BY id")
        .unwrap()
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [Value::Integer(id), Value::Integer(amount), note] => Entry {
                id: *id,
                amount: *amount,
                note: match note {
                    Value::Text(note) => Some(note.to_string()),
                    _ => None,
                },
            },
            other => panic!("unexpected row {other:?}"),
        })
        .collect()
}

/// Runs the write `sql` plain or prepared, alone or in a transaction it commits, and
/// answers what it reports and the rows it leaves.
fn run(
    db: &citadel::Database,
    sql: &str,
    prepared: bool,
    in_transaction: bool,
) -> (Result<ExecutionResult, SqlError>, Vec<Entry>) {
    let conn = Connection::open(db).unwrap();
    if in_transaction {
        conn.execute("BEGIN").unwrap();
    }
    let outcome = if prepared {
        conn.prepare(sql)
            .and_then(|statement| statement.execute(&[]))
            .map(ExecutionResult::RowsAffected)
    } else {
        conn.execute(sql)
    };
    if in_transaction {
        let end = if outcome.is_ok() {
            "COMMIT"
        } else {
            "ROLLBACK"
        };
        conn.execute(end).unwrap();
    }
    (outcome, stored(&conn))
}

/// A write, the rows it names and what it does to each: `None` deletes it.
type Write = (&'static str, fn(&Entry) -> bool, Option<fn(&mut Entry)>);

/// Asserts each write changes the rows it names, and no other, on a database made with
/// `more`, every way a write runs.
fn assert_writes(more: &[&str], writes: &[Write]) {
    for (sql, names, change) in writes {
        let mut expected = entries();
        let named = expected.iter().filter(|entry| names(entry)).count() as u64;
        match change {
            Some(change) => expected
                .iter_mut()
                .filter(|entry| names(entry))
                .for_each(change),
            None => expected.retain(|entry| !names(entry)),
        }
        for prepared in [false, true] {
            for in_transaction in [false, true] {
                let db = database(more);
                let (outcome, left) = run(&db, sql, prepared, in_transaction);
                let ways = format!("{sql}, prepared={prepared}, in a transaction={in_transaction}");
                assert!(
                    matches!(outcome, Ok(ExecutionResult::RowsAffected(rows)) if rows == named),
                    "{ways}: {outcome:?}, expected {named} rows"
                );
                assert_eq!(left, expected, "{ways}");
            }
        }
    }
}

fn add_hundred(entry: &mut Entry) {
    entry.amount += 100;
}

fn rename(entry: &mut Entry) {
    entry.note = Some("a note long enough to move the row out of its place".into());
}

/// Updates and deletes by conditions over `ledger`: one its stored bytes answer, one that
/// needs its columns decoded, a key range with a further condition, comparisons with a
/// missing note and with NULL, and a condition over the very column the update changes.
const WRITES: [Write; 14] = [
    (
        "UPDATE ledger SET amount = amount + 100 WHERE amount = 3",
        |entry| entry.amount == 3,
        Some(add_hundred),
    ),
    (
        "UPDATE ledger SET amount = amount + 100 WHERE amount + 0 = 3",
        |entry| entry.amount == 3,
        Some(add_hundred),
    ),
    (
        "UPDATE ledger SET amount = amount + 100 WHERE id >= 20 AND id < 60 AND amount = 3",
        |entry| (20..60).contains(&entry.id) && entry.amount == 3,
        Some(add_hundred),
    ),
    (
        "UPDATE ledger SET amount = amount + 100 WHERE note IS NULL",
        |entry| entry.note.is_none(),
        Some(add_hundred),
    ),
    (
        "UPDATE ledger SET amount = amount + 100 WHERE note = NULL",
        |_| false,
        Some(add_hundred),
    ),
    (
        "UPDATE ledger SET amount = amount + 100 WHERE amount < 5",
        |entry| entry.amount < 5,
        Some(add_hundred),
    ),
    (
        "UPDATE ledger SET note = 'a note long enough to move the row out of its place' \
         WHERE amount = 3",
        |entry| entry.amount == 3,
        Some(rename),
    ),
    (
        "UPDATE ledger SET note = 'a note long enough to move the row out of its place' \
         WHERE id > 90 AND note IS NULL",
        |entry| entry.id > 90 && entry.note.is_none(),
        Some(rename),
    ),
    (
        "DELETE FROM ledger WHERE amount = 3",
        |entry| entry.amount == 3,
        None,
    ),
    (
        "DELETE FROM ledger WHERE amount + 0 = 3",
        |entry| entry.amount == 3,
        None,
    ),
    (
        "DELETE FROM ledger WHERE id >= 20 AND id < 60 AND amount = 3",
        |entry| (20..60).contains(&entry.id) && entry.amount == 3,
        None,
    ),
    (
        "DELETE FROM ledger WHERE note IS NULL",
        |entry| entry.note.is_none(),
        None,
    ),
    ("DELETE FROM ledger WHERE note = NULL", |_| false, None),
    (
        "DELETE FROM ledger WHERE note = 'n15' OR amount = 9",
        |entry| entry.note.as_deref() == Some("n15") || entry.amount == 9,
        None,
    ),
];

#[test]
fn a_write_by_a_condition_no_key_answers_changes_the_rows_that_pass_it() {
    assert_writes(&[], &WRITES);
}

#[test]
fn a_write_over_an_indexed_table_changes_the_rows_that_pass_its_condition() {
    assert_writes(&["CREATE INDEX ledger_note ON ledger (note)"], &WRITES);
}

#[test]
fn a_write_tests_a_column_added_later_on_the_rows_older_than_it() {
    // The hundred rows are older than `tag` and read its default; three rows are newer.
    let more = [
        "ALTER TABLE ledger ADD COLUMN tag INTEGER DEFAULT 5",
        "INSERT INTO ledger VALUES (100, 0, 'new', 6), (101, 1, 'new', 6), (102, 2, 'new', NULL)",
    ];
    let newer = |id: i64, amount: i64| Entry {
        id,
        amount,
        note: Some("new".into()),
    };
    let with_newer = |mut rows: Vec<Entry>, newer_rows: &[Entry]| -> Vec<Entry> {
        rows.extend_from_slice(newer_rows);
        rows
    };
    let all_newer = [newer(100, 0), newer(101, 1), newer(102, 2)];
    let two_changed = [newer(100, 100), newer(101, 101), newer(102, 2)];
    let hundred_more: Vec<Entry> = entries()
        .into_iter()
        .map(|mut entry| {
            entry.amount += 100;
            entry
        })
        .collect();
    // A write, how many rows it changes and the rows it leaves.
    let writes = [
        (
            "UPDATE ledger SET amount = amount + 100 WHERE tag = 5",
            100,
            with_newer(hundred_more.clone(), &all_newer),
        ),
        (
            "UPDATE ledger SET amount = amount + 100 WHERE tag + 0 = 5",
            100,
            with_newer(hundred_more, &all_newer),
        ),
        (
            "UPDATE ledger SET amount = amount + 100 WHERE tag = 6",
            2,
            with_newer(entries(), &two_changed),
        ),
        ("DELETE FROM ledger WHERE tag = 5", 100, all_newer.to_vec()),
        (
            "DELETE FROM ledger WHERE tag IS NULL",
            1,
            with_newer(entries(), &all_newer[..2]),
        ),
    ];
    for (sql, changed, expected) in &writes {
        for prepared in [false, true] {
            for in_transaction in [false, true] {
                let db = database(&more);
                let (outcome, left) = run(&db, sql, prepared, in_transaction);
                let ways = format!("{sql}, prepared={prepared}, in a transaction={in_transaction}");
                assert!(
                    matches!(outcome, Ok(ExecutionResult::RowsAffected(rows)) if rows == *changed),
                    "{ways}: {outcome:?}"
                );
                assert_eq!(&left, expected, "{ways}");
            }
        }
    }
}

#[test]
fn a_write_that_returns_its_rows_names_the_ones_that_pass_its_condition() {
    let ids = |result: ExecutionResult| -> Vec<i64> {
        match result {
            ExecutionResult::Query(rows) => rows
                .rows
                .iter()
                .map(|row| match row[0] {
                    Value::Integer(id) => id,
                    ref other => panic!("unexpected id {other:?}"),
                })
                .collect(),
            other => panic!("expected rows: {other:?}"),
        }
    };
    let threes: Vec<i64> = (3..100).step_by(10).collect();
    for sql in [
        "DELETE FROM ledger WHERE amount = 3 RETURNING id",
        "UPDATE ledger SET amount = 0 WHERE amount + 0 = 3 RETURNING id",
    ] {
        let db = database(&[]);
        let conn = Connection::open(&db).unwrap();
        let mut returned = ids(conn.execute(sql).unwrap());
        returned.sort_unstable();
        assert_eq!(returned, threes, "{sql}");
    }
}

#[test]
fn a_write_whose_condition_fails_on_a_row_changes_nothing() {
    // Twice two to the sixty-second power is past the greatest integer: the condition
    // overflows on the first row whose amount is two.
    for sql in [
        "UPDATE ledger SET amount = 0 WHERE amount * 4611686018427387904 > 0",
        "DELETE FROM ledger WHERE amount * 4611686018427387904 > 0",
    ] {
        for prepared in [false, true] {
            for in_transaction in [false, true] {
                let db = database(&[]);
                let (outcome, left) = run(&db, sql, prepared, in_transaction);
                let ways = format!("{sql}, prepared={prepared}, in a transaction={in_transaction}");
                assert!(outcome.is_err(), "{ways}: {outcome:?}");
                assert_eq!(left, entries(), "{ways}");
            }
        }
    }
}
