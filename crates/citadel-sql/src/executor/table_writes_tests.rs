use std::cell::RefCell;
use std::panic::{catch_unwind, AssertUnwindSafe};

use citadel::{Argon2Profile, Database, DatabaseBuilder};

use super::*;
use crate::Connection;

thread_local! {
    static AFTER_ROWS: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

/// Has the next statement do something between writing its rows and their index entries.
pub(in crate::executor) fn run_after_rows(action: impl FnOnce() + 'static) {
    AFTER_ROWS.with(|slot| *slot.borrow_mut() = Some(Box::new(action)));
}

pub(super) fn after_rows() {
    if let Some(action) = AFTER_ROWS.with(|slot| slot.borrow_mut().take()) {
        action();
    }
}

fn database(setup: &[&str]) -> Database {
    let db = DatabaseBuilder::new("")
        .passphrase(b"table-writes")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in setup {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    drop(conn);
    db
}

type Entries = Vec<(Vec<u8>, Vec<u8>)>;

fn stored(db: &Database, trees: &[Vec<u8>]) -> Vec<Entries> {
    let mut reader = db.begin_read();
    let mut entries_of = |tree: &Vec<u8>| {
        let mut entries = Entries::new();
        reader
            .table_for_each(tree, |key, value| {
                entries.push((key.to_vec(), value.to_vec()));
                Ok(())
            })
            .unwrap();
        entries
    };
    trees.iter().map(&mut entries_of).collect()
}

#[test]
fn a_statement_stopped_between_rows_and_entries_leaves_neither() {
    let db = database(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, code INTEGER)",
        "CREATE INDEX by_n ON t (n)",
        "CREATE UNIQUE INDEX by_code ON t (code)",
        "INSERT INTO t VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)",
    ]);
    let index = |name| TableSchema::index_table_name("t", name);
    let trees = [b"t".to_vec(), index("by_n"), index("by_code")];
    let before = stored(&db, &trees);
    for sql in [
        "UPDATE t SET n = n + 1, code = code + 100",
        "UPDATE t SET id = id + 1",
        "DELETE FROM t WHERE id > 1",
    ] {
        for (panics, explicit) in [(false, false), (false, true), (true, false), (true, true)] {
            let shape = format!("{sql}, panics: {panics}, explicit: {explicit}");
            let conn = Connection::open(&db).unwrap();
            let token = CancelToken::new();
            db.set_cancel(Some(token.clone()));
            if explicit {
                conn.execute("BEGIN").unwrap();
            }
            run_after_rows(move || {
                assert!(!panics, "stopped between rows and entries");
                token.cancel();
            });
            let outcome = catch_unwind(AssertUnwindSafe(|| conn.execute(sql)));
            db.set_cancel(None);
            match outcome {
                Ok(result) => assert!(
                    matches!(
                        result,
                        Err(SqlError::Storage(citadel_core::Error::Interrupted))
                    ),
                    "{shape}: {result:?}"
                ),
                Err(_) => assert!(panics, "{shape}"),
            }
            if explicit {
                assert!(conn.execute("COMMIT").is_err(), "{shape}");
            }
            drop(conn);
            assert_eq!(stored(&db, &trees), before, "{shape}");
        }
    }
}

#[test]
fn an_index_that_cannot_take_a_value_refuses_it_before_anything_is_written() {
    for index in [
        "CREATE INDEX by_share ON t (100 / n)",
        "CREATE UNIQUE INDEX by_share ON t (100 / n, id)",
        "CREATE INDEX large_shares ON t (id) WHERE 100 / n > 20",
    ] {
        let db = database(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
            index,
            "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)",
        ]);
        let conn = Connection::open(&db).unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("UPDATE t SET n = 7 WHERE id = 1").unwrap();
        let refused = conn.execute("UPDATE t SET n = n - 2, id = id + 10");
        assert!(matches!(refused, Err(SqlError::DivisionByZero)), "{index}");
        conn.execute("UPDATE t SET n = 8 WHERE id = 2").unwrap();
        conn.execute("COMMIT").unwrap();
        let rows = conn.query("SELECT id, n FROM t ORDER BY id").unwrap().rows;
        let expected = [(1, 7), (2, 8), (3, 3)].map(|(id, n)| [id, n].map(Value::Integer));
        assert_eq!(rows, expected, "{index}");
    }
}

#[test]
fn a_key_given_up_and_taken_again_is_replaced() {
    use BatchWrite::{Delete, Insert, Put};
    let write = |key: &'static str, write: BatchWrite<&'static str>| -> Write<'static> {
        let value = |value: &'static str| Cow::Borrowed(value.as_bytes());
        let write = match write {
            Delete => Delete,
            Insert(stored) => Insert(value(stored)),
            Put(stored) => Put(value(stored)),
        };
        (value(key), write)
    };
    let writes = [
        write("b", Insert("second")),
        write("d", Delete),
        write("c", Put("kept")),
        write("b", Delete),
        write("c", Delete),
        write("a", Insert("fresh")),
        write("b", Insert("first")),
    ];
    let expected = [
        write("a", Insert("fresh")),
        write("b", Put("first")),
        write("b", Insert("second")),
        write("c", Put("kept")),
        write("d", Delete),
    ];
    for cancel in [None, Some(&CancelToken::new())] {
        assert_eq!(in_key_order(writes.to_vec(), cancel).unwrap(), expected);
    }
}
