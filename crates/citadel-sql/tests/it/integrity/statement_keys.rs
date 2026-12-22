//! Statements whose rows take each other's keys or refer to each other. What counts is the
//! rows a statement leaves, not the order in which it reaches them.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_core::MAX_KEY_SIZE;
use citadel_sql::{Connection, ExecutionResult, SqlError, TableSchema, Value};

fn database<S: AsRef<str>>(setup: &[S]) -> Database {
    let db = DatabaseBuilder::new("")
        .passphrase(b"statement-keys")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in setup.iter().map(AsRef::as_ref) {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    drop(conn);
    db
}

/// The ways a statement reaches the writer.
#[derive(Clone, Copy, Debug)]
enum Run {
    Plain,
    Prepared,
    Transaction,
}

const RUNS: [Run; 3] = [Run::Plain, Run::Prepared, Run::Transaction];

fn change(conn: &Connection<'_>, run: Run, sql: &str) -> Result<u64, SqlError> {
    let affected = |result| match result {
        ExecutionResult::RowsAffected(n) => n,
        other => panic!("{sql}: {other:?}"),
    };
    match run {
        Run::Plain => conn.execute(sql).map(affected),
        Run::Prepared => conn.prepare(sql)?.execute(&[]),
        Run::Transaction => {
            conn.execute("BEGIN").unwrap();
            let outcome = conn.execute(sql).map(affected);
            conn.execute(match outcome {
                Ok(_) => "COMMIT",
                Err(_) => "ROLLBACK",
            })
            .unwrap();
            outcome
        }
    }
}

/// The rows of a query, their values parted by commas and the rows by spaces.
fn rows(conn: &Connection<'_>, sql: &str) -> String {
    let show = |value: &Value| match value {
        Value::Null => "-".to_string(),
        other => other.to_string(),
    };
    let result = conn.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let lines = result
        .rows
        .iter()
        .map(|row| row.iter().map(show).collect::<Vec<_>>().join(","));
    lines.collect::<Vec<_>>().join(" ")
}

fn index_entries(db: &Database, table: &str, index: &str) -> usize {
    let mut entries = 0;
    db.begin_read()
        .table_for_each(&TableSchema::index_table_name(table, index), |_, _| {
            entries += 1;
            Ok(())
        })
        .unwrap();
    entries
}

const NUMBERED: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, label TEXT)",
    "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
];
const PAIRS: &[&str] = &[
    "CREATE TABLE t (g INTEGER, h INTEGER, label TEXT, PRIMARY KEY (g, h))",
    "INSERT INTO t VALUES (1, 1, 'a'), (1, 2, 'b'), (2, 1, 'c')",
];
const NAMES: &[&str] = &[
    "CREATE TABLE t (name TEXT COLLATE NOCASE PRIMARY KEY, label TEXT)",
    "INSERT INTO t VALUES ('Ann', 'a'), ('bob', 'b')",
];
const CODES: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, code INTEGER, label TEXT)",
    "CREATE UNIQUE INDEX by_code ON t (code)",
    "INSERT INTO t VALUES (1, 10, 'a'), (2, 11, 'b'), (3, NULL, 'c'), (4, 12, 'd')",
];
const LIVE_CODES: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, code INTEGER, live INTEGER, label TEXT)",
    "CREATE UNIQUE INDEX by_code ON t (code) WHERE live = 1",
    "INSERT INTO t VALUES (1, 5, 0, 'a'), (2, 5, 1, 'b'), (3, 6, 1, 'c')",
];
const FOLDED_NAMES: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, label TEXT)",
    "CREATE UNIQUE INDEX by_name ON t (LOWER(name))",
    "INSERT INTO t VALUES (1, 'x', 'a'), (2, 'y', 'b')",
];

#[test]
fn rows_of_one_update_take_each_others_keys() {
    let swap_names = "UPDATE t SET name = CASE label WHEN 'a' THEN 'BOB' ELSE 'ann' END";
    let swap_folded = "UPDATE t SET name = CASE name WHEN 'x' THEN 'Y' ELSE 'X' END";
    for (setup, update, changed, expected) in [
        (NUMBERED, "UPDATE t SET id = id + 1", 3, "2,a 3,b 4,c"),
        (NUMBERED, "UPDATE t SET id = id - 1", 3, "0,a 1,b 2,c"),
        (NUMBERED, "UPDATE t SET id = 4 - id", 3, "3,a 2,b 1,c"),
        (
            NUMBERED,
            "UPDATE t SET id = id + 1 WHERE label > 'a'",
            2,
            "1,a 3,b 4,c",
        ),
        (PAIRS, "UPDATE t SET h = h + 1", 3, "1,2,a 1,3,b 2,2,c"),
        (PAIRS, "UPDATE t SET g = h, h = g", 3, "1,1,a 2,1,b 1,2,c"),
        (NAMES, swap_names, 2, "BOB,a ann,b"),
        (
            CODES,
            "UPDATE t SET code = code + 1",
            4,
            "1,11,a 2,12,b 3,-,c 4,13,d",
        ),
        (
            CODES,
            "UPDATE t SET code = 22 - code",
            4,
            "1,12,a 2,11,b 3,-,c 4,10,d",
        ),
        (
            CODES,
            "UPDATE t SET id = id + 1, code = code + 1",
            4,
            "2,11,a 3,12,b 4,-,c 5,13,d",
        ),
        (
            LIVE_CODES,
            "UPDATE t SET live = 1 - live",
            3,
            "1,5,1,a 2,5,0,b 3,6,0,c",
        ),
        (FOLDED_NAMES, swap_folded, 2, "1,Y,a 2,X,b"),
    ] {
        for run in RUNS {
            let db = database(setup);
            let conn = Connection::open(&db).unwrap();
            let outcome = change(&conn, run, update);
            assert_eq!(
                outcome.unwrap_or_else(|e| panic!("{run:?}: {update}: {e}")),
                changed
            );
            assert_eq!(
                rows(&conn, "SELECT * FROM t ORDER BY label"),
                expected,
                "{run:?}: {update}"
            );
        }
    }
}

#[test]
fn an_index_follows_the_rows_that_take_each_others_keys() {
    for (setup, index, update, entries, lookup, expected) in [
        (
            CODES,
            "by_code",
            "UPDATE t SET id = id + 1, code = 22 - code",
            4,
            "SELECT id, label FROM t WHERE code IN (10, 11, 12) ORDER BY code",
            "5,d 3,b 2,a",
        ),
        (
            LIVE_CODES,
            "by_code",
            "UPDATE t SET live = 1 - live",
            1,
            "SELECT id, label FROM t WHERE code = 5 AND live = 1",
            "1,a",
        ),
        (
            FOLDED_NAMES,
            "by_name",
            "UPDATE t SET name = CASE name WHEN 'x' THEN 'Y' ELSE 'X' END",
            2,
            "SELECT id, label FROM t WHERE LOWER(name) = 'x'",
            "2,b",
        ),
    ] {
        for run in RUNS {
            let db = database(setup);
            let conn = Connection::open(&db).unwrap();
            change(&conn, run, update).unwrap_or_else(|e| panic!("{run:?}: {update}: {e}"));
            assert_eq!(rows(&conn, lookup), expected, "{run:?}: {update}");
            assert_eq!(index_entries(&db, "t", index), entries, "{run:?}: {update}");
        }
    }
}

#[test]
fn a_key_two_rows_end_with_is_still_a_duplicate() {
    let folded_alike = "UPDATE t SET name = CASE label WHEN 'a' THEN 'cy' ELSE 'CY' END";
    for (setup, update, index) in [
        (NUMBERED, "UPDATE t SET id = id + 1 WHERE id < 3", None),
        (NUMBERED, "UPDATE t SET id = id / 2", None),
        (NUMBERED, "UPDATE t SET id = 5", None),
        (NAMES, "UPDATE t SET name = 'cy'", None),
        (NAMES, folded_alike, None),
        (
            CODES,
            "UPDATE t SET code = code + 1 WHERE code < 12",
            Some("by_code"),
        ),
        (CODES, "UPDATE t SET code = 7", Some("by_code")),
        (LIVE_CODES, "UPDATE t SET live = 1", Some("by_code")),
        (FOLDED_NAMES, "UPDATE t SET name = 'x'", Some("by_name")),
    ] {
        for run in RUNS {
            let db = database(setup);
            let conn = Connection::open(&db).unwrap();
            let before = rows(&conn, "SELECT * FROM t ORDER BY label");
            let error = change(&conn, run, update).unwrap_err();
            let expected = match (&error, index) {
                (SqlError::DuplicateKey, None) => true,
                (SqlError::UniqueViolation(name), Some(index)) => name == index,
                _ => false,
            };
            assert!(expected, "{run:?}: {update}: {error:?}");
            assert_eq!(
                rows(&conn, "SELECT * FROM t ORDER BY label"),
                before,
                "{run:?}: {update}"
            );
        }
    }
}

#[test]
fn returning_lists_the_rows_in_the_order_the_statement_reads_them() {
    let db = database(NUMBERED);
    let conn = Connection::open(&db).unwrap();
    assert_eq!(
        rows(
            &conn,
            "UPDATE t SET id = 4 - id RETURNING old.id, new.id, label"
        ),
        "1,3,a 2,2,b 3,1,c"
    );
}

#[test]
fn a_long_run_of_keys_moves_by_one() {
    let db =
        database(&["CREATE TABLE t (id INTEGER PRIMARY KEY, code INTEGER UNIQUE, label TEXT)"]);
    let conn = Connection::open(&db).unwrap();
    conn.execute("BEGIN").unwrap();
    let insert = conn.prepare("INSERT INTO t VALUES ($1, $1, $2)").unwrap();
    for id in 1..=3000 {
        let label = Value::Text(format!("{id:0150}").as_str().into());
        insert.execute(&[Value::Integer(id), label]).unwrap();
    }
    conn.execute("COMMIT").unwrap();
    for run in RUNS {
        let update = "UPDATE t SET id = id + 1, code = code - 1";
        assert_eq!(change(&conn, run, update).unwrap(), 3000, "{run:?}");
    }
    assert_eq!(
        rows(
            &conn,
            "SELECT COUNT(*), MIN(id), MAX(id), MIN(code), MAX(code) FROM t"
        ),
        "3000,4,3003,-2,2997"
    );
    let kept = "SELECT COUNT(*) FROM t WHERE CAST(label AS INTEGER) = id - 3 AND code = id - 6";
    assert_eq!(rows(&conn, kept), "3000");
    for code in [-2, 0, 1234, 2997] {
        let id = format!("SELECT id FROM t WHERE code = {code}");
        assert_eq!(rows(&conn, &id), (code + 6).to_string());
    }
}

/// Parents 1, 2 and 3 with the labels a, b and c, and a child table made by the given statement.
fn family(child: &str, children: &str) -> [String; 4] {
    [
        "CREATE TABLE parent (id INTEGER PRIMARY KEY, code INTEGER UNIQUE, label TEXT)".into(),
        "INSERT INTO parent VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')".into(),
        child.into(),
        children.into(),
    ]
}

#[test]
fn children_follow_their_own_parent_when_parents_take_each_others_keys() {
    let many = "INSERT INTO child VALUES (10, 1, 'a'), (20, 2, 'b'), (30, 3, 'c'), (31, 3, 'c')";
    let one = "INSERT INTO child VALUES (10, 1, 'a'), (20, 2, 'b'), (30, 3, 'c')";
    for key in ["id", "code"] {
        let reference = format!("REFERENCES parent({key}) ON UPDATE CASCADE");
        for (columns, children, count) in [
            (
                format!("id INTEGER PRIMARY KEY, p INTEGER {reference}"),
                many,
                4,
            ),
            (
                format!("id INTEGER PRIMARY KEY, p INTEGER UNIQUE {reference}"),
                one,
                3,
            ),
            (
                format!("id INTEGER, p INTEGER PRIMARY KEY {reference}"),
                one,
                3,
            ),
        ] {
            let child = format!("CREATE TABLE child ({columns}, label TEXT)");
            for moved in ["{key} + 1", "4 - {key}", "{key} + 10"] {
                let moved = moved.replace("{key}", key);
                let update = format!("UPDATE parent SET {key} = {moved}");
                for run in RUNS {
                    let db = database(&family(&child, children));
                    let conn = Connection::open(&db).unwrap();
                    let changed = change(&conn, run, &update);
                    assert_eq!(
                        changed.unwrap_or_else(|e| panic!("{run:?}: {child}: {update}: {e}")),
                        3
                    );
                    let followed = format!(
                        "SELECT COUNT(*) FROM child JOIN parent \
                         ON parent.{key} = child.p AND parent.label = child.label"
                    );
                    assert_eq!(
                        rows(&conn, &followed),
                        count.to_string(),
                        "{run:?}: {child}: {update}: {}",
                        rows(&conn, "SELECT p, label FROM child ORDER BY id")
                    );
                }
            }
        }
    }
}

#[test]
fn each_action_judges_the_keys_the_statement_leaves() {
    let shift = "UPDATE parent SET id = id + 1";
    let swap = "UPDATE parent SET id = 4 - id";
    for (action, update, expected) in [
        ("SET NULL", shift, Some("10,- 20,- 30,-")),
        ("SET NULL", swap, Some("10,- 20,2 30,-")),
        ("SET DEFAULT", swap, Some("10,2 20,2 30,2")),
        ("NO ACTION", swap, Some("10,1 20,2 30,3")),
        ("NO ACTION", shift, None),
        ("RESTRICT", swap, None),
    ] {
        let child = format!(
            "CREATE TABLE child (id INTEGER PRIMARY KEY, \
             p INTEGER DEFAULT 2 REFERENCES parent(id) ON UPDATE {action})"
        );
        for run in RUNS {
            let children = "INSERT INTO child VALUES (10, 1), (20, 2), (30, 3)";
            let db = database(&family(&child, children));
            let conn = Connection::open(&db).unwrap();
            let outcome = change(&conn, run, update);
            let refused = matches!(outcome, Err(SqlError::ForeignKeyViolation(_)));
            assert_eq!(
                refused,
                expected.is_none(),
                "{run:?}: {action}: {update}: {outcome:?}"
            );
            assert_eq!(outcome.is_ok(), expected.is_some(), "{outcome:?}");
            assert_eq!(
                rows(&conn, "SELECT id, p FROM child ORDER BY id"),
                expected.unwrap_or("10,1 20,2 30,3"),
                "{run:?}: {action}: {update}"
            );
        }
    }
}

/// Three rows that refer to each other: a to c, b to a, and c to none.
fn nodes(actions: &str) -> [String; 2] {
    [
        format!(
            "CREATE TABLE nodes (id INTEGER PRIMARY KEY, \
             p INTEGER REFERENCES nodes(id) {actions}, label TEXT)"
        ),
        "INSERT INTO nodes VALUES (3, NULL, 'c'), (1, 3, 'a'), (2, 1, 'b')".into(),
    ]
}

#[test]
fn rows_that_refer_to_each_other_move_together() {
    let shifted = Some("2,4,a 3,2,b 4,-,c");
    let moved = Some("11,13,a 12,11,b 13,-,c");
    for (action, assignments, expected) in [
        ("CASCADE", "id = id + 1", shifted),
        ("CASCADE", "id = 4 - id", Some("3,1,a 2,3,b 1,-,c")),
        ("CASCADE", "id = id + 10", moved),
        ("CASCADE", "id = id + 1, p = p + 1", shifted),
        ("CASCADE", "id = id + 10, p = p + 10", moved),
        ("SET NULL", "id = id + 1", Some("2,-,a 3,-,b 4,-,c")),
        ("SET NULL", "id = id + 1, p = p + 1", shifted),
        ("NO ACTION", "id = id + 1, p = p + 1", shifted),
        ("NO ACTION", "id = id + 10, p = p + 10", moved),
        ("NO ACTION", "id = 4 - id", Some("3,3,a 2,1,b 1,-,c")),
        ("NO ACTION", "id = id + 1", None),
        ("NO ACTION", "id = id + 1, p = p + 2", None),
        ("RESTRICT", "id = id + 1, p = p + 1", shifted),
        ("RESTRICT", "id = id + 1", None),
    ] {
        let update = format!("UPDATE nodes SET {assignments}");
        for run in RUNS {
            let db = database(&nodes(&format!("ON UPDATE {action}")));
            let conn = Connection::open(&db).unwrap();
            let outcome = change(&conn, run, &update);
            let refused = matches!(outcome, Err(SqlError::ForeignKeyViolation(_)));
            assert_eq!(
                refused,
                expected.is_none(),
                "{run:?}: {action}: {update}: {outcome:?}"
            );
            assert_eq!(outcome.is_ok(), expected.is_some(), "{outcome:?}");
            assert_eq!(
                rows(&conn, "SELECT id, p, label FROM nodes ORDER BY label"),
                expected.unwrap_or("1,3,a 2,1,b 3,-,c"),
                "{run:?}: {action}: {update}"
            );
        }
    }
}

const TRIGGER_LOG: &[&str] = &[
    "CREATE TABLE log (n INTEGER PRIMARY KEY, event TEXT, held INTEGER, total INTEGER)",
    "CREATE TRIGGER before_t BEFORE UPDATE ON t FOR EACH ROW BEGIN \
     INSERT INTO log VALUES ((SELECT COUNT(*) FROM log), 'before ' || OLD.label, \
     (SELECT COUNT(*) FROM t), (SELECT SUM(id) FROM t)); END",
    "CREATE TRIGGER after_t AFTER UPDATE ON t FOR EACH ROW BEGIN \
     INSERT INTO log VALUES ((SELECT COUNT(*) FROM log), 'after ' || OLD.label, \
     (SELECT COUNT(*) FROM t), (SELECT SUM(id) FROM t)); END",
];

/// Row triggers run around each row. Rows that take each other's keys change as one, and no
/// trigger ever finds the table without one of them.
#[test]
fn row_triggers_never_see_a_row_between_two_keys() {
    for (update, expected) in [
        (
            "UPDATE t SET id = id + 1",
            "before a,3,6 before b,3,6 before c,3,6 after a,3,9 after b,3,9 after c,3,9",
        ),
        (
            "UPDATE t SET id = id + 10",
            "before a,3,6 after a,3,16 before b,3,16 after b,3,26 before c,3,26 after c,3,36",
        ),
    ] {
        for run in RUNS {
            let db = database(&[NUMBERED, TRIGGER_LOG].concat());
            let conn = Connection::open(&db).unwrap();
            let outcome = change(&conn, run, update);
            assert_eq!(
                outcome.unwrap_or_else(|e| panic!("{run:?}: {update}: {e}")),
                3
            );
            assert_eq!(
                rows(&conn, "SELECT event, held, total FROM log ORDER BY n"),
                expected,
                "{run:?}: {update}"
            );
        }
    }
}

#[test]
fn a_unique_value_passes_between_rows_that_fire_row_triggers() {
    let log = [
        "CREATE TABLE log (label TEXT PRIMARY KEY, code INTEGER)",
        "CREATE TRIGGER moved AFTER UPDATE ON t FOR EACH ROW BEGIN \
         INSERT INTO log VALUES (OLD.label, NEW.code); END",
    ];
    for run in RUNS {
        let db = database(&[CODES, &log].concat());
        let conn = Connection::open(&db).unwrap();
        let changed = change(&conn, run, "UPDATE t SET code = 22 - code");
        assert_eq!(changed.unwrap_or_else(|e| panic!("{run:?}: {e}")), 4);
        for table in ["t", "log"] {
            let sql = format!("SELECT label, code FROM {table} ORDER BY label");
            assert_eq!(rows(&conn, &sql), "a,12 b,11 c,- d,10", "{run:?}: {table}");
        }
    }
}

#[test]
fn a_before_trigger_changes_a_row_only_until_the_rows_own_turn() {
    let meddle = |turn: i64, target: i64| {
        format!(
            "CREATE TRIGGER meddle BEFORE UPDATE OF id ON t FOR EACH ROW WHEN OLD.id = {turn} \
             BEGIN UPDATE t SET label = 'x' WHERE id = {target}; END"
        )
    };
    let setup = |trigger: String| [NUMBERED[0].to_string(), NUMBERED[1].to_string(), trigger];
    for run in RUNS {
        let db = database(&setup(meddle(1, 2)));
        let conn = Connection::open(&db).unwrap();
        assert_eq!(change(&conn, run, "UPDATE t SET id = id + 1").unwrap(), 3);
        assert_eq!(rows(&conn, "SELECT * FROM t ORDER BY id"), "2,a 3,x 4,c");

        let db = database(&setup(meddle(2, 1)));
        let conn = Connection::open(&db).unwrap();
        let error = change(&conn, run, "UPDATE t SET id = id + 1").unwrap_err();
        assert!(matches!(error, SqlError::Unsupported(_)), "{error:?}");
        assert_eq!(rows(&conn, "SELECT * FROM t ORDER BY id"), "1,a 2,b 3,c");
    }
}

/// The reference is a part of the key, so the cascade of the first row moves the second one
/// to another key before the statement comes to it.
#[test]
fn an_update_reaches_the_rows_its_own_cascade_moves() {
    let tree = [
        "CREATE TABLE tree (p INTEGER REFERENCES tree(id) ON UPDATE CASCADE, \
         id INTEGER UNIQUE, label TEXT, PRIMARY KEY (p, id))",
        "INSERT INTO tree VALUES (1, 1, 'a')",
        "INSERT INTO tree VALUES (1, 2, 'b')",
        "INSERT INTO tree VALUES (2, 3, 'c')",
    ];
    let trigger = [
        "CREATE TABLE log (label TEXT PRIMARY KEY)",
        "CREATE TRIGGER moved AFTER UPDATE OF id ON tree FOR EACH ROW BEGIN \
         INSERT INTO log VALUES (OLD.label); END",
    ];
    for with_trigger in [false, true] {
        for run in RUNS {
            let mut setup = tree.to_vec();
            if with_trigger {
                setup.extend(trigger);
            }
            let db = database(&setup);
            let conn = Connection::open(&db).unwrap();
            assert_eq!(
                change(&conn, run, "UPDATE tree SET id = id + 10").unwrap(),
                3
            );
            assert_eq!(
                rows(&conn, "SELECT p, id, label FROM tree ORDER BY label"),
                "11,11,a 11,12,b 12,13,c",
                "{run:?}, trigger {with_trigger}"
            );
            if with_trigger {
                assert_eq!(rows(&conn, "SELECT label FROM log ORDER BY label"), "a b c");
            }
        }
        let mut setup = tree.to_vec();
        if with_trigger {
            setup.extend(trigger);
        }
        let db = database(&setup);
        let conn = Connection::open(&db).unwrap();
        assert_eq!(
            rows(
                &conn,
                "UPDATE tree SET id = id + 10 RETURNING label, old.id, p, id"
            ),
            "a,1,11,11 b,2,11,12 c,3,12,13",
            "trigger {with_trigger}"
        );
    }
}

/// The reference is the key, so the cascade gives each row the key the other one had.
#[test]
fn returning_finds_the_rows_whose_cascade_swaps_their_keys() {
    let db = database(&[
        "CREATE TABLE t (p INTEGER PRIMARY KEY REFERENCES t(code) ON UPDATE CASCADE, \
         code INTEGER UNIQUE, label TEXT)",
        "INSERT INTO t VALUES (1, 1, 'a')",
        "INSERT INTO t VALUES (2, 2, 'b')",
    ]);
    let conn = Connection::open(&db).unwrap();
    assert_eq!(
        rows(
            &conn,
            "UPDATE t SET code = 3 - code RETURNING label, p, code"
        ),
        "a,2,2 b,1,1"
    );
    assert_eq!(
        rows(&conn, "SELECT label, p, code FROM t ORDER BY label"),
        "a,2,2 b,1,1"
    );
}

/// SET reads each row as the statement found it, not as its own cascades leave it on the way.
#[test]
fn a_row_trigger_does_not_change_what_an_update_computes() {
    let to_itself = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, label TEXT, \
         other INTEGER REFERENCES t(id) ON UPDATE CASCADE)",
        "INSERT INTO t VALUES (1, 'a', NULL), (2, 'b', 1)",
        "UPDATE t SET other = 2 WHERE id = 1",
    ];
    let through_a_second_table = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, label TEXT)",
        "CREATE TABLE bridge (id INTEGER PRIMARY KEY REFERENCES t(id) ON UPDATE CASCADE)",
        "ALTER TABLE t ADD COLUMN other INTEGER REFERENCES bridge(id) ON UPDATE CASCADE",
        "INSERT INTO t VALUES (1, 'a', NULL), (2, 'b', NULL)",
        "INSERT INTO bridge VALUES (1), (2)",
        "UPDATE t SET other = 3 - id",
    ];
    let trigger = [
        "CREATE TABLE log (label TEXT PRIMARY KEY)",
        "CREATE TRIGGER moved AFTER UPDATE OF id ON t FOR EACH ROW BEGIN \
         INSERT INTO log VALUES (OLD.label); END",
    ];
    for tables in [&to_itself[..], &through_a_second_table[..]] {
        for with_trigger in [false, true] {
            let mut setup = tables.to_vec();
            if with_trigger {
                setup.extend(trigger);
            }
            for run in RUNS {
                let db = database(&setup);
                let conn = Connection::open(&db).unwrap();
                let update = "UPDATE t SET id = id + 10, label = label || other";
                assert_eq!(change(&conn, run, update).unwrap(), 2);
                assert_eq!(
                    rows(&conn, "SELECT id, label, other FROM t ORDER BY id"),
                    "11,a2,12 12,b1,11",
                    "{run:?}, trigger {with_trigger}: {tables:?}"
                );
            }
        }
    }
}

/// Whether a parent or its child comes first, the statement removes both and says so.
#[test]
fn a_delete_counts_every_row_it_names() {
    let log = [
        "CREATE TABLE log (label TEXT PRIMARY KEY)",
        "CREATE TRIGGER gone AFTER DELETE ON nodes FOR EACH ROW BEGIN \
         INSERT INTO log VALUES (OLD.label); END",
    ];
    for action in ["CASCADE", "SET NULL", "NO ACTION", "RESTRICT"] {
        for rename in ["id = id", "id = 4 - id"] {
            for with_trigger in [false, true] {
                let mut setup = nodes(&format!("ON DELETE {action} ON UPDATE CASCADE")).to_vec();
                setup.push(format!("UPDATE nodes SET {rename}"));
                if with_trigger {
                    setup.extend(log.map(String::from));
                }
                let shape = format!("{action}, {rename}, trigger {with_trigger}");
                for run in RUNS {
                    let db = database(&setup);
                    let conn = Connection::open(&db).unwrap();
                    let deleted = change(&conn, run, "DELETE FROM nodes WHERE label <= 'c'");
                    assert_eq!(
                        deleted.unwrap_or_else(|e| panic!("{run:?}: {shape}: {e}")),
                        3
                    );
                    assert_eq!(rows(&conn, "SELECT COUNT(*) FROM nodes"), "0", "{shape}");
                    assert_eq!(index_entries(&db, "nodes", "__fk_nodes_0"), 0, "{shape}");
                    if with_trigger {
                        assert_eq!(rows(&conn, "SELECT label FROM log ORDER BY label"), "a b c");
                    }
                }
                let db = database(&setup);
                let conn = Connection::open(&db).unwrap();
                let returned = rows(&conn, "DELETE FROM nodes RETURNING label");
                assert_eq!(returned.split(' ').count(), 3, "{shape}: {returned}");
            }
        }
    }
}

#[test]
fn a_statement_refused_before_its_first_write_leaves_the_transaction_open() {
    let db = database(&nodes("ON DELETE RESTRICT"));
    let conn = Connection::open(&db).unwrap();
    conn.execute("BEGIN").unwrap();
    for refused in [
        "UPDATE nodes SET p = 9 WHERE label = 'a'",
        "UPDATE nodes SET p = 9",
        "UPDATE nodes SET id = 7, p = 9 WHERE label = 'b'",
        "DELETE FROM nodes WHERE label = 'c'",
        "DELETE FROM nodes WHERE label <> 'b'",
    ] {
        let error = conn.execute(refused).unwrap_err();
        assert!(
            matches!(error, SqlError::ForeignKeyViolation(_)),
            "{refused}: {error:?}"
        );
        assert_eq!(
            rows(&conn, "SELECT id, p, label FROM nodes ORDER BY label"),
            "1,3,a 2,1,b 3,-,c",
            "{refused}"
        );
    }
    conn.execute("UPDATE nodes SET p = 2 WHERE label = 'c'")
        .unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        rows(&conn, "SELECT id, p, label FROM nodes ORDER BY label"),
        "1,3,a 2,1,b 3,2,c"
    );
}

#[test]
fn a_key_or_an_index_entry_that_is_too_long_is_found_before_the_first_write() {
    let db = database(&[
        "CREATE TABLE plain (id TEXT PRIMARY KEY)",
        "INSERT INTO plain VALUES ('1')",
        "CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, words TSVECTOR)",
        "CREATE INDEX t_a ON t (a)",
        "CREATE UNIQUE INDEX t_b ON t (b)",
        "CREATE INDEX t_words ON t USING fts (words)",
        "INSERT INTO t VALUES ('1', 'a', 'b', TO_TSVECTOR('x')), ('2', 'c', 'd', TO_TSVECTOR('y'))",
    ]);
    let conn = Connection::open(&db).unwrap();
    let stored = || ["plain", "t"].map(|table| rows(&conn, &format!("SELECT * FROM {table}")));
    let before = stored();
    let long = Value::Text("z".repeat(MAX_KEY_SIZE).into());
    conn.execute("BEGIN").unwrap();
    for sql in [
        "UPDATE plain SET id = $1",
        "UPDATE t SET a = $1 WHERE id = '2'",
        "UPDATE t SET b = $1 WHERE id = '2'",
        "UPDATE t SET words = TO_TSVECTOR($1) WHERE id = '2'",
    ] {
        let error = conn
            .execute_params(sql, std::slice::from_ref(&long))
            .unwrap_err();
        assert!(
            matches!(error, SqlError::KeyTooLarge { .. }),
            "{sql}: {error:?}"
        );
        assert_eq!(stored(), before, "{sql}");
    }
    conn.execute("COMMIT").unwrap();
}
