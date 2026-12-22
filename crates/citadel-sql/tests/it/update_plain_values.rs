//! Updates of columns that no index, constraint, reference or trigger of the table depends on,
//! with the rows found on every kind of path.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{Connection, ExecutionResult, SqlError, TableSchema, Value};

fn database() -> Database {
    let db = DatabaseBuilder::new("")
        .passphrase(b"update-plain-values")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE owners (id INTEGER PRIMARY KEY)",
        "INSERT INTO owners VALUES (0), (1), (2)",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT, \
         doubled INTEGER GENERATED ALWAYS AS (n * 2) STORED, \
         g INTEGER, code TEXT UNIQUE, words TEXT, level INTEGER CHECK (level >= 0), \
         owner INTEGER REFERENCES owners(id))",
        "CREATE INDEX by_g ON t (g)",
        "CREATE INDEX by_level ON t (level) WHERE g > 2",
        "CREATE INDEX by_words ON t USING fts (words)",
        "CREATE TABLE lines (id INTEGER PRIMARY KEY, t INTEGER REFERENCES t(id))",
        "CREATE TABLE log (id INTEGER PRIMARY KEY)",
        "CREATE TRIGGER g_changed AFTER UPDATE OF g ON t FOR EACH ROW BEGIN \
         INSERT INTO log VALUES (OLD.id); END",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let insert = conn
        .prepare(
            "INSERT INTO t (id, n, note, g, code, words, level, owner) \
             VALUES ($1, $1 % 10, NULL, 7 - $1 % 8, $2, $3, $1 % 5, $1 % 3)",
        )
        .unwrap();
    for id in 0..200_i64 {
        let code = Value::Text(format!("c{:03}", (id * 77) % 200).as_str().into());
        let words = Value::Text(if id % 6 == 0 { "red fox" } else { "grey owl" }.into());
        insert.execute(&[Value::Integer(id), code, words]).unwrap();
    }
    conn.execute("COMMIT").unwrap();
    drop(insert);
    conn.execute("INSERT INTO lines VALUES (1, 10), (2, 11)")
        .unwrap();
    drop(conn);
    db
}

fn index_entries(db: &Database) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut entries = Vec::new();
    for index in ["by_g", "by_level", "by_words", "__fk_t_0"] {
        let table = TableSchema::index_table_name("t", index);
        db.begin_read()
            .table_for_each(&table, |key, value| {
                entries.push((key.to_vec(), value.to_vec()));
                Ok(())
            })
            .unwrap();
    }
    entries
}

const CONDITIONS: &[&str] = &[
    "id = 17",
    "id = 17 AND g = 6",
    "id = 17 AND g = 5",
    "id IN (150, 3, 9, 3, 999)",
    "id >= 40 AND id < 60",
    "id >= 40 AND id < 60 AND n = 3",
    "g = 3",
    "g = 3 AND n < 5",
    "g IN (6, 1)",
    "g >= 5",
    "g > 2 AND level = 4",
    "code = 'c100'",
    "code BETWEEN 'c050' AND 'c060'",
    "code IN ('c199', 'c001', 'c100')",
    "words @@ to_tsquery('fox')",
    "n = 4",
    "n = 4 OR id = 5",
    "id < 0",
];

#[test]
fn rows_found_on_any_path_get_their_new_values() {
    for condition in CONDITIONS {
        for (prepared, explicit) in [(false, false), (true, false), (false, true), (true, true)] {
            let db = database();
            let conn = Connection::open(&db).unwrap();
            let entries = index_entries(&db);
            let selected = format!("SELECT id, n, n * 2, {condition} FROM t ORDER BY id");
            let mut expected = conn.query(&selected).unwrap().rows;
            let mut changed = 0;
            for row in &mut expected {
                if let (Value::Integer(n), Value::Boolean(true)) = (&row[1], &row[3]) {
                    let n = n + 1;
                    (row[1], row[2]) = (Value::Integer(n), Value::Integer(n * 2));
                    changed += 1;
                }
                row.truncate(3);
            }
            let update = format!("UPDATE t SET n = n + 1, note = 'seen' WHERE {condition}");
            if explicit {
                conn.execute("BEGIN").unwrap();
            }
            let affected = if prepared {
                conn.prepare(&update).unwrap().execute(&[]).unwrap()
            } else {
                match conn.execute(&update).unwrap() {
                    ExecutionResult::RowsAffected(n) => n,
                    other => panic!("{update}: {other:?}"),
                }
            };
            if explicit {
                conn.execute("COMMIT").unwrap();
            }
            let shape = format!("prepared {prepared}, explicit {explicit}: {update}");
            assert_eq!(affected, changed, "{shape}");
            let stored = conn.query("SELECT id, n, doubled FROM t ORDER BY id");
            assert_eq!(stored.unwrap().rows, expected, "{shape}");
            let seen = conn.query("SELECT COUNT(*) FROM t WHERE note = 'seen'");
            assert_eq!(
                seen.unwrap().rows,
                vec![vec![Value::Integer(changed as i64)]],
                "{shape}"
            );
            assert_eq!(index_entries(&db), entries, "{shape}");
            assert!(conn.query("SELECT id FROM log").unwrap().rows.is_empty());
        }
    }
}

#[test]
fn a_column_that_something_depends_on_keeps_its_checks_and_entries() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    let error = |sql: &str| conn.execute(sql).unwrap_err();
    assert!(matches!(
        error("UPDATE t SET level = -1 WHERE id = 4"),
        SqlError::CheckViolation(_)
    ));
    assert!(matches!(
        error("UPDATE t SET owner = 9 WHERE id = 4"),
        SqlError::ForeignKeyViolation(_)
    ));
    assert!(matches!(
        error("UPDATE t SET id = 500 WHERE id = 10"),
        SqlError::ForeignKeyViolation(_)
    ));
    assert!(matches!(
        error("UPDATE t SET code = 'c000' WHERE id = 4"),
        SqlError::UniqueViolation(_)
    ));
    assert!(matches!(
        error("UPDATE t SET n = NULL WHERE id = 4"),
        SqlError::NotNullViolation(_)
    ));
    conn.execute("UPDATE t SET g = 40, words = 'blue whale' WHERE id = 4")
        .unwrap();
    for (condition, expected) in [
        ("g = 40", 1),
        ("words @@ to_tsquery('whale')", 1),
        ("g = 3", 24),
    ] {
        let sql = format!("SELECT COUNT(*) FROM t WHERE {condition}");
        assert_eq!(
            conn.query(&sql).unwrap().rows,
            vec![vec![Value::Integer(expected)]],
            "{condition}"
        );
    }
    assert_eq!(
        conn.query("SELECT id FROM log").unwrap().rows,
        vec![vec![Value::Integer(4)]]
    );
}
