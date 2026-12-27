use citadel::{Argon2Profile, DatabaseBuilder};
use citadel_sql::{Connection, ExecutionResult, SqlError, Value};

fn create_db(dir: &std::path::Path) -> citadel::Database {
    let db_path = dir.join("test.db");
    DatabaseBuilder::new(db_path)
        .passphrase(b"test-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap()
}

fn open_db(dir: &std::path::Path) -> citadel::Database {
    let db_path = dir.join("test.db");
    DatabaseBuilder::new(db_path)
        .passphrase(b"test-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .open()
        .unwrap()
}

fn assert_rows_affected(result: ExecutionResult, expected: u64) {
    match result {
        ExecutionResult::RowsAffected(n) => assert_eq!(n, expected),
        other => panic!("expected RowsAffected({expected}), got {other:?}"),
    }
}

fn assert_ok(result: ExecutionResult) {
    match result {
        ExecutionResult::Ok => {}
        other => panic!("expected Ok, got {other:?}"),
    }
}

fn setup_users_table(conn: &Connection) {
    assert_ok(conn.execute(
        "CREATE TABLE users (id INTEGER NOT NULL PRIMARY KEY, name TEXT, email TEXT, age INTEGER)"
    ).unwrap());
}

fn insert_users(conn: &Connection) {
    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'alice@test.com', 30)",
        )
        .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'bob@test.com', 25)",
        )
        .unwrap(),
        1,
    );
    assert_rows_affected(conn.execute(
        "INSERT INTO users (id, name, email, age) VALUES (3, 'Charlie', 'charlie@test.com', 35)"
    ).unwrap(), 1);
}

#[test]
fn full_equality_index_limits_match_primary_key_scan() {
    use citadel_sql::{with_read_budget, ReadBudget};

    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("BEGIN").unwrap();
    for table in ["tickets", "unindexed"] {
        conn.execute(&format!(
            "CREATE TABLE {table} (tenant INTEGER, id INTEGER, state TEXT COLLATE NOCASE, \
             priority INTEGER, subject TEXT, PRIMARY KEY (tenant,id))"
        ))
        .unwrap();
        for batch in 0..8 {
            let values = (0..128)
                .map(|i| {
                    let n = 1023 - (batch * 128 + i);
                    let tenant = n / 4;
                    let id = n % 4;
                    // Each tenant has one row per priority, with different IDs across tenants.
                    let priority = (tenant + id) % 4;
                    let state = if n % 5 == 0 { "NULL" } else { "'Open'" };
                    format!("({tenant},{id},{state},{priority},'ticket')")
                })
                .collect::<Vec<_>>()
                .join(",");
            conn.execute(&format!("INSERT INTO {table} VALUES {values}"))
                .unwrap();
        }
    }
    conn.execute("CREATE INDEX by_state ON tickets(state,priority)")
        .unwrap();
    conn.execute("COMMIT").unwrap();

    let check = || {
        for tail in [
            "state='open' AND priority=1 ORDER BY tenant LIMIT 1",
            "state='OPEN' AND priority=1 AND id=3 ORDER BY tenant LIMIT 2 OFFSET 5",
            "state IS NULL AND priority=1 ORDER BY tenant LIMIT 3",
            "state='open' AND id=2 ORDER BY tenant LIMIT 2 OFFSET 4",
            "state='open' AND priority>=1 AND id=2 ORDER BY tenant LIMIT 2 OFFSET 4",
            "state='open' AND priority=1 ORDER BY tenant DESC LIMIT 2",
        ] {
            let rows = |table| {
                conn.query(&format!(
                    "SELECT tenant,id,subject FROM {table} WHERE {tail}"
                ))
                .unwrap()
                .rows
            };
            assert_eq!(rows("tickets"), rows("unindexed"), "{tail}");
        }
    };
    conn.execute("BEGIN READ ONLY").unwrap();
    check();
    let query = "SELECT tenant,id,subject FROM tickets WHERE state='open' AND priority=1 ORDER BY tenant LIMIT 1";
    let budget = ReadBudget::new(4096, 4096);
    let rows = with_read_budget(&budget, || conn.query(query))
        .unwrap()
        .rows;
    assert_eq!(
        rows,
        vec![vec![
            Value::Integer(0),
            Value::Integer(1),
            Value::Text("ticket".into())
        ]]
    );
    conn.execute("ROLLBACK").unwrap();

    conn.execute("BEGIN").unwrap();
    for table in ["tickets", "unindexed"] {
        conn.execute(&format!(
            "UPDATE {table} SET tenant=-1 WHERE tenant=202 AND id=3"
        ))
        .unwrap();
    }
    check();
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn create_non_unique_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);
    insert_users(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
}

#[test]
fn create_unique_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);
    insert_users(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
}

#[test]
fn create_index_on_empty_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'alice@test.com', 30)",
        )
        .unwrap(),
        1,
    );

    let qr = conn.query("SELECT * FROM users").unwrap();
    assert_eq!(qr.rows.len(), 1);
}

#[test]
fn create_multi_column_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);
    insert_users(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name_age ON users (name, age)")
            .unwrap(),
    );
}

#[test]
fn create_unique_multi_column_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);
    insert_users(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_name_email ON users (name, email)")
            .unwrap(),
    );
}

#[test]
fn create_index_if_not_exists_on_existing() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE INDEX IF NOT EXISTS idx_name ON users (name)")
            .unwrap(),
    );
}

#[test]
fn create_index_if_not_exists_new() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX IF NOT EXISTS idx_name ON users (name)")
            .unwrap(),
    );
}

#[test]
fn create_index_on_nonexistent_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    let err = conn
        .execute("CREATE INDEX idx_name ON ghost (name)")
        .unwrap_err();
    assert!(matches!(err, SqlError::TableNotFound(_)));
}

#[test]
fn create_index_on_nonexistent_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    let err = conn
        .execute("CREATE INDEX idx_bad ON users (nonexistent)")
        .unwrap_err();
    assert!(matches!(err, SqlError::ColumnNotFound(_)));
}

#[test]
fn create_duplicate_index_name() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    let err = conn
        .execute("CREATE INDEX idx_name ON users (name)")
        .unwrap_err();
    assert!(matches!(err, SqlError::IndexAlreadyExists(_)));
}

#[test]
fn create_unique_index_violates_existing_data() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'same@test.com', 30)",
        )
        .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'same@test.com', 25)",
        )
        .unwrap(),
        1,
    );

    let err = conn
        .execute("CREATE UNIQUE INDEX idx_email ON users (email)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn create_unique_index_allows_null_duplicates_in_existing_data() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', NULL, 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', NULL, 25)")
            .unwrap(),
        1,
    );

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
}

#[test]
fn create_index_case_insensitive_name() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX IDX_NAME ON users (name)")
            .unwrap(),
    );
    let err = conn
        .execute("CREATE INDEX idx_name ON users (name)")
        .unwrap_err();
    assert!(matches!(err, SqlError::IndexAlreadyExists(_)));
}

#[test]
fn drop_index_basic() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(conn.execute("DROP INDEX idx_name").unwrap());
}

#[test]
fn drop_nonexistent_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    let err = conn.execute("DROP INDEX ghost_idx").unwrap_err();
    assert!(matches!(err, SqlError::IndexNotFound(_)));
}

#[test]
fn drop_index_if_exists_nonexistent() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(conn.execute("DROP INDEX IF EXISTS ghost_idx").unwrap());
}

#[test]
fn drop_index_if_exists_existing() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(conn.execute("DROP INDEX IF EXISTS idx_name").unwrap());
}

#[test]
fn drop_and_recreate_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);
    insert_users(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(conn.execute("DROP INDEX idx_name").unwrap());
    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
}

#[test]
fn drop_index_case_insensitive() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(conn.execute("DROP INDEX IDX_NAME").unwrap());
}

#[test]
fn drop_table_cascades_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);
    insert_users(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    assert_ok(conn.execute("DROP TABLE users").unwrap());

    setup_users_table(&conn);
    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
}

#[test]
fn drop_table_if_exists_with_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(conn.execute("DROP TABLE IF EXISTS users").unwrap());
    assert_ok(conn.execute("DROP TABLE IF EXISTS users").unwrap());
}

#[test]
fn insert_populates_non_unique_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'a@t.com', 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Alice', 'b@t.com', 25)")
            .unwrap(),
        1,
    );

    let qr = conn
        .query("SELECT * FROM users WHERE name = 'Alice'")
        .unwrap();
    assert_eq!(qr.rows.len(), 2);
}

#[test]
fn insert_populates_unique_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'alice@t.com', 30)",
        )
        .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'bob@t.com', 25)")
            .unwrap(),
        1,
    );
}

#[test]
fn insert_violates_unique_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'same@t.com', 30)",
        )
        .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'same@t.com', 25)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn insert_null_in_unique_index_allowed() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', NULL, 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', NULL, 25)")
            .unwrap(),
        1,
    );

    let qr = conn
        .query("SELECT * FROM users WHERE email IS NULL")
        .unwrap();
    assert_eq!(qr.rows.len(), 2);
}

#[test]
fn insert_multiple_nulls_unique_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    for i in 1..=10 {
        assert_rows_affected(
            conn.execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({i}, 'User{i}', NULL, {i})"
            ))
            .unwrap(),
            1,
        );
    }

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(10));
}

#[test]
fn insert_with_multiple_indexes_on_same_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    assert_ok(conn.execute("CREATE INDEX idx_age ON users (age)").unwrap());

    insert_users(&conn);

    let qr = conn.query("SELECT * FROM users").unwrap();
    assert_eq!(qr.rows.len(), 3);
}

#[test]
fn insert_unique_violation_on_multicolumn_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_name_age ON users (name, age)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'a@t.com', 30)")
            .unwrap(),
        1,
    );

    // Different name, same age - OK
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'b@t.com', 30)")
            .unwrap(),
        1,
    );

    // Same name, different age - OK
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (3, 'Alice', 'c@t.com', 25)")
            .unwrap(),
        1,
    );

    // Same name AND age - VIOLATION
    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (4, 'Alice', 'd@t.com', 30)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn insert_multicolumn_unique_allows_partial_null() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_name_email ON users (name, email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', NULL, 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Alice', NULL, 25)")
            .unwrap(),
        1,
    );
}

#[test]
fn delete_removes_index_entries() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    assert_rows_affected(conn.execute("DELETE FROM users WHERE id = 1").unwrap(), 1);

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap(),
        1,
    );
}

#[test]
fn delete_all_rows_cleans_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    assert_rows_affected(conn.execute("DELETE FROM users").unwrap(), 3);

    insert_users(&conn);
    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(3));
}

#[test]
fn delete_with_where_cleans_correct_entries() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    assert_rows_affected(conn.execute("DELETE FROM users WHERE age < 30").unwrap(), 1);

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'bob@test.com', 40)",
        )
        .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (5, 'Eve', 'alice@test.com', 22)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn delete_with_multiple_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    assert_ok(conn.execute("CREATE INDEX idx_age ON users (age)").unwrap());

    insert_users(&conn);
    assert_rows_affected(conn.execute("DELETE FROM users WHERE id = 2").unwrap(), 1);

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'bob@test.com', 25)",
        )
        .unwrap(),
        1,
    );
}

#[test]
fn delete_null_indexed_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', NULL, 30)")
            .unwrap(),
        1,
    );

    assert_rows_affected(conn.execute("DELETE FROM users WHERE id = 1").unwrap(), 1);

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(0));
}

#[test]
fn update_non_indexed_column_no_index_change() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    assert_rows_affected(
        conn.execute("UPDATE users SET age = 99 WHERE id = 1")
            .unwrap(),
        1,
    );

    let err = conn
        .execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn update_indexed_column_updates_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    assert_rows_affected(
        conn.execute("UPDATE users SET email = 'newalice@test.com' WHERE id = 1")
            .unwrap(),
        1,
    );

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap(),
        1,
    );

    let err = conn
        .execute(
            "INSERT INTO users (id, name, email, age) VALUES (5, 'Eve', 'newalice@test.com', 22)",
        )
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn update_causes_unique_violation() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    let err = conn
        .execute("UPDATE users SET email = 'bob@test.com' WHERE id = 1")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn update_pk_column_updates_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    assert_rows_affected(
        conn.execute("UPDATE users SET id = 100 WHERE id = 1")
            .unwrap(),
        1,
    );

    let err = conn
        .execute(
            "INSERT INTO users (id, name, email, age) VALUES (200, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    let qr = conn
        .query("SELECT id, email FROM users WHERE id = 100")
        .unwrap();
    assert_eq!(qr.rows.len(), 1);
    assert_eq!(qr.rows[0][1], Value::Text("alice@test.com".into()));
}

#[test]
fn update_sets_indexed_column_to_null() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    assert_rows_affected(
        conn.execute("UPDATE users SET email = NULL WHERE id = 1")
            .unwrap(),
        1,
    );

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap(),
        1,
    );
}

#[test]
fn update_from_null_to_value_unique_check() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', NULL, 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'bob@test.com', 25)",
        )
        .unwrap(),
        1,
    );

    let err = conn
        .execute("UPDATE users SET email = 'bob@test.com' WHERE id = 1")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    assert_rows_affected(
        conn.execute("UPDATE users SET email = 'alice@test.com' WHERE id = 1")
            .unwrap(),
        1,
    );
}

#[test]
fn update_multiple_rows_indexed_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    insert_users(&conn);

    assert_rows_affected(
        conn.execute("UPDATE users SET name = 'Everyone'").unwrap(),
        3,
    );

    let qr = conn.query("SELECT name FROM users").unwrap();
    for row in &qr.rows {
        assert_eq!(row[0], Value::Text("Everyone".into()));
    }
}

#[test]
fn update_multiple_rows_unique_violation() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    let err = conn
        .execute("UPDATE users SET email = 'same@test.com'")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn update_with_multiple_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    assert_ok(conn.execute("CREATE INDEX idx_age ON users (age)").unwrap());

    insert_users(&conn);

    assert_rows_affected(
        conn.execute(
            "UPDATE users SET name = 'Alicia', email = 'alicia@test.com', age = 31 WHERE id = 1",
        )
        .unwrap(),
        1,
    );

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap(),
        1,
    );
}

#[test]
fn index_persists_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        setup_users_table(&conn);
        insert_users(&conn);
        assert_ok(
            conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
                .unwrap(),
        );
    }
    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();

        let err = conn
            .execute(
                "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
            )
            .unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));

        assert_rows_affected(
            conn.execute(
                "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'dave@test.com', 40)",
            )
            .unwrap(),
            1,
        );
    }
}

#[test]
fn index_data_persists_after_insert_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        setup_users_table(&conn);
        assert_ok(
            conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
                .unwrap(),
        );
        insert_users(&conn);
    }
    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();

        let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
        assert_eq!(qr.rows[0][0], Value::Integer(3));

        let err = conn
            .execute(
                "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'bob@test.com', 40)",
            )
            .unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));
    }
}

#[test]
fn create_index_reopen_then_insert() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        setup_users_table(&conn);
        assert_ok(
            conn.execute("CREATE INDEX idx_name ON users (name)")
                .unwrap(),
        );
        assert_ok(
            conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
                .unwrap(),
        );
    }
    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();

        insert_users(&conn);

        let err = conn
            .execute(
                "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
            )
            .unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));
    }
}

#[test]
fn create_index_reopen_then_drop_index() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        setup_users_table(&conn);
        insert_users(&conn);
        assert_ok(
            conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
                .unwrap(),
        );
    }
    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();

        assert_ok(conn.execute("DROP INDEX idx_email").unwrap());

        assert_rows_affected(
            conn.execute(
                "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
            )
            .unwrap(),
            1,
        );
    }
}

#[test]
fn multiple_reopens_with_index_operations() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        setup_users_table(&conn);
        insert_users(&conn);
    }
    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        assert_ok(
            conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
                .unwrap(),
        );
    }
    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        assert_rows_affected(
            conn.execute(
                "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'dave@test.com', 40)",
            )
            .unwrap(),
            1,
        );
    }
    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
        assert_eq!(qr.rows[0][0], Value::Integer(4));

        let err = conn
            .execute(
                "INSERT INTO users (id, name, email, age) VALUES (5, 'Eve', 'dave@test.com', 22)",
            )
            .unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));
    }
}

#[test]
fn create_index_in_transaction_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);
    insert_users(&conn);

    conn.execute("BEGIN").unwrap();
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    conn.execute("COMMIT").unwrap();

    let err = conn
        .execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn create_index_in_transaction_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);
    insert_users(&conn);

    conn.execute("BEGIN").unwrap();
    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    conn.execute("ROLLBACK").unwrap();

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
}

#[test]
fn drop_index_in_transaction_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);
    insert_users(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    conn.execute("BEGIN").unwrap();
    assert_ok(conn.execute("DROP INDEX idx_email").unwrap());
    conn.execute("ROLLBACK").unwrap();

    let err = conn
        .execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn insert_with_index_in_transaction_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    conn.execute("BEGIN").unwrap();
    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'alice@t.com', 30)",
        )
        .unwrap(),
        1,
    );
    conn.execute("ROLLBACK").unwrap();

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'alice@t.com', 30)",
        )
        .unwrap(),
        1,
    );
}

#[test]
fn update_with_index_in_transaction_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    conn.execute("BEGIN").unwrap();
    assert_rows_affected(
        conn.execute("UPDATE users SET email = 'newalice@test.com' WHERE id = 1")
            .unwrap(),
        1,
    );
    conn.execute("COMMIT").unwrap();

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap(),
        1,
    );
}

#[test]
fn delete_with_index_in_transaction_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    conn.execute("BEGIN").unwrap();
    assert_rows_affected(conn.execute("DELETE FROM users WHERE id = 1").unwrap(), 1);
    conn.execute("COMMIT").unwrap();

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap(),
        1,
    );
}

#[test]
fn mixed_ddl_dml_in_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    conn.execute("BEGIN").unwrap();
    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'alice@t.com', 30)",
        )
        .unwrap(),
        1,
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'bob@t.com', 25)")
            .unwrap(),
        1,
    );
    conn.execute("COMMIT").unwrap();

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(2));
}

#[test]
fn create_index_then_unique_violation_in_txn() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    conn.execute("BEGIN").unwrap();
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'a@t.com', 30)")
            .unwrap(),
        1,
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'a@t.com', 25)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn drop_table_cascade_in_transaction_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);
    insert_users(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    conn.execute("BEGIN").unwrap();
    assert_ok(conn.execute("DROP TABLE users").unwrap());
    conn.execute("COMMIT").unwrap();

    setup_users_table(&conn);
    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
}

#[test]
fn drop_table_cascade_in_transaction_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);
    insert_users(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    conn.execute("BEGIN").unwrap();
    assert_ok(conn.execute("DROP TABLE users").unwrap());
    conn.execute("ROLLBACK").unwrap();

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(3));

    let err = conn
        .execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn index_on_integer_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_age ON users (age)")
            .unwrap(),
    );
    insert_users(&conn);

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'd@t.com', 30)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn index_on_boolean_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    assert_ok(
        conn.execute(
            "CREATE TABLE flags (id INTEGER NOT NULL PRIMARY KEY, active BOOLEAN NOT NULL)",
        )
        .unwrap(),
    );

    assert_ok(
        conn.execute("CREATE INDEX idx_active ON flags (active)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO flags (id, active) VALUES (1, TRUE)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO flags (id, active) VALUES (2, FALSE)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO flags (id, active) VALUES (3, TRUE)")
            .unwrap(),
        1,
    );

    let qr = conn
        .query("SELECT COUNT(*) FROM flags WHERE active = TRUE")
        .unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(2));
}

#[test]
fn index_on_real_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    assert_ok(
        conn.execute("CREATE TABLE measurements (id INTEGER NOT NULL PRIMARY KEY, value REAL)")
            .unwrap(),
    );

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_value ON measurements (value)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO measurements (id, value) VALUES (1, 3.14)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO measurements (id, value) VALUES (2, 2.71)")
            .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO measurements (id, value) VALUES (3, 3.14)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn index_on_text_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_name ON users (name)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'a@t.com', 30)")
            .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Alice', 'b@t.com', 25)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn index_on_nullable_text_with_mixed_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'A', 'a@t.com', 20)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'B', NULL, 25)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (3, 'C', 'c@t.com', 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (4, 'D', NULL, 35)")
            .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (5, 'E', 'a@t.com', 40)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (5, 'E', NULL, 40)")
            .unwrap(),
        1,
    );

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(5));
}

#[test]
fn index_on_empty_string() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_name ON users (name)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, '', 'a@t.com', 30)")
            .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (2, '', 'b@t.com', 25)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn multiple_indexes_on_same_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name1 ON users (name)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE INDEX idx_name2 ON users (name)")
            .unwrap(),
    );

    insert_users(&conn);

    assert_ok(conn.execute("DROP INDEX idx_name1").unwrap());

    let qr = conn
        .query("SELECT * FROM users WHERE name = 'Alice'")
        .unwrap();
    assert_eq!(qr.rows.len(), 1);
}

#[test]
fn index_across_multiple_tables() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute(
            "CREATE TABLE orders (id INTEGER NOT NULL PRIMARY KEY, user_id INTEGER, total REAL)",
        )
        .unwrap(),
    );

    assert_ok(
        conn.execute("CREATE INDEX idx_user_name ON users (name)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE INDEX idx_order_user ON orders (user_id)")
            .unwrap(),
    );

    insert_users(&conn);
    assert_rows_affected(
        conn.execute("INSERT INTO orders (id, user_id, total) VALUES (1, 1, 99.99)")
            .unwrap(),
        1,
    );

    assert_ok(conn.execute("DROP TABLE orders").unwrap());

    let qr = conn
        .query("SELECT * FROM users WHERE name = 'Bob'")
        .unwrap();
    assert_eq!(qr.rows.len(), 1);
}

#[test]
fn create_drop_create_same_name_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    for _ in 0..5 {
        assert_ok(
            conn.execute("CREATE INDEX idx_name ON users (name)")
                .unwrap(),
        );
        assert_ok(conn.execute("DROP INDEX idx_name").unwrap());
    }

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
}

#[test]
fn insert_delete_cycle_with_unique_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    for i in 0..20 {
        assert_rows_affected(
            conn.execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({i}, 'User', 'u@t.com', {i})"
            ))
            .unwrap(),
            1,
        );
        assert_rows_affected(
            conn.execute(&format!("DELETE FROM users WHERE id = {i}"))
                .unwrap(),
            1,
        );
    }

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(0));

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (100, 'Final', 'u@t.com', 99)",
        )
        .unwrap(),
        1,
    );
}

#[test]
fn update_swap_indexed_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'a@t.com', 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'b@t.com', 25)")
            .unwrap(),
        1,
    );

    assert_rows_affected(
        conn.execute("UPDATE users SET email = 'temp@t.com' WHERE id = 1")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("UPDATE users SET email = 'a@t.com' WHERE id = 2")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("UPDATE users SET email = 'b@t.com' WHERE id = 1")
            .unwrap(),
        1,
    );

    let qr = conn.query("SELECT email FROM users WHERE id = 1").unwrap();
    assert_eq!(qr.rows[0][0], Value::Text("b@t.com".into()));

    let qr = conn.query("SELECT email FROM users WHERE id = 2").unwrap();
    assert_eq!(qr.rows[0][0], Value::Text("a@t.com".into()));
}

#[test]
fn index_on_single_column_pk_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    assert_ok(
        conn.execute("CREATE TABLE simple (id INTEGER NOT NULL PRIMARY KEY)")
            .unwrap(),
    );

    assert_ok(conn.execute("CREATE INDEX idx_id ON simple (id)").unwrap());

    assert_rows_affected(
        conn.execute("INSERT INTO simple (id) VALUES (1)").unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO simple (id) VALUES (2)").unwrap(),
        1,
    );
    assert_rows_affected(conn.execute("DELETE FROM simple WHERE id = 1").unwrap(), 1);

    let qr = conn.query("SELECT COUNT(*) FROM simple").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(1));
}

#[test]
fn unique_index_on_pk_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_pk ON users (id)")
            .unwrap(),
    );
    insert_users(&conn);

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Dup', 'dup@t.com', 99)")
        .unwrap_err();
    assert!(matches!(
        err,
        SqlError::DuplicateKey | SqlError::UniqueViolation(_)
    ));
}

#[test]
fn index_with_all_null_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    for i in 1..=5 {
        assert_rows_affected(
            conn.execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({i}, 'User{i}', NULL, {i})"
            ))
            .unwrap(),
            1,
        );
    }

    assert_rows_affected(conn.execute("DELETE FROM users").unwrap(), 5);

    for i in 1..=5 {
        assert_rows_affected(
            conn.execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({i}, 'User{i}', NULL, {i})"
            ))
            .unwrap(),
            1,
        );
    }
}

#[test]
fn stress_many_rows_with_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    assert_ok(conn.execute("CREATE INDEX idx_age ON users (age)").unwrap());

    for i in 0..200 {
        assert_rows_affected(conn.execute(
            &format!("INSERT INTO users (id, name, email, age) VALUES ({i}, 'User{i}', 'u{i}@t.com', {})", i % 50)
        ).unwrap(), 1);
    }

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(200));

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (999, 'Dup', 'u0@t.com', 0)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn stress_many_indexes_on_one_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    assert_ok(conn.execute("CREATE INDEX idx_age ON users (age)").unwrap());
    assert_ok(
        conn.execute("CREATE INDEX idx_name_age ON users (name, age)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE INDEX idx_email_name ON users (email, name)")
            .unwrap(),
    );

    insert_users(&conn);

    assert_rows_affected(
        conn.execute(
            "UPDATE users SET name = 'Alicia', email = 'alicia@t.com', age = 31 WHERE id = 1",
        )
        .unwrap(),
        1,
    );

    assert_rows_affected(conn.execute("DELETE FROM users WHERE id = 2").unwrap(), 1);

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(2));
}

#[test]
fn stress_interleaved_crud_with_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    for i in 0..50 {
        assert_rows_affected(conn.execute(
            &format!("INSERT INTO users (id, name, email, age) VALUES ({i}, 'User{i}', 'u{i}@t.com', {})", i + 20)
        ).unwrap(), 1);
    }

    for i in (0..50).step_by(2) {
        assert_rows_affected(
            conn.execute(&format!("DELETE FROM users WHERE id = {i}"))
                .unwrap(),
            1,
        );
    }

    for i in (1..50).step_by(2) {
        assert_rows_affected(
            conn.execute(&format!(
                "UPDATE users SET email = 'updated{i}@t.com' WHERE id = {i}"
            ))
            .unwrap(),
            1,
        );
    }

    for i in (0..50).step_by(2) {
        assert_rows_affected(
            conn.execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({i}, 'New{i}', 'u{i}@t.com', {})",
                i + 100
            ))
            .unwrap(),
            1,
        );
    }

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(50));
}

#[test]
fn stress_create_populate_drop_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    for i in 0..50 {
        assert_rows_affected(conn.execute(
            &format!("INSERT INTO users (id, name, email, age) VALUES ({i}, 'User{i}', 'u{i}@t.com', {i})")
        ).unwrap(), 1);
    }

    for _ in 0..5 {
        assert_ok(
            conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
                .unwrap(),
        );

        let err = conn
            .execute("INSERT INTO users (id, name, email, age) VALUES (999, 'Dup', 'u0@t.com', 0)")
            .unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));

        assert_ok(conn.execute("DROP INDEX idx_email").unwrap());
    }
}

#[test]
fn stress_index_with_transactions() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    for batch in 0..10 {
        conn.execute("BEGIN").unwrap();
        for i in 0..5 {
            let id = batch * 5 + i;
            assert_rows_affected(conn.execute(
                &format!("INSERT INTO users (id, name, email, age) VALUES ({id}, 'U{id}', 'u{id}@t.com', {id})")
            ).unwrap(), 1);
        }
        conn.execute("COMMIT").unwrap();
    }

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(50));
}

#[test]
fn stress_index_persistence_cycle() {
    let dir = tempfile::tempdir().unwrap();

    {
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        setup_users_table(&conn);
        assert_ok(
            conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
                .unwrap(),
        );

        for i in 0..20 {
            assert_rows_affected(conn.execute(
                &format!("INSERT INTO users (id, name, email, age) VALUES ({i}, 'U{i}', 'u{i}@t.com', {i})")
            ).unwrap(), 1);
        }
    }

    for batch in 1..=5 {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();

        for i in 0..10 {
            let id = 20 + (batch - 1) * 10 + i;
            assert_rows_affected(conn.execute(
                &format!("INSERT INTO users (id, name, email, age) VALUES ({id}, 'U{id}', 'u{id}@t.com', {id})")
            ).unwrap(), 1);
        }
    }

    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
        assert_eq!(qr.rows[0][0], Value::Integer(70));
    }
}

#[test]
fn composite_unique_index_enforces_full_combination() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    assert_ok(
        conn.execute(
            "CREATE TABLE products (id INTEGER NOT NULL PRIMARY KEY, category TEXT, sku TEXT)",
        )
        .unwrap(),
    );

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_cat_sku ON products (category, sku)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO products (id, category, sku) VALUES (1, 'electronics', 'ABC')")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO products (id, category, sku) VALUES (2, 'electronics', 'DEF')")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO products (id, category, sku) VALUES (3, 'clothing', 'ABC')")
            .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO products (id, category, sku) VALUES (4, 'electronics', 'ABC')")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn composite_non_unique_index_allows_duplicates() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    assert_ok(
        conn.execute(
            "CREATE TABLE events (id INTEGER NOT NULL PRIMARY KEY, year INTEGER, month INTEGER)",
        )
        .unwrap(),
    );

    assert_ok(
        conn.execute("CREATE INDEX idx_ym ON events (year, month)")
            .unwrap(),
    );

    for i in 0..10 {
        assert_rows_affected(
            conn.execute(&format!(
                "INSERT INTO events (id, year, month) VALUES ({i}, 2024, 1)"
            ))
            .unwrap(),
            1,
        );
    }

    let qr = conn.query("SELECT COUNT(*) FROM events").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(10));
}

#[test]
fn full_lifecycle_correctness() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    insert_users(&conn);

    let qr = conn.query("SELECT * FROM users ORDER BY id").unwrap();
    assert_eq!(qr.rows.len(), 3);
    assert_eq!(qr.rows[0][1], Value::Text("Alice".into()));
    assert_eq!(qr.rows[1][1], Value::Text("Bob".into()));
    assert_eq!(qr.rows[2][1], Value::Text("Charlie".into()));

    assert_rows_affected(
        conn.execute("UPDATE users SET name = 'Alicia', email = 'alicia@test.com' WHERE id = 1")
            .unwrap(),
        1,
    );

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap(),
        1,
    );

    let err = conn
        .execute(
            "INSERT INTO users (id, name, email, age) VALUES (5, 'Eve', 'alicia@test.com', 22)",
        )
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    assert_rows_affected(conn.execute("DELETE FROM users WHERE id = 2").unwrap(), 1);

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (5, 'Eve', 'bob@test.com', 22)",
        )
        .unwrap(),
        1,
    );

    assert_ok(conn.execute("DROP INDEX idx_name").unwrap());

    let err = conn
        .execute(
            "INSERT INTO users (id, name, email, age) VALUES (6, 'Frank', 'charlie@test.com', 50)",
        )
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(4));
}

#[test]
fn full_lifecycle_with_persistence() {
    let dir = tempfile::tempdir().unwrap();

    {
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        setup_users_table(&conn);
        assert_ok(
            conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
                .unwrap(),
        );
        insert_users(&conn);
    }

    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();

        assert_rows_affected(
            conn.execute("UPDATE users SET email = 'newalice@test.com' WHERE id = 1")
                .unwrap(),
            1,
        );

        assert_rows_affected(conn.execute("DELETE FROM users WHERE id = 2").unwrap(), 1);
    }

    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();

        let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
        assert_eq!(qr.rows[0][0], Value::Integer(2));

        assert_rows_affected(
            conn.execute(
                "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
            )
            .unwrap(),
            1,
        );

        assert_rows_affected(
            conn.execute(
                "INSERT INTO users (id, name, email, age) VALUES (5, 'Eve', 'bob@test.com', 22)",
            )
            .unwrap(),
            1,
        );

        let err = conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (6, 'Frank', 'newalice@test.com', 50)"
        ).unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));

        let err = conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (7, 'Grace', 'charlie@test.com', 28)"
        ).unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));
    }
}

#[test]
fn composite_unique_null_in_first_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_name_email ON users (name, email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, NULL, 'a@t.com', 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, NULL, 'a@t.com', 25)")
            .unwrap(),
        1,
    );
}

#[test]
fn composite_unique_null_in_second_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_name_email ON users (name, email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', NULL, 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Alice', NULL, 25)")
            .unwrap(),
        1,
    );
}

#[test]
fn composite_unique_both_null() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_name_email ON users (name, email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, NULL, NULL, 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, NULL, NULL, 25)")
            .unwrap(),
        1,
    );
}

#[test]
fn select_with_index_returns_correct_data() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(conn.execute("CREATE INDEX idx_age ON users (age)").unwrap());
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    insert_users(&conn);

    let qr = conn.query("SELECT * FROM users ORDER BY id").unwrap();
    assert_eq!(qr.rows.len(), 3);
    assert_eq!(qr.rows[0][0], Value::Integer(1));
    assert_eq!(qr.rows[0][1], Value::Text("Alice".into()));
    assert_eq!(qr.rows[0][2], Value::Text("alice@test.com".into()));
    assert_eq!(qr.rows[0][3], Value::Integer(30));
}

#[test]
fn aggregation_with_index_present() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(conn.execute("CREATE INDEX idx_age ON users (age)").unwrap());
    insert_users(&conn);

    let qr = conn
        .query("SELECT COUNT(*), SUM(age), AVG(age) FROM users")
        .unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(3));
    assert_eq!(qr.rows[0][1], Value::Integer(90));
    assert_eq!(qr.rows[0][2], Value::Real(30.0));
}

#[test]
fn distinct_with_index_present() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(conn.execute("CREATE INDEX idx_age ON users (age)").unwrap());

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'a@t.com', 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'b@t.com', 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (3, 'Charlie', 'c@t.com', 25)",
        )
        .unwrap(),
        1,
    );

    let qr = conn
        .query("SELECT DISTINCT age FROM users ORDER BY age")
        .unwrap();
    assert_eq!(qr.rows.len(), 2);
    assert_eq!(qr.rows[0][0], Value::Integer(25));
    assert_eq!(qr.rows[1][0], Value::Integer(30));
}

#[test]
fn order_by_with_index_present() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    insert_users(&conn);

    let qr = conn.query("SELECT name FROM users ORDER BY name").unwrap();
    assert_eq!(qr.rows[0][0], Value::Text("Alice".into()));
    assert_eq!(qr.rows[1][0], Value::Text("Bob".into()));
    assert_eq!(qr.rows[2][0], Value::Text("Charlie".into()));
}

#[test]
fn state_consistent_after_unique_violation_on_insert() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'a@t.com', 30)")
            .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'a@t.com', 25)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(1));
    assert_eq!(
        conn.query("SELECT name FROM users WHERE id = 1")
            .unwrap()
            .rows[0][0],
        Value::Text("Alice".into())
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'b@t.com', 25)")
            .unwrap(),
        1,
    );

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(2));
}

#[test]
fn state_consistent_after_unique_violation_on_update() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    let err = conn
        .execute("UPDATE users SET email = 'bob@test.com' WHERE id = 1")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    let qr = conn.query("SELECT email FROM users WHERE id = 1").unwrap();
    assert_eq!(qr.rows[0][0], Value::Text("alice@test.com".into()));

    let qr = conn.query("SELECT email FROM users WHERE id = 2").unwrap();
    assert_eq!(qr.rows[0][0], Value::Text("bob@test.com".into()));

    assert_rows_affected(
        conn.execute("UPDATE users SET email = 'newalice@test.com' WHERE id = 1")
            .unwrap(),
        1,
    );
}

#[test]
fn state_consistent_after_create_unique_index_failure() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'same@t.com', 30)",
        )
        .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'same@t.com', 25)",
        )
        .unwrap(),
        1,
    );

    let err = conn
        .execute("CREATE UNIQUE INDEX idx_email ON users (email)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(2));

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (3, 'Charlie', 'same@t.com', 35)",
        )
        .unwrap(),
        1,
    );

    assert_ok(
        conn.execute("CREATE INDEX idx_email ON users (email)")
            .unwrap(),
    );
}

#[test]
fn multiple_violations_dont_corrupt_state() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'a@t.com', 30)")
            .unwrap(),
        1,
    );

    for i in 2..12 {
        let err = conn
            .execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({i}, 'X', 'a@t.com', {i})"
            ))
            .unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));
    }

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(1));

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'b@t.com', 25)")
            .unwrap(),
        1,
    );
}

#[test]
fn update_pk_and_indexed_column_simultaneously() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );
    insert_users(&conn);

    assert_rows_affected(
        conn.execute(
            "UPDATE users SET id = 100, name = 'Alicia', email = 'alicia@t.com' WHERE id = 1",
        )
        .unwrap(),
        1,
    );

    let qr = conn
        .query("SELECT COUNT(*) FROM users WHERE id = 1")
        .unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(0));

    let qr = conn
        .query("SELECT name, email FROM users WHERE id = 100")
        .unwrap();
    assert_eq!(qr.rows.len(), 1);
    assert_eq!(qr.rows[0][0], Value::Text("Alicia".into()));
    assert_eq!(qr.rows[0][1], Value::Text("alicia@t.com".into()));

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (4, 'Dave', 'alice@test.com', 40)",
        )
        .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (5, 'Eve', 'alicia@t.com', 22)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn multi_row_insert_with_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    assert_rows_affected(conn.execute(
        "INSERT INTO users (id, name, email, age) VALUES (1, 'A', 'a@t.com', 20), (2, 'B', 'b@t.com', 25), (3, 'C', 'c@t.com', 30)"
    ).unwrap(), 3);

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(3));

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (4, 'D', 'a@t.com', 35)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn multi_row_insert_duplicate_within_batch() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    let err = conn.execute(
        "INSERT INTO users (id, name, email, age) VALUES (1, 'A', 'same@t.com', 20), (2, 'B', 'same@t.com', 25)"
    ).unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn delete_no_matching_rows_with_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    assert_rows_affected(conn.execute("DELETE FROM users WHERE id = 999").unwrap(), 0);

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(3));
}

#[test]
fn update_no_matching_rows_with_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    assert_rows_affected(
        conn.execute("UPDATE users SET email = 'new@t.com' WHERE id = 999")
            .unwrap(),
        0,
    );

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(3));
}

#[test]
fn update_to_same_value_no_change() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    insert_users(&conn);

    assert_rows_affected(
        conn.execute("UPDATE users SET email = 'alice@test.com' WHERE id = 1")
            .unwrap(),
        1,
    );

    let qr = conn.query("SELECT email FROM users WHERE id = 1").unwrap();
    assert_eq!(qr.rows[0][0], Value::Text("alice@test.com".into()));
}

#[test]
fn complex_transaction_with_mixed_operations() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    conn.execute("BEGIN").unwrap();

    assert_ok(conn.execute(
        "CREATE TABLE products (id INTEGER NOT NULL PRIMARY KEY, name TEXT NOT NULL, sku TEXT, price REAL)"
    ).unwrap());
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_sku ON products (sku)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE INDEX idx_price ON products (price)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute(
            "INSERT INTO products (id, name, sku, price) VALUES (1, 'Widget', 'WGT-001', 9.99)",
        )
        .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute(
            "INSERT INTO products (id, name, sku, price) VALUES (2, 'Gadget', 'GDG-001', 19.99)",
        )
        .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute(
            "INSERT INTO products (id, name, sku, price) VALUES (3, 'Doohickey', 'DHK-001', 29.99)",
        )
        .unwrap(),
        1,
    );

    assert_rows_affected(
        conn.execute("UPDATE products SET price = 12.99 WHERE sku = 'WGT-001'")
            .unwrap(),
        1,
    );

    assert_rows_affected(
        conn.execute("DELETE FROM products WHERE id = 2").unwrap(),
        1,
    );

    assert_rows_affected(conn.execute(
        "INSERT INTO products (id, name, sku, price) VALUES (4, 'Thingamajig', 'GDG-001', 39.99)"
    ).unwrap(), 1);

    conn.execute("COMMIT").unwrap();

    let qr = conn.query("SELECT COUNT(*) FROM products").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(3));

    let qr = conn
        .query("SELECT name FROM products WHERE id = 1")
        .unwrap();
    assert_eq!(qr.rows[0][0], Value::Text("Widget".into()));

    let err = conn
        .execute("INSERT INTO products (id, name, sku, price) VALUES (5, 'Copy', 'WGT-001', 1.99)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn complex_transaction_rollback_undoes_everything() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'alice@t.com', 30)",
        )
        .unwrap(),
        1,
    );

    conn.execute("BEGIN").unwrap();
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'bob@t.com', 25)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("UPDATE users SET email = 'newalice@t.com' WHERE id = 1")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (3, 'Charlie', 'charlie@t.com', 35)",
        )
        .unwrap(),
        1,
    );
    conn.execute("ROLLBACK").unwrap();

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(1));

    let qr = conn.query("SELECT email FROM users WHERE id = 1").unwrap();
    assert_eq!(qr.rows[0][0], Value::Text("alice@t.com".into()));

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'bob@t.com', 25)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (3, 'Charlie', 'charlie@t.com', 35)",
        )
        .unwrap(),
        1,
    );
}

#[test]
fn multiple_tables_independent_index_operations() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    assert_ok(
        conn.execute("CREATE TABLE users (id INTEGER NOT NULL PRIMARY KEY, email TEXT)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE TABLE products (id INTEGER NOT NULL PRIMARY KEY, sku TEXT)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE TABLE orders (id INTEGER NOT NULL PRIMARY KEY, ref_code TEXT)")
            .unwrap(),
    );

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_user_email ON users (email)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_product_sku ON products (sku)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_order_ref ON orders (ref_code)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, email) VALUES (1, 'user@t.com')")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO products (id, sku) VALUES (1, 'SKU-001')")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO orders (id, ref_code) VALUES (1, 'ORD-001')")
            .unwrap(),
        1,
    );

    assert_ok(conn.execute("DROP TABLE products").unwrap());

    let err = conn
        .execute("INSERT INTO users (id, email) VALUES (2, 'user@t.com')")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    let err = conn
        .execute("INSERT INTO orders (id, ref_code) VALUES (2, 'ORD-001')")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    assert_ok(
        conn.execute("CREATE TABLE products (id INTEGER NOT NULL PRIMARY KEY, sku TEXT)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_product_sku ON products (sku)")
            .unwrap(),
    );
    assert_rows_affected(
        conn.execute("INSERT INTO products (id, sku) VALUES (1, 'SKU-001')")
            .unwrap(),
        1,
    );
}

#[test]
fn index_correctness_after_bulk_update() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    for i in 0..20 {
        assert_rows_affected(conn.execute(
            &format!("INSERT INTO users (id, name, email, age) VALUES ({i}, 'User{i}', 'u{i}@t.com', {})", 20 + i)
        ).unwrap(), 1);
    }

    for i in 0..20 {
        assert_rows_affected(
            conn.execute(&format!(
                "UPDATE users SET email = 'new{i}@t.com' WHERE id = {i}"
            ))
            .unwrap(),
            1,
        );
    }

    for i in 0..20 {
        assert_rows_affected(conn.execute(
            &format!("INSERT INTO users (id, name, email, age) VALUES ({}, 'Reuse{i}', 'u{i}@t.com', {})", 100 + i, 50 + i)
        ).unwrap(), 1);
    }

    for i in 0..20 {
        let err = conn
            .execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({}, 'Dup', 'new{i}@t.com', 99)",
                200 + i
            ))
            .unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));
    }

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(40));
}

#[test]
fn index_correctness_after_selective_delete() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    for i in 0..30 {
        assert_rows_affected(conn.execute(
            &format!("INSERT INTO users (id, name, email, age) VALUES ({i}, 'User{i}', 'u{i}@t.com', {})", 20 + i)
        ).unwrap(), 1);
    }

    for i in (0..30).filter(|x| x % 3 == 0) {
        assert_rows_affected(
            conn.execute(&format!("DELETE FROM users WHERE id = {i}"))
                .unwrap(),
            1,
        );
    }

    for i in (0..30).filter(|x| x % 3 == 0) {
        assert_rows_affected(
            conn.execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({}, 'Reuse', 'u{i}@t.com', 99)",
                100 + i
            ))
            .unwrap(),
            1,
        );
    }

    for i in (0..30).filter(|x| x % 3 != 0) {
        let err = conn
            .execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({}, 'Dup', 'u{i}@t.com', 99)",
                200 + i
            ))
            .unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));
    }
}

#[test]
fn transition_null_to_non_null_and_back() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', NULL, 30)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', NULL, 25)")
            .unwrap(),
        1,
    );

    assert_rows_affected(
        conn.execute("UPDATE users SET email = 'a@t.com' WHERE id = 1")
            .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (3, 'C', 'a@t.com', 20)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    assert_rows_affected(
        conn.execute("UPDATE users SET email = NULL WHERE id = 1")
            .unwrap(),
        1,
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (3, 'C', 'a@t.com', 20)")
            .unwrap(),
        1,
    );

    let err = conn
        .execute("UPDATE users SET email = 'a@t.com' WHERE id = 1")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn index_with_negative_and_zero_integers() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_age ON users (age)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (1, 'A', 'a@t.com', -100)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (2, 'B', 'b@t.com', 0)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users (id, name, email, age) VALUES (3, 'C', 'c@t.com', 100)")
            .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (4, 'D', 'd@t.com', -100)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (5, 'E', 'e@t.com', 0)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (6, 'F', 'f@t.com', 100)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn index_with_float_edge_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    assert_ok(
        conn.execute("CREATE TABLE data (id INTEGER NOT NULL PRIMARY KEY, val REAL)")
            .unwrap(),
    );

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_val ON data (val)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO data (id, val) VALUES (1, 0.0)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO data (id, val) VALUES (2, -0.001)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO data (id, val) VALUES (3, 0.001)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO data (id, val) VALUES (4, 999999.999)")
            .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO data (id, val) VALUES (5, 0.0)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn index_with_very_long_text() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    assert_ok(
        conn.execute("CREATE TABLE data (id INTEGER NOT NULL PRIMARY KEY, val TEXT)")
            .unwrap(),
    );

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_val ON data (val)")
            .unwrap(),
    );

    let long_a = "a".repeat(500);
    let long_b = "b".repeat(500);

    assert_rows_affected(
        conn.execute(&format!(
            "INSERT INTO data (id, val) VALUES (1, '{long_a}')"
        ))
        .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute(&format!(
            "INSERT INTO data (id, val) VALUES (2, '{long_b}')"
        ))
        .unwrap(),
        1,
    );

    let err = conn
        .execute(&format!(
            "INSERT INTO data (id, val) VALUES (3, '{long_a}')"
        ))
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn stress_500_rows_full_crud_cycle_with_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    assert_ok(
        conn.execute("CREATE INDEX idx_name ON users (name)")
            .unwrap(),
    );

    for i in 0..500 {
        assert_rows_affected(conn.execute(
            &format!("INSERT INTO users (id, name, email, age) VALUES ({i}, 'User{i}', 'u{i}@t.com', {})", i % 80)
        ).unwrap(), 1);
    }

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(500));

    for i in 0..100 {
        assert_rows_affected(
            conn.execute(&format!("DELETE FROM users WHERE id = {i}"))
                .unwrap(),
            1,
        );
    }

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(400));

    for i in 100..200 {
        assert_rows_affected(
            conn.execute(&format!(
                "UPDATE users SET email = 'updated{i}@t.com' WHERE id = {i}"
            ))
            .unwrap(),
            1,
        );
    }

    for i in 0..100 {
        assert_rows_affected(
            conn.execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({}, 'New{i}', 'u{i}@t.com', {})",
                500 + i,
                i % 80
            ))
            .unwrap(),
            1,
        );
    }

    for i in 100..110 {
        let err = conn.execute(
            &format!("INSERT INTO users (id, name, email, age) VALUES ({}, 'Dup', 'updated{i}@t.com', 99)", 700 + i)
        ).unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));
    }

    for i in 100..110 {
        assert_rows_affected(
            conn.execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({}, 'Freed', 'u{i}@t.com', 99)",
                800 + i
            ))
            .unwrap(),
            1,
        );
    }

    let qr = conn.query("SELECT COUNT(*) FROM users").unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(510));
}

#[test]
fn stress_transaction_batches_with_index_verification() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );
    assert_ok(conn.execute("CREATE INDEX idx_age ON users (age)").unwrap());

    for batch in 0..20 {
        conn.execute("BEGIN").unwrap();
        for i in 0..10 {
            let id = batch * 10 + i;
            assert_rows_affected(conn.execute(
                &format!("INSERT INTO users (id, name, email, age) VALUES ({id}, 'U{id}', 'u{id}@t.com', {id})")
            ).unwrap(), 1);
        }
        conn.execute("COMMIT").unwrap();
    }

    assert_eq!(
        conn.query("SELECT COUNT(*) FROM users").unwrap().rows[0][0],
        Value::Integer(200)
    );

    for batch in 0..5 {
        conn.execute("BEGIN").unwrap();
        for i in 0..10 {
            let id = 200 + batch * 10 + i;
            assert_rows_affected(conn.execute(
                &format!("INSERT INTO users (id, name, email, age) VALUES ({id}, 'R{id}', 'r{id}@t.com', {id})")
            ).unwrap(), 1);
        }
        conn.execute("ROLLBACK").unwrap();
    }

    assert_eq!(
        conn.query("SELECT COUNT(*) FROM users").unwrap().rows[0][0],
        Value::Integer(200)
    );

    for i in 0..10 {
        let id = 200 + i;
        assert_rows_affected(conn.execute(
            &format!("INSERT INTO users (id, name, email, age) VALUES ({id}, 'Final{id}', 'r{id}@t.com', {id})")
        ).unwrap(), 1);
    }

    assert_eq!(
        conn.query("SELECT COUNT(*) FROM users").unwrap().rows[0][0],
        Value::Integer(210)
    );
}

#[test]
fn stress_multiple_tables_multiple_indexes_persistence() {
    let dir = tempfile::tempdir().unwrap();

    {
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();

        assert_ok(
            conn.execute(
                "CREATE TABLE users (id INTEGER NOT NULL PRIMARY KEY, email TEXT, dept TEXT)",
            )
            .unwrap(),
        );
        assert_ok(conn.execute(
            "CREATE TABLE orders (id INTEGER NOT NULL PRIMARY KEY, user_id INTEGER, status TEXT)"
        ).unwrap());

        assert_ok(
            conn.execute("CREATE UNIQUE INDEX idx_user_email ON users (email)")
                .unwrap(),
        );
        assert_ok(
            conn.execute("CREATE INDEX idx_user_dept ON users (dept)")
                .unwrap(),
        );
        assert_ok(
            conn.execute("CREATE INDEX idx_order_status ON orders (status)")
                .unwrap(),
        );
        assert_ok(
            conn.execute("CREATE INDEX idx_order_user ON orders (user_id)")
                .unwrap(),
        );

        for i in 0..50 {
            assert_rows_affected(
                conn.execute(&format!(
                    "INSERT INTO users (id, email, dept) VALUES ({i}, 'u{i}@t.com', 'dept{}')",
                    i % 5
                ))
                .unwrap(),
                1,
            );
        }

        for i in 0..100 {
            assert_rows_affected(
                conn.execute(&format!(
                    "INSERT INTO orders (id, user_id, status) VALUES ({i}, {}, '{}')",
                    i % 50,
                    if i % 3 == 0 {
                        "complete"
                    } else if i % 3 == 1 {
                        "pending"
                    } else {
                        "cancelled"
                    }
                ))
                .unwrap(),
                1,
            );
        }
    }

    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();

        assert_eq!(
            conn.query("SELECT COUNT(*) FROM users").unwrap().rows[0][0],
            Value::Integer(50)
        );
        assert_eq!(
            conn.query("SELECT COUNT(*) FROM orders").unwrap().rows[0][0],
            Value::Integer(100)
        );

        let err = conn
            .execute("INSERT INTO users (id, email, dept) VALUES (999, 'u0@t.com', 'x')")
            .unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));

        assert_ok(conn.execute("DROP INDEX idx_order_status").unwrap());

        assert_rows_affected(
            conn.execute("DELETE FROM orders WHERE id < 10").unwrap(),
            10,
        );
        assert_rows_affected(
            conn.execute("UPDATE users SET dept = 'fired' WHERE id < 5")
                .unwrap(),
            5,
        );
    }

    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();

        assert_eq!(
            conn.query("SELECT COUNT(*) FROM users").unwrap().rows[0][0],
            Value::Integer(50)
        );
        assert_eq!(
            conn.query("SELECT COUNT(*) FROM orders").unwrap().rows[0][0],
            Value::Integer(90)
        );

        let qr = conn
            .query("SELECT COUNT(*) FROM users WHERE dept = 'fired'")
            .unwrap();
        assert_eq!(qr.rows[0][0], Value::Integer(5));

        let err = conn
            .execute("INSERT INTO users (id, email, dept) VALUES (999, 'u10@t.com', 'x')")
            .unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));

        assert_ok(
            conn.execute("CREATE INDEX idx_order_status ON orders (status)")
                .unwrap(),
        );
    }
}

#[test]
fn index_population_from_existing_large_dataset() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    for i in 0..300 {
        assert_rows_affected(
            conn.execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({i}, 'U{i}', 'u{i}@t.com', {})",
                i % 60
            ))
            .unwrap(),
            1,
        );
    }

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    let err = conn
        .execute("INSERT INTO users (id, name, email, age) VALUES (999, 'Dup', 'u0@t.com', 0)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    assert_rows_affected(
        conn.execute(
            "INSERT INTO users (id, name, email, age) VALUES (300, 'New', 'new@t.com', 0)",
        )
        .unwrap(),
        1,
    );
}

#[test]
fn update_all_rows_shifts_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_table(&conn);

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_email ON users (email)")
            .unwrap(),
    );

    for i in 0..20 {
        assert_rows_affected(
            conn.execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({i}, 'U{i}', 'u{i}@t.com', {i})"
            ))
            .unwrap(),
            1,
        );
    }

    for i in 0..20 {
        assert_rows_affected(
            conn.execute(&format!(
                "UPDATE users SET email = 'new_u{i}@t.com' WHERE id = {i}"
            ))
            .unwrap(),
            1,
        );
    }

    for i in 0..20 {
        assert_rows_affected(
            conn.execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({}, 'Old', 'u{i}@t.com', 99)",
                100 + i
            ))
            .unwrap(),
            1,
        );

        let err = conn
            .execute(&format!(
                "INSERT INTO users (id, name, email, age) VALUES ({}, 'Dup', 'new_u{i}@t.com', 99)",
                200 + i
            ))
            .unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));
    }
}

#[test]
fn index_on_composite_pk_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    assert_ok(conn.execute(
        "CREATE TABLE enrollments (student_id INTEGER NOT NULL, course_id INTEGER NOT NULL, grade TEXT, PRIMARY KEY (student_id, course_id))"
    ).unwrap());

    assert_ok(
        conn.execute("CREATE INDEX idx_grade ON enrollments (grade)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO enrollments (student_id, course_id, grade) VALUES (1, 101, 'A')")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO enrollments (student_id, course_id, grade) VALUES (1, 102, 'B')")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO enrollments (student_id, course_id, grade) VALUES (2, 101, 'A')")
            .unwrap(),
        1,
    );

    let qr = conn
        .query("SELECT COUNT(*) FROM enrollments WHERE grade = 'A'")
        .unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(2));

    assert_rows_affected(
        conn.execute("DELETE FROM enrollments WHERE student_id = 1 AND course_id = 101")
            .unwrap(),
        1,
    );

    let qr = conn
        .query("SELECT COUNT(*) FROM enrollments WHERE grade = 'A'")
        .unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(1));
}

#[test]
fn unique_index_on_composite_pk_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    assert_ok(conn.execute(
        "CREATE TABLE enrollments (student_id INTEGER NOT NULL, course_id INTEGER NOT NULL, grade TEXT, PRIMARY KEY (student_id, course_id))"
    ).unwrap());

    assert_ok(
        conn.execute("CREATE UNIQUE INDEX idx_grade ON enrollments (grade)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO enrollments (student_id, course_id, grade) VALUES (1, 101, 'A')")
            .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO enrollments (student_id, course_id, grade) VALUES (2, 101, 'A')")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));

    assert_rows_affected(
        conn.execute(
            "INSERT INTO enrollments (student_id, course_id, grade) VALUES (2, 101, NULL)",
        )
        .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute(
            "INSERT INTO enrollments (student_id, course_id, grade) VALUES (3, 101, NULL)",
        )
        .unwrap(),
        1,
    );
}

#[test]
fn update_composite_pk_with_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    assert_ok(conn.execute(
        "CREATE TABLE enrollments (student_id INTEGER NOT NULL, course_id INTEGER NOT NULL, grade TEXT, PRIMARY KEY (student_id, course_id))"
    ).unwrap());

    assert_ok(
        conn.execute("CREATE INDEX idx_grade ON enrollments (grade)")
            .unwrap(),
    );

    assert_rows_affected(
        conn.execute("INSERT INTO enrollments (student_id, course_id, grade) VALUES (1, 101, 'B')")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO enrollments (student_id, course_id, grade) VALUES (1, 102, 'C')")
            .unwrap(),
        1,
    );

    assert_rows_affected(
        conn.execute("UPDATE enrollments SET grade = 'A' WHERE student_id = 1 AND course_id = 101")
            .unwrap(),
        1,
    );

    let qr = conn
        .query("SELECT grade FROM enrollments WHERE student_id = 1 AND course_id = 101")
        .unwrap();
    assert_eq!(qr.rows[0][0], Value::Text("A".into()));

    assert_rows_affected(
        conn.execute(
            "UPDATE enrollments SET student_id = 2 WHERE student_id = 1 AND course_id = 101",
        )
        .unwrap(),
        1,
    );

    let qr = conn
        .query("SELECT COUNT(*) FROM enrollments WHERE student_id = 2")
        .unwrap();
    assert_eq!(qr.rows[0][0], Value::Integer(1));
}

fn setup_users_soft_delete(conn: &Connection<'_>) {
    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, deleted_at INTEGER)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX users_email_active ON users(email) WHERE deleted_at IS NULL")
        .unwrap();
}

#[test]
fn partial_unique_allows_dup_for_non_matching() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_soft_delete(&conn);

    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (1, 'a@x', NULL)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (2, 'a@x', 100)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (3, 'a@x', 200)")
            .unwrap(),
        1,
    );
}

#[test]
fn partial_unique_blocks_dup_for_matching() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_soft_delete(&conn);

    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (1, 'a@x', NULL)")
            .unwrap(),
        1,
    );
    let err = conn
        .execute("INSERT INTO users VALUES (2, 'a@x', NULL)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn partial_unique_after_soft_delete_allows_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_soft_delete(&conn);

    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (1, 'a@x', NULL)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("UPDATE users SET deleted_at = 100 WHERE id = 1")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (2, 'a@x', NULL)")
            .unwrap(),
        1,
    );
}

#[test]
fn partial_index_update_crosses_predicate_boundary_in() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_soft_delete(&conn);

    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (1, 'a@x', 100)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (2, 'b@x', NULL)")
            .unwrap(),
        1,
    );

    assert_rows_affected(
        conn.execute("UPDATE users SET deleted_at = NULL WHERE id = 1")
            .unwrap(),
        1,
    );

    let err = conn
        .execute("INSERT INTO users VALUES (3, 'a@x', NULL)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn partial_index_update_crosses_predicate_boundary_out() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_soft_delete(&conn);

    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (1, 'a@x', NULL)")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("UPDATE users SET deleted_at = 100 WHERE id = 1")
            .unwrap(),
        1,
    );
    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (2, 'a@x', NULL)")
            .unwrap(),
        1,
    );
    let err = conn
        .execute("INSERT INTO users VALUES (3, 'a@x', NULL)")
        .unwrap_err();
    assert!(matches!(err, SqlError::UniqueViolation(_)));
}

#[test]
fn pk_changing_upsert_respects_partial_unique_membership() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, active INTEGER, email TEXT)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX active_email ON users(email) WHERE active = 1")
        .unwrap();
    conn.execute("INSERT INTO users VALUES (1, 1, 'reusable@example.test')")
        .unwrap();

    conn.execute(
        "INSERT INTO users VALUES (1, 0, 'reusable@example.test') \
         ON CONFLICT (id) DO UPDATE SET \
         id = 2, active = excluded.active, email = excluded.email",
    )
    .unwrap();

    // The row moved out of the predicate while its PK changed. Its old unique
    // entry must be gone, and the inactive replacement must not get a new one.
    conn.execute("INSERT INTO users VALUES (3, 1, 'reusable@example.test')")
        .unwrap();

    conn.execute("INSERT INTO users VALUES (4, 0, 'claimed@example.test')")
        .unwrap();
    conn.execute(
        "INSERT INTO users VALUES (4, 1, 'claimed@example.test') \
         ON CONFLICT (id) DO UPDATE SET \
         id = 5, active = excluded.active, email = excluded.email",
    )
    .unwrap();
    let duplicate = conn
        .execute("INSERT INTO users VALUES (6, 1, 'claimed@example.test')")
        .expect_err("the active PK-moved row was omitted from its partial unique index");
    assert!(matches!(duplicate, SqlError::UniqueViolation(_)));
}

#[test]
fn partial_index_drop_cleans_up() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_soft_delete(&conn);

    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (1, 'a@x', NULL)")
            .unwrap(),
        1,
    );
    conn.execute("DROP INDEX users_email_active").unwrap();
    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (2, 'a@x', NULL)")
            .unwrap(),
        1,
    );
}

#[test]
fn partial_index_query_uses_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_soft_delete(&conn);
    for i in 1..=10 {
        assert_rows_affected(
            conn.execute(&format!("INSERT INTO users VALUES ({i}, 'u{i}@x', NULL)"))
                .unwrap(),
            1,
        );
    }
    let qr = conn
        .query("EXPLAIN SELECT id FROM users WHERE email = 'u3@x' AND deleted_at IS NULL")
        .unwrap();
    let plan = match &qr.rows[0][0] {
        Value::Text(s) => s.to_string(),
        v => panic!("expected text plan, got {v:?}"),
    };
    assert!(plan.contains("users_email_active"), "plan was: {plan}");
}

#[test]
fn partial_index_broader_query_does_not_pick_partial() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    setup_users_soft_delete(&conn);
    let qr = conn
        .query("EXPLAIN SELECT id FROM users WHERE email = 'u3@x'")
        .unwrap();
    let plan = match &qr.rows[0][0] {
        Value::Text(s) => s.to_string(),
        v => panic!("expected text plan, got {v:?}"),
    };
    assert!(!plan.contains("users_email_active"), "plan was: {plan}");
}

#[test]
fn partial_index_is_not_null_implication_from_eq() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX t_name_present ON t(name) WHERE name IS NOT NULL")
        .unwrap();
    assert_rows_affected(
        conn.execute("INSERT INTO t VALUES (1, 'alice')").unwrap(),
        1,
    );
    let qr = conn
        .query("EXPLAIN SELECT id FROM t WHERE name = 'alice'")
        .unwrap();
    let plan = match &qr.rows[0][0] {
        Value::Text(s) => s.to_string(),
        v => panic!("expected text plan, got {v:?}"),
    };
    assert!(plan.contains("t_name_present"), "plan was: {plan}");
}

#[test]
fn partial_index_rejects_what_needs_more_than_one_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER, ts INTEGER)")
        .unwrap();
    conn.execute("CREATE TABLE u (id INTEGER PRIMARY KEY)")
        .unwrap();
    for (predicate, what) in [
        ("ts > now()", "non-deterministic functions"),
        ("val > random()", "non-deterministic functions"),
        ("val > sum(val)", "aggregates"),
        ("val > count(*)", "aggregates"),
        ("val > rank() OVER ()", "window functions"),
        ("val > $1", "bound parameters"),
        ("t.val > 1", "cross-table references"),
        ("val IN (SELECT id FROM u)", "subqueries"),
        ("val = (SELECT id FROM u)", "subqueries"),
        ("EXISTS (SELECT id FROM u)", "subqueries"),
        ("val = ANY (SELECT id FROM u)", "subqueries"),
        ("val = ANY (ARRAY[(SELECT id FROM u)])", "subqueries"),
    ] {
        let sql = format!("CREATE INDEX t_part ON t(val) WHERE {predicate}");
        let error = conn.execute(&sql).unwrap_err();
        assert!(
            matches!(&error, SqlError::Unsupported(text) if text.ends_with(what)),
            "{predicate}: {error}"
        );
    }
    conn.execute("INSERT INTO t VALUES (1, 1, 1)").unwrap();
}

#[test]
fn partial_index_persists_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        setup_users_soft_delete(&conn);
        assert_rows_affected(
            conn.execute("INSERT INTO users VALUES (1, 'a@x', NULL)")
                .unwrap(),
            1,
        );
    }
    {
        let db = open_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        let err = conn
            .execute("INSERT INTO users VALUES (2, 'a@x', NULL)")
            .unwrap_err();
        assert!(matches!(err, SqlError::UniqueViolation(_)));
        assert_rows_affected(
            conn.execute("INSERT INTO users VALUES (3, 'a@x', 100)")
                .unwrap(),
            1,
        );
    }
}

#[test]
fn expression_index_create_and_populate() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT)")
        .unwrap();
    conn.execute("INSERT INTO users VALUES (1, 'Alice@Example.COM')")
        .unwrap();
    conn.execute("INSERT INTO users VALUES (2, 'Bob@Example.COM')")
        .unwrap();

    // Create expression index on LOWER(email) — populates from existing rows.
    assert_ok(
        conn.execute("CREATE INDEX idx_lower_email ON users (LOWER(email))")
            .unwrap(),
    );

    // Insert new row — index should pick up the new expression key.
    assert_rows_affected(
        conn.execute("INSERT INTO users VALUES (3, 'Carol@Example.COM')")
            .unwrap(),
        1,
    );

    // Schema persists across reopen.
    drop(conn);
    drop(db);
    let db = open_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    let p = conn.prepare("SELECT id FROM users ORDER BY id").unwrap();
    let result = p.query_collect(&[]).unwrap();
    assert_eq!(result.rows.len(), 3);
}

#[test]
fn expression_index_with_qualified_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER, y INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 2, 3), (2, 5, 4)")
        .unwrap();

    assert_ok(conn.execute("CREATE INDEX idx_sum ON t ((x + y))").unwrap());
}

#[test]
fn create_index_concurrently_parses() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER)")
        .unwrap();
    assert_ok(
        conn.execute("CREATE INDEX CONCURRENTLY idx_x ON t (x)")
            .unwrap(),
    );
}

#[test]
fn expression_index_used_by_planner_when_query_matches() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT)")
        .unwrap();
    for i in 0..100 {
        conn.execute(&format!(
            "INSERT INTO users VALUES ({}, 'User{}@Example.COM')",
            i, i
        ))
        .unwrap();
    }
    conn.execute("CREATE INDEX idx_lower_email ON users (LOWER(email))")
        .unwrap();

    let p = conn
        .prepare("EXPLAIN SELECT id FROM users WHERE LOWER(email) = 'user42@example.com'")
        .unwrap();
    let result = p.query_collect(&[]).unwrap();
    let plan_text = format!("{}", result.rows[0][0]);
    assert!(
        plan_text.contains("idx_lower_email") || plan_text.contains("INDEX"),
        "planner should pick expression index, EXPLAIN said: {plan_text}"
    );
}

#[test]
fn expression_index_keys_follow_updates_in_both_write_paths() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, note TEXT)")
        .unwrap();
    for id in 0..32 {
        conn.execute(&format!(
            "INSERT INTO users VALUES ({id}, 'user{id}@old.test', 'unchanged')"
        ))
        .unwrap();
    }
    conn.execute("CREATE INDEX users_lower_email ON users (LOWER(email))")
        .unwrap();

    conn.execute("UPDATE users SET email = 'first@new.test' WHERE id = 1")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("UPDATE users SET email = 'second@new.test' WHERE id = 2")
        .unwrap();
    conn.execute("COMMIT").unwrap();

    let plan = conn
        .query("EXPLAIN SELECT id FROM users WHERE LOWER(email) = 'first@new.test'")
        .unwrap();
    assert!(format!("{}", plan.rows[0][0]).contains("users_lower_email"));

    let first = conn
        .query("SELECT id FROM users WHERE LOWER(email) = 'first@new.test'")
        .unwrap();
    assert_eq!(first.rows, vec![vec![Value::Integer(1)]]);
    let second = conn
        .query("SELECT id FROM users WHERE LOWER(email) = 'second@new.test'")
        .unwrap();
    assert_eq!(second.rows, vec![vec![Value::Integer(2)]]);
    assert!(conn
        .query("SELECT id FROM users WHERE LOWER(email) IN ('user1@old.test', 'user2@old.test')")
        .unwrap()
        .rows
        .is_empty());

    // An unrelated update must not force an expression-index key change.
    conn.execute("UPDATE users SET note = 'changed' WHERE id = 3")
        .unwrap();
    let unrelated = conn
        .query("SELECT id FROM users WHERE LOWER(email) = 'user3@old.test'")
        .unwrap();
    assert_eq!(unrelated.rows, vec![vec![Value::Integer(3)]]);
}

#[test]
fn expression_index_qualified_column_canonical_match() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();

    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, email TEXT)")
        .unwrap();
    for i in 0..10 {
        conn.execute(&format!("INSERT INTO t VALUES ({}, 'U{}@X')", i, i))
            .unwrap();
    }
    conn.execute("CREATE INDEX idx_le ON t (LOWER(email))")
        .unwrap();
    // Query uses qualified column name `t.email`; canonical form strips the qualifier.
    let p = conn
        .prepare("EXPLAIN SELECT id FROM t WHERE LOWER(t.email) = 'u5@x'")
        .unwrap();
    let result = p.query_collect(&[]).unwrap();
    let plan_text = format!("{}", result.rows[0][0]);
    assert!(
        plan_text.contains("idx_le") || plan_text.contains("INDEX"),
        "qualified-column canonical form should match index, EXPLAIN: {plan_text}"
    );
}

#[test]
fn create_index_concurrently_populates_existing_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER)")
        .unwrap();
    for i in 0..50 {
        conn.execute(&format!("INSERT INTO t VALUES ({}, {})", i, i * 2))
            .unwrap();
    }
    assert_ok(
        conn.execute("CREATE INDEX CONCURRENTLY idx_x ON t (x)")
            .unwrap(),
    );
    let p = conn
        .prepare("EXPLAIN SELECT id FROM t WHERE x = 20")
        .unwrap();
    let result = p.query_collect(&[]).unwrap();
    let plan_text = format!("{}", result.rows[0][0]);
    assert!(plan_text.contains("idx_x") || plan_text.contains("INDEX"));
    let p2 = conn.prepare("SELECT id FROM t WHERE x = 20").unwrap();
    let r2 = p2.query_collect(&[]).unwrap();
    assert_eq!(r2.rows.len(), 1);
    assert_eq!(r2.rows[0][0], Value::Integer(10));
}

fn for_each_existing_row_index_mode(
    mut test: impl FnMut(&citadel::Database, &Connection, bool, &str),
) {
    for (explicit, concurrently) in [(false, ""), (true, ""), (false, "CONCURRENTLY ")] {
        let dir = tempfile::tempdir().unwrap();
        let db = create_db(dir.path());
        let conn = Connection::open(&db).unwrap();
        test(&db, &conn, explicit, concurrently);
    }
}

fn create_existing_row_index(conn: &Connection, explicit: bool, sql: &str) {
    if explicit {
        conn.execute("BEGIN").unwrap();
    }
    assert_ok(conn.execute(sql).unwrap());
    if explicit {
        conn.execute("COMMIT").unwrap();
    }
}

fn assert_indexed_ids(conn: &Connection, sql: &str, plan_fragment: &str, ids: &[i64]) {
    let plan = conn.query(&format!("EXPLAIN {sql}")).unwrap();
    let plan_text = format!("{}", plan.rows[0][0]);
    assert!(plan_text.contains(plan_fragment), "{plan_text}");
    let expected: Vec<Vec<Value>> = ids.iter().map(|id| vec![Value::Integer(*id)]).collect();
    assert_eq!(conn.query(sql).unwrap().rows, expected);
}

fn assert_inverted_ids(db: &citadel::Database, conn: &Connection, sql: &str, ids: &[i64]) {
    let citadel_sql::parser::Statement::Select(query) =
        citadel_sql::parser::parse_sql(sql).unwrap()
    else {
        panic!("expected SELECT")
    };
    let citadel_sql::parser::QueryBody::Select(select) = query.body else {
        panic!("expected single-table SELECT")
    };
    let schema = citadel_sql::schema::SchemaManager::load(db).unwrap();
    let table = schema.get("t").unwrap();
    assert!(matches!(
        citadel_sql::planner::plan_select_inverted(table, &select.where_clause),
        citadel_sql::planner::ScanPlan::InvertedScan { .. }
    ));
    let expected: Vec<Vec<Value>> = ids.iter().map(|id| vec![Value::Integer(*id)]).collect();
    assert_eq!(conn.query(sql).unwrap().rows, expected);
}

#[test]
fn create_index_skips_unrelated_virtual_for_column_and_expression_keys() {
    for_each_existing_row_index_mode(|_db, conn, explicit, concurrently| {
        conn.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, label TEXT, \
             g INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL)",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO t (id, a, label) VALUES \
             (1, 9223372036854775807, 'First'), (2, 1, 'Second')",
        )
        .unwrap();
        create_existing_row_index(
            conn,
            explicit,
            &format!("CREATE INDEX {concurrently}by_a ON t (a)"),
        );
        assert_indexed_ids(
            conn,
            "SELECT id FROM t WHERE a = 9223372036854775807",
            "by_a",
            &[1],
        );
        create_existing_row_index(
            conn,
            explicit,
            &format!("CREATE INDEX {concurrently}by_label ON t (LOWER(label))"),
        );
        assert_indexed_ids(
            conn,
            "SELECT id FROM t WHERE LOWER(label) = 'first'",
            "by_label",
            &[1],
        );
    });
}

#[test]
fn create_index_evaluates_only_requested_virtual_expression_dependencies() {
    for_each_existing_row_index_mode(|_db, conn, explicit, concurrently| {
        conn.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, \
             safe INTEGER GENERATED ALWAYS AS (a / 2) VIRTUAL, \
             overflowing INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL)",
        )
        .unwrap();
        conn.execute("INSERT INTO t (id, a) VALUES (1, 1), (2, 9223372036854775807)")
            .unwrap();
        create_existing_row_index(
            conn,
            explicit,
            &format!("CREATE INDEX {concurrently}by_safe ON t (CAST(safe + 1 AS INTEGER))"),
        );
        assert_indexed_ids(
            conn,
            "SELECT id FROM t WHERE CAST(safe + 1 AS INTEGER) = 4611686018427387904",
            "by_safe",
            &[2],
        );
    });
}

#[test]
fn create_partial_index_rejects_rows_before_evaluating_key_dependencies() {
    for_each_existing_row_index_mode(|_db, conn, explicit, concurrently| {
        conn.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, active INTEGER, \
             g INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL)",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO t (id, a, active) VALUES \
             (1, 2, 1), (2, 9223372036854775807, 0), (3, 9223372036854775807, NULL)",
        )
        .unwrap();
        // A NULL active flag does not short-circuit AND. A partial index
        // must not hide the overflow that a scan reports for that row.
        let unguarded = "SELECT id FROM t WHERE active = 1 AND CAST(g + 1 AS INTEGER) = 5";
        let guarded = "SELECT id FROM t WHERE active IS NOT NULL AND active = 1 \
            AND CAST(g + 1 AS INTEGER) = 5";
        let check_overflow = || {
            assert!(matches!(
                conn.query(unguarded),
                Err(SqlError::IntegerOverflow)
            ));
        };
        check_overflow();
        assert_eq!(conn.query(guarded).unwrap().rows, [vec![Value::Integer(1)]]);
        create_existing_row_index(
            conn,
            explicit,
            &format!(
                "CREATE INDEX {concurrently}active_g ON t (CAST(g + 1 AS INTEGER)) WHERE active = 1"
            ),
        );
        check_overflow();
        assert_indexed_ids(conn, guarded, "active_g", &[1]);
    });
}

#[test]
fn create_unique_index_preserves_partial_membership_and_null_expression_keys() {
    for_each_existing_row_index_mode(|_db, conn, explicit, concurrently| {
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, email TEXT, active INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'same', 0), (2, 'same', NULL), (3, 'same', 1)")
            .unwrap();
        create_existing_row_index(
            conn,
            explicit,
            &format!(
                "CREATE UNIQUE INDEX {concurrently}active_email ON t (email) WHERE active = 1"
            ),
        );
        assert_indexed_ids(
            conn,
            "SELECT id FROM t WHERE email = 'same' AND active = 1",
            "active_email",
            &[3],
        );
        assert!(matches!(
            conn.execute("INSERT INTO t VALUES (4, 'same', 1)")
                .unwrap_err(),
            SqlError::UniqueViolation(_)
        ));
        conn.execute("INSERT INTO t VALUES (4, 'same', 0)").unwrap();
        create_existing_row_index(
            conn,
            explicit,
            &format!("CREATE UNIQUE INDEX {concurrently}null_email ON t (NULLIF(email, 'same'))"),
        );
        assert_eq!(
            conn.query("SELECT COUNT(*) FROM t").unwrap().rows,
            vec![vec![Value::Integer(4)]]
        );
    });
}

#[test]
fn create_index_required_virtual_errors_do_not_publish_partial_state() {
    for_each_existing_row_index_mode(|_db, conn, explicit, concurrently| {
        conn.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, \
             g INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL)",
        )
        .unwrap();
        conn.execute("INSERT INTO t (id, a) VALUES (1, 1), (2, 9223372036854775807)")
            .unwrap();
        for definition in ["((g + 1))", "(a) WHERE g > 0"] {
            if explicit {
                conn.execute("BEGIN").unwrap();
            }
            let sql = format!("CREATE INDEX {concurrently}failed_index ON t {definition}");
            assert!(matches!(
                conn.execute(&sql).unwrap_err(),
                SqlError::IntegerOverflow
            ));
            if explicit {
                assert!(matches!(
                    conn.execute("COMMIT").unwrap_err(),
                    SqlError::Storage(citadel_core::Error::TransactionFailed)
                ));
            }
            conn.execute("CREATE INDEX failed_index ON t (a)").unwrap();
            assert_indexed_ids(
                conn,
                "SELECT id FROM t WHERE a = 9223372036854775807",
                "failed_index",
                &[2],
            );
            conn.execute("DROP INDEX failed_index").unwrap();
        }
        assert_eq!(
            conn.query("SELECT id, a FROM t ORDER BY id").unwrap().rows,
            vec![
                vec![Value::Integer(1), Value::Integer(1)],
                vec![Value::Integer(2), Value::Integer(i64::MAX)],
            ]
        );
    });
}

#[test]
fn upsert_writes_inverted_indexes_only_for_rows_it_inserts() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, body TEXT, data JSONB)",
        "CREATE INDEX by_body ON t USING fts (body)",
        "CREATE INDEX by_data ON t USING gin (data)",
        "CREATE UNIQUE INDEX by_name ON t (name)",
        "INSERT INTO t VALUES (1,'one','quick fox',CAST('{\"k\":1}' AS JSONB)) ON CONFLICT DO NOTHING",
        "INSERT INTO t VALUES (2,'one','red fox',CAST('{\"k\":2}' AS JSONB)) ON CONFLICT DO NOTHING",
        "INSERT INTO t VALUES (2,'two','blue bird',CAST('{\"k\":3}' AS JSONB)) \
         ON CONFLICT (id) DO UPDATE SET body=excluded.body, data=excluded.data",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_inverted_ids(
        &db,
        &conn,
        "SELECT id FROM t WHERE body @@ to_tsquery('fox')",
        &[1],
    );
    assert_inverted_ids(
        &db,
        &conn,
        "SELECT id FROM t WHERE body @@ phraseto_tsquery('blue bird')",
        &[2],
    );
    for (k, expected) in [(1, &[1][..]), (2, &[][..]), (3, &[2][..])] {
        let sql = format!("SELECT id FROM t WHERE data @> CAST('{{\"k\":{k}}}' AS JSONB)");
        assert_inverted_ids(&db, &conn, &sql, expected);
    }
    conn.execute(
        "INSERT INTO t VALUES (2,'two','red panda',CAST('{\"k\":4}' AS JSONB)) \
         ON CONFLICT (id) DO UPDATE SET body=excluded.body, data=excluded.data",
    )
    .unwrap();
    assert_inverted_ids(
        &db,
        &conn,
        "SELECT id FROM t WHERE body @@ to_tsquery('bird')",
        &[],
    );
    assert_inverted_ids(
        &db,
        &conn,
        "SELECT id FROM t WHERE body @@ phraseto_tsquery('red panda')",
        &[2],
    );
    assert_inverted_ids(
        &db,
        &conn,
        "SELECT id FROM t WHERE data @> CAST('{\"k\":4}' AS JSONB)",
        &[2],
    );
}

#[test]
fn create_inverted_index_populates_existing_rows_without_unrelated_virtuals() {
    for_each_existing_row_index_mode(|db, conn, explicit, concurrently| {
        conn.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT, data JSONB, a INTEGER, \
             g INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL)",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO t (id, body, data, a) VALUES \
             (1, 'quick fox', CAST('{\"role\":\"admin\"}' AS JSONB), 9223372036854775807), \
             (2, 'sleeping dog', CAST('{\"role\":\"member\"}' AS JSONB), 1)",
        )
        .unwrap();
        create_existing_row_index(
            conn,
            explicit,
            &format!("CREATE INDEX {concurrently}by_body ON t USING fts (body)"),
        );
        assert_inverted_ids(
            db,
            conn,
            "SELECT id FROM t WHERE body @@ to_tsquery('fox')",
            &[1],
        );
        create_existing_row_index(
            conn,
            explicit,
            &format!("CREATE INDEX {concurrently}by_data ON t USING gin (data)"),
        );
        assert_inverted_ids(
            db,
            conn,
            "SELECT id FROM t WHERE data @> CAST('{\"role\":\"admin\"}' AS JSONB)",
            &[1],
        );
    });
}

#[test]
fn create_ann_index_populates_existing_filtered_vectors_without_unrelated_virtuals() {
    for_each_existing_row_index_mode(|_db, conn, explicit, concurrently| {
        conn.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, category INTEGER, v VECTOR(2), a INTEGER, \
             g INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL)",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO t (id, category, v, a) VALUES \
             (1, 2, '[0, 0]'::VECTOR(2), 9223372036854775807), \
             (2, 1, '[1, 0]'::VECTOR(2), 9223372036854775807), \
             (3, 1, '[4, 0]'::VECTOR(2), 9223372036854775807)",
        )
        .unwrap();
        create_existing_row_index(
            conn,
            explicit,
            &format!(
                "CREATE INDEX {concurrently}by_vector ON t USING ann (v) \
                 WITH (metric = 'l2', filters = 'category')"
            ),
        );
        assert_eq!(
            conn.query(
                "SELECT id FROM t WHERE category = 1 \
                 ORDER BY v <-> '[0, 0]'::VECTOR(2) LIMIT 2"
            )
            .unwrap()
            .rows,
            vec![vec![Value::Integer(2)], vec![Value::Integer(3)]]
        );
        assert!(conn.ann_cache_status("t", "v").unwrap().is_some());
    });
}

#[test]
fn create_index_decodes_mapped_keys_and_only_required_missing_defaults() {
    for_each_existing_row_index_mode(|db, conn, explicit, concurrently| {
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, removed INTEGER, a INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 99, 1)").unwrap();
        conn.execute("ALTER TABLE t DROP COLUMN removed").unwrap();
        conn.execute("ALTER TABLE t ADD COLUMN label TEXT DEFAULT 'Kept'")
            .unwrap();
        conn.execute("ALTER TABLE t ADD COLUMN poison INTEGER DEFAULT (9223372036854775807 + 1)")
            .unwrap();
        conn.execute("INSERT INTO t (id, a, label, poison) VALUES (2, 2, NULL, NULL)")
            .unwrap();
        create_existing_row_index(
            conn,
            explicit,
            &format!("CREATE INDEX {concurrently}by_label ON t (LOWER(label))"),
        );
        let index_table = citadel_sql::TableSchema::index_table_name("t", "by_label");
        let mut entries = Vec::new();
        db.begin_read()
            .table_for_each(&index_table, |key, value| {
                entries.push((key.to_vec(), value.to_vec()));
                Ok(())
            })
            .unwrap();
        let mut expected = vec![
            (
                citadel_sql::encoding::encode_composite_key(&[
                    Value::Text("kept".into()),
                    Value::Integer(1),
                ]),
                vec![],
            ),
            (
                citadel_sql::encoding::encode_composite_key(&[Value::Null, Value::Integer(2)]),
                vec![],
            ),
        ];
        expected.sort();
        assert_eq!(entries, expected);
        assert_eq!(
            conn.query("SELECT label FROM t WHERE id = 2").unwrap().rows,
            vec![vec![Value::Null]]
        );
    });
}

#[test]
fn create_index_in_explicit_transaction_uses_temp_table_storage() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_db(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TEMP TABLE t (id INTEGER PRIMARY KEY, label TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'first'), (2, 'second')")
        .unwrap();
    create_existing_row_index(&conn, true, "CREATE INDEX by_label ON t (label)");
    assert_indexed_ids(
        &conn,
        "SELECT id FROM t WHERE label = 'first'",
        "by_label",
        &[1],
    );
}

#[test]
fn create_inverted_index_validates_kind_in_every_build_mode() {
    for_each_existing_row_index_mode(|_db, conn, explicit, concurrently| {
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT, data JSONB, a INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'fox', CAST('{}' AS JSONB), 1)")
            .unwrap();
        for (unique, definition, message) in [
            ("", "USING gin (body)", Some("GIN index requires")),
            ("", "USING fts (data)", Some("FTS index requires")),
            ("", "USING ann (a)", Some("ANN index requires")),
            ("UNIQUE ", "USING fts (body)", Some("UNIQUE not supported")),
            ("", "USING fts (body, a)", None),
            ("", "USING gin (data, data)", None),
            ("", "USING fts (LOWER(body))", None),
            ("", "USING gin (COALESCE(data, data))", None),
        ] {
            if explicit {
                conn.execute("BEGIN").unwrap();
            }
            let sql = format!("CREATE {unique}INDEX {concurrently}invalid_index ON t {definition}");
            let error = conn.execute(&sql).unwrap_err();
            assert!(
                matches!(&error, SqlError::Unsupported(text) if message.is_none_or(|message| text.contains(message))),
                "{error:?}"
            );
            if explicit {
                conn.execute("ROLLBACK").unwrap();
            }
            conn.execute("CREATE INDEX invalid_index ON t (a)").unwrap();
            assert_indexed_ids(conn, "SELECT id FROM t WHERE a = 1", "invalid_index", &[1]);
            conn.execute("DROP INDEX invalid_index").unwrap();
        }
    });
}
