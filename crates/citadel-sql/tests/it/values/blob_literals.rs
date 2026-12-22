//! `X'..'` spells a BLOB in SQL text, two hexadecimal digits a byte.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{Connection, SqlError, Value};

fn database() -> Database {
    DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

#[test]
fn a_blob_literal_spells_its_bytes_in_hexadecimal() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE files (id INTEGER PRIMARY KEY, data BLOB DEFAULT X'00ff')",
        "INSERT INTO files VALUES (1, X'DEADBEEF'), (2, x'deadbeef'), (3, X'')",
        "INSERT INTO files (id) VALUES (4)",
    ] {
        conn.execute(sql).unwrap();
    }
    let blob = |bytes: &[u8]| Value::Blob(bytes.to_vec());
    assert_eq!(
        conn.query("SELECT id, data FROM files ORDER BY id")
            .unwrap()
            .rows,
        [
            vec![Value::Integer(1), blob(&[0xDE, 0xAD, 0xBE, 0xEF])],
            vec![Value::Integer(2), blob(&[0xDE, 0xAD, 0xBE, 0xEF])],
            vec![Value::Integer(3), blob(&[])],
            vec![Value::Integer(4), blob(&[0x00, 0xFF])],
        ]
    );
    assert_eq!(
        conn.query("SELECT id FROM files WHERE data = X'deadBEEF' ORDER BY id")
            .unwrap()
            .rows,
        [[Value::Integer(1)], [Value::Integer(2)]]
    );
    assert_eq!(
        conn.query("SELECT X'41', X'00' < X'0001'").unwrap().rows,
        [[blob(&[0x41]), Value::Boolean(true)]]
    );
}

#[test]
fn a_blob_literal_of_anything_but_whole_bytes_is_refused() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    for literal in ["X'ABC'", "X'0'", "X'GG'", "X'+F'", "X'0 0'"] {
        let sql = format!("SELECT {literal}");
        let error = conn.query(&sql).unwrap_err();
        assert!(
            matches!(&error, SqlError::InvalidValue(message) if message.contains(literal)),
            "{sql}: {error:?}"
        );
    }
}
