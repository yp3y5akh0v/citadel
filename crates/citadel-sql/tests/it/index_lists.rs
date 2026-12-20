//! Lists of values on a secondary index or within a composite key.

use citadel::{Argon2Profile, Database, DatabaseBuilder};
use citadel_sql::{Connection, ReadBudget, Value};

fn fixture() -> Database {
    let db = DatabaseBuilder::new("")
        .passphrase(b"index-list")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE pairs (tenant INTEGER, code INTEGER, n INTEGER, PRIMARY KEY (tenant, code))",
        "CREATE TABLE items (id INTEGER PRIMARY KEY, tenant INTEGER, code INTEGER, n INTEGER)",
        "CREATE INDEX by_code ON items (code)",
        "CREATE UNIQUE INDEX per_tenant ON items (tenant, code)",
        "BEGIN",
    ] {
        conn.execute(sql).unwrap();
    }
    for tenant in 0..2 {
        for code in 0..256 {
            let values = [tenant, code, 700 - code].map(Value::Integer);
            conn.execute_params("INSERT INTO pairs VALUES ($1, $2, $3)", &values)
                .unwrap();
            conn.execute_params(
                "INSERT INTO items VALUES (2 * $2 + $1, $1, $2, $3)",
                &values,
            )
            .unwrap();
        }
    }
    conn.execute("COMMIT").unwrap();
    drop(conn);
    db
}

fn integers(rows: &[Vec<Value>]) -> Vec<i64> {
    rows.iter()
        .map(|row| match row[0] {
            Value::Integer(n) => n,
            ref other => panic!("expected integer, got {other:?}"),
        })
        .collect()
}

#[test]
fn a_sparse_list_rebinds_only_the_named_keys_under_a_prefix() {
    let db = fixture();
    let conn = Connection::open(&db).unwrap();
    for table in ["pairs", "items"] {
        let sql = format!(
            "SELECT n FROM {table} WHERE tenant = $1 AND code IN ($2, NULL, 99, $3, $3)
             ORDER BY code DESC LIMIT 2 OFFSET 1"
        );
        let prepared = conn.prepare(&sql).unwrap();
        for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
            if let Some(begin) = begin {
                conn.execute(begin).unwrap();
            }
            for (params, expected) in [
                ([1, 3, 220], vec![601, 697]),
                ([0, 25, 99], vec![675]),
                ([1, -8, 309], vec![]),
            ] {
                let args = params.map(Value::Integer);
                let measured = db.measure_scans();
                let rows = prepared.query_collect(&args).unwrap().rows;
                assert_eq!(integers(&rows), expected, "{sql}");
                let scanned = measured.rows_scanned();
                assert!(scanned <= 3, "{sql} visited {scanned}");
            }
            if begin.is_some() {
                conn.execute("ROLLBACK").unwrap();
            }
        }
    }
}

#[test]
fn disjoint_index_reads_count_each_key_once_and_preserve_order() {
    let db = fixture();
    let conn = Connection::open(&db).unwrap();
    let condition = "code IN (220, 3, 99, NULL, 220)";
    for (sql, expected, entries) in [
        (
            format!("SELECT id FROM items WHERE {condition} ORDER BY code DESC, id DESC LIMIT 3 OFFSET 1"),
            vec![440, 199, 198],
            4,
        ),
        (
            format!("SELECT n FROM items WHERE {condition} AND id % 2 = 1 ORDER BY code"),
            vec![697, 601, 480],
            6,
        ),
        (format!("SELECT SUM(n) FROM items WHERE {condition}"), vec![3556], 6),
        (format!("SELECT COUNT(*) FROM items WHERE {condition}"), vec![6], 6),
    ] {
        let measured = db.measure_scans();
        let rows = conn.query(&sql).unwrap().rows;
        assert_eq!(integers(&rows), expected, "{sql}");
        assert_eq!(measured.rows_scanned(), entries, "{sql}");
    }
    conn.execute("BEGIN").unwrap();
    for sql in [
        format!("UPDATE items SET n = -n WHERE {condition} AND id % 2 = 1"),
        format!("DELETE FROM items WHERE {condition} AND n > 0"),
    ] {
        let measured = db.measure_scans();
        conn.execute(&sql).unwrap();
        assert_eq!(measured.rows_scanned(), 6, "{sql}");
    }
    assert_eq!(
        integers(
            &conn
                .query(&format!(
                    "SELECT n FROM items WHERE {condition} ORDER BY id"
                ))
                .unwrap()
                .rows
        ),
        vec![-697, -601, -480]
    );
    conn.execute("ROLLBACK").unwrap();
}

#[test]
fn index_list_reads_do_not_charge_for_values_between_the_probes() {
    let db = fixture();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE bodies (id INTEGER PRIMARY KEY, tag TEXT, body BLOB)")
        .unwrap();
    conn.execute("CREATE INDEX by_tag ON bodies (tag)").unwrap();
    let large = Value::Blob(vec![0; 16000]);
    for (id, tag, body) in [
        (1, "a", Value::Blob(vec![1])),
        (2, "a\0x", large),
        (3, "z", Value::Blob(vec![3])),
    ] {
        conn.execute_params(
            "INSERT INTO bodies VALUES ($1, $2, $3)",
            &[Value::Integer(id), Value::Text(tag.into()), body],
        )
        .unwrap();
    }
    let query = "SELECT id, body FROM bodies WHERE tag IN ('z', NULL, 'a', 'a') ORDER BY tag";
    let rows = conn
        .query_params_bounded(query, &[], &ReadBudget::new(256, 2048))
        .unwrap()
        .rows;
    assert_eq!(integers(&rows), vec![1, 3]);
}

#[test]
fn counting_a_list_uses_only_the_index_when_it_covers_every_conjunct() {
    let db = fixture();
    let conn = Connection::open(&db).unwrap();
    conn.execute("ALTER TABLE items ADD COLUMN body BLOB")
        .unwrap();
    conn.execute_params(
        "UPDATE items SET body = $1 WHERE id = 7",
        &[Value::Blob(vec![1; 16_384])],
    )
    .unwrap();
    for (clause, expected, covered) in [
        ("code IN (99, 3, NULL, 3)", 4, true),
        ("tenant = 1 AND code IN (99, 3, NULL, 3)", 2, true),
        ("code IN (3, 99) AND n > 650", 2, false),
        ("code IN (3, 99) AND code IN (3, 4)", 2, false),
        ("code IN (3, 99) AND code < 99", 2, false),
    ] {
        let sql = format!("SELECT COUNT(*) FROM items WHERE {clause}");
        for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
            if let Some(begin) = begin {
                conn.execute(begin).unwrap();
            }
            let rows = if covered {
                conn.query_params_bounded(&sql, &[], &ReadBudget::new(256, 2048))
            } else {
                conn.query(&sql)
            }
            .unwrap_or_else(|e| panic!("{sql} {begin:?}: {e}"));
            assert_eq!(integers(&rows.rows), vec![expected], "{sql}");
            if begin.is_some() {
                conn.execute("ROLLBACK").unwrap();
            }
        }
        let plan = conn.query(&format!("EXPLAIN {sql}")).unwrap();
        let text = format!("{:?}", plan.rows);
        assert_eq!(text.contains("COVERING"), covered, "{sql} {text}");
    }
}
