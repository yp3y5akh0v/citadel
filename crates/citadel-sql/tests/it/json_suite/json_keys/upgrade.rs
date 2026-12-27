//! Upgrade from catalogs that indexed the original JSON spelling.
use citadel_sql::encoding::{encode_composite_key, encode_row};
use citadel_sql::schema::SchemaManager;
use citadel_sql::types::Collation;
use citadel_sql::{Connection, SqlError, TableSchema, Value};

use super::{database, duplicate, shown, unique_violation, FIRST, OTHER, SAME};

#[track_caller]
fn requires_reindex<T: std::fmt::Debug>(result: Result<T, SqlError>) {
    let err = result.unwrap_err();
    assert!(
        matches!(&err, SqlError::Unsupported(reason) if reason.contains("REINDEX TABLE")),
        "{err:?}"
    );
}

// The v14 catalog ends after the ANN filter columns. Only the key
// formats in the v15 trailer distinguish a newly built, empty index
// from one created by the earlier engine.
fn version_14(table: &TableSchema) -> TableSchema {
    let mut bytes = table.serialize();
    assert_eq!(bytes[0], 15);
    bytes[0] = 14;
    bytes.truncate(bytes.len() - 1 - table.indices.len());
    let old = TableSchema::deserialize(&bytes).unwrap();
    assert_eq!(old.serialize(), bytes);
    old
}

// Build the primary-key layout that predates document keys. It stores the
// whole spelling in the physical key and has no secondary equality index.
fn legacy(db: &citadel::Database, name: &str, documents: &[&str]) {
    let conn = Connection::open(db).unwrap();
    conn.execute(&format!(
        "CREATE TABLE {name}(doc JSON PRIMARY KEY, n INTEGER)"
    ))
    .unwrap();
    let mut table = conn.table_schema(name).unwrap();
    drop(conn);
    let mut writer = db.begin_write().unwrap();
    for index in table.indices.drain(..) {
        writer
            .drop_table(&TableSchema::index_table_name(name, &index.name))
            .unwrap();
    }
    SchemaManager::save_schema(&mut writer, &version_14(&table)).unwrap();
    for (i, doc) in documents.iter().enumerate() {
        let key = encode_composite_key(&[Value::Json((*doc).into())]);
        let row = encode_row(&[Value::Integer(i as i64 + 1)]);
        writer.table_insert(name.as_bytes(), &key, &row).unwrap();
    }
    writer.commit().unwrap();
}

#[test]
fn old_document_keys_upgrade_atomically_after_conflicts_are_resolved() {
    let db = database();
    legacy(&db, "a", &[FIRST, OTHER]);
    legacy(&db, "b", &[FIRST, SAME]);
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE ordinary(n INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO ordinary VALUES(1)").unwrap();
    for sql in ["REINDEX", "REINDEX TABLE b"] {
        unique_violation(&conn, sql);
        for name in ["a", "b"] {
            let table = conn.table_schema(name).unwrap();
            assert_eq!(table.columns[0].collation, Collation::Binary);
            assert_eq!(table.serialize()[0], 14);
            assert!(table.indices.is_empty());
            assert_eq!(
                shown(&conn, &format!("SELECT n FROM {name} ORDER BY n")),
                ["1", "2"]
            );
        }
    }
    drop(conn);
    let conn = Connection::open(&db).unwrap();
    assert_eq!(
        shown(
            &conn,
            "SELECT COUNT(*) FROM b GROUP BY doc HAVING COUNT(*) > 1"
        ),
        ["2"]
    );
    for sql in [
        format!("INSERT INTO b VALUES ('{OTHER}',3)"),
        "INSERT INTO b SELECT * FROM a".into(),
        format!("UPDATE b SET n=0 WHERE doc='{FIRST}'"),
        format!("DELETE FROM b WHERE doc='{SAME}'"),
    ] {
        requires_reindex(conn.execute(&sql));
        assert_eq!(shown(&conn, "SELECT n FROM b ORDER BY n"), ["1", "2"]);
    }
    conn.execute("DELETE FROM b WHERE n=2").unwrap();
    conn.execute("REINDEX TABLE b").unwrap();
    conn.execute("REINDEX TABLE a").unwrap();
    drop(conn);
    let conn = Connection::open(&db).unwrap();
    for name in ["a", "b"] {
        let table = conn.table_schema(name).unwrap();
        assert_eq!(table.serialize()[0], 15);
        assert_eq!(table.columns[0].collation, Collation::Binary);
        duplicate(&conn, &format!("INSERT INTO {name} VALUES ('{SAME}',9)"));
        conn.execute(&format!("UPDATE {name} SET n=7 WHERE doc='{SAME}'"))
            .unwrap();
        assert_eq!(
            shown(&conn, &format!("SELECT n FROM {name} WHERE doc='{FIRST}'")),
            ["7"]
        );
        assert_eq!(
            conn.query(&format!("SELECT doc FROM {name} WHERE n=7"))
                .unwrap()
                .rows,
            [vec![Value::Json(FIRST.into())]]
        );
    }
}

#[test]
fn upgrading_a_unique_index_keeps_ordinary_columns_writable() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE old(id INTEGER PRIMARY KEY, doc JSON)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX old_docs ON old(doc)")
        .unwrap();
    conn.execute("CREATE TABLE plain(id INTEGER PRIMARY KEY, doc JSON)")
        .unwrap();
    // No rows have been written yet. Both the column and the empty index
    // used BINARY in the previous catalog format.
    let tables = ["old", "plain"].map(|name| conn.table_schema(name).unwrap());
    drop(conn);
    save_tables(&db, &tables);

    let conn = Connection::open(&db).unwrap();
    conn.execute(&format!("INSERT INTO plain VALUES (1,'{FIRST}')"))
        .unwrap();
    let create = "CREATE UNIQUE INDEX plain_docs ON plain(doc)";
    let insert = "INSERT INTO old VALUES (1,$1)";
    let prepared = conn.prepare(insert).unwrap();
    let params = [Value::Text(FIRST.into())];
    conn.execute("REINDEX INDEX old_docs").unwrap();
    requires_reindex(conn.execute(create));
    requires_reindex(prepared.execute(&params));
    conn.execute("REINDEX TABLE old").unwrap();
    prepared.execute(&params).unwrap();
    conn.execute("REINDEX TABLE plain").unwrap();
    conn.execute(create).unwrap();
    for table in ["plain", "old"] {
        duplicate(&conn, &format!("INSERT INTO {table} VALUES(2,'{SAME}')"));
        assert_eq!(
            shown(&conn, &format!("SELECT id FROM {table} WHERE doc='{SAME}'")),
            ["1"]
        );
    }
}

#[test]
fn upgrading_the_parent_reuses_the_child_lookup() {
    let db = database();
    legacy(&db, "parent", &[FIRST]);
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE child(id INTEGER PRIMARY KEY, doc JSON REFERENCES parent(doc)
             ON DELETE CASCADE)",
    )
    .unwrap();
    let child = conn.table_schema("child").unwrap();
    drop(conn);
    assert_eq!(child.indices.len(), 1);
    let lookup = child.indices[0].name.clone();
    save_tables(&db, &[child]);

    let conn = Connection::open(&db).unwrap();
    conn.execute(&format!("INSERT INTO child VALUES (1,'{FIRST}')"))
        .unwrap();
    conn.execute("REINDEX TABLE parent").unwrap();
    conn.execute(&format!("INSERT INTO child VALUES (2,'{SAME}')"))
        .unwrap();
    for pass in 0..2 {
        if pass == 1 {
            conn.execute("REINDEX TABLE child").unwrap();
        }
        let child = conn.table_schema("child").unwrap();
        assert_eq!(child.indices.len(), 1);
        assert_eq!(child.indices[0].name, lookup);
        assert_eq!(child.serialize()[0], 15);
        assert_eq!(child.indices[0].collation_at(0), Collation::Binary);
        conn.execute("BEGIN").unwrap();
        conn.execute(&format!("DELETE FROM parent WHERE doc='{SAME}'"))
            .unwrap();
        assert!(shown(&conn, "SELECT id FROM child").is_empty());
        conn.execute("ROLLBACK").unwrap();
        assert_eq!(shown(&conn, "SELECT id FROM child ORDER BY id"), ["1", "2"]);
    }
}

#[test]
fn legacy_expression_keys_require_rebuilding_even_on_a_text_column() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX parsed ON t(CAST(body AS JSON))")
        .unwrap();
    let table = conn.table_schema("t").unwrap();
    drop(conn);
    save_tables(&db, &[table]);

    let conn = Connection::open(&db).unwrap();
    let insert = format!("INSERT INTO t VALUES (1,'{FIRST}')");
    requires_reindex(conn.execute(&insert));
    conn.execute("REINDEX TABLE t").unwrap();
    conn.execute(&insert).unwrap();
    duplicate(&conn, &format!("INSERT INTO t VALUES (2,'{SAME}')"));
}

fn save_tables(db: &citadel::Database, tables: &[TableSchema]) {
    let mut writer = db.begin_write().unwrap();
    for table in tables {
        SchemaManager::save_schema(&mut writer, &version_14(table)).unwrap();
    }
    writer.commit().unwrap();
}

#[test]
fn refreshing_a_legacy_document_key_requires_explicit_upgrade() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE source (id INTEGER PRIMARY KEY, doc JSON)")
        .unwrap();
    conn.execute(&format!("INSERT INTO source VALUES (1,'{FIRST}')"))
        .unwrap();
    conn.execute("CREATE MATERIALIZED VIEW mirror AS SELECT doc, id FROM source")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX mirror_id ON mirror(id)")
        .unwrap();
    let mut table = conn.table_schema("mirror").unwrap();
    drop(conn);
    let mut writer = db.begin_write().unwrap();
    table.indices.retain(|index| {
        if index.name == "mirror_id" {
            return true;
        }
        writer
            .drop_table(&TableSchema::index_table_name(&table.name, &index.name))
            .unwrap();
        false
    });
    SchemaManager::save_schema(&mut writer, &version_14(&table)).unwrap();
    writer.commit().unwrap();

    let conn = Connection::open(&db).unwrap();
    conn.execute(&format!("INSERT INTO source VALUES (2,'{SAME}')"))
        .unwrap();
    let refresh = [
        "REFRESH MATERIALIZED VIEW mirror",
        "REFRESH MATERIALIZED VIEW CONCURRENTLY mirror",
    ];
    for sql in refresh {
        requires_reindex(conn.execute(sql));
        assert_eq!(
            conn.query("SELECT id FROM mirror").unwrap().rows,
            [vec![Value::Integer(1)]]
        );
    }
    conn.execute("REINDEX TABLE mirror").unwrap();
    for sql in refresh {
        duplicate(&conn, sql);
        assert_eq!(
            conn.query("SELECT id FROM mirror").unwrap().rows,
            [vec![Value::Integer(1)]]
        );
    }
    conn.execute("DELETE FROM source WHERE id=2").unwrap();
    conn.execute(&format!("INSERT INTO source VALUES (2,'{OTHER}')"))
        .unwrap();
    for sql in refresh {
        conn.execute(sql).unwrap();
        assert_eq!(
            conn.query("SELECT id FROM mirror ORDER BY id")
                .unwrap()
                .rows,
            [vec![Value::Integer(1)], vec![Value::Integer(2)]]
        );
    }
}

#[test]
fn reindex_preserves_documents_outside_the_jsonb_text_domain() {
    let db = database();
    let escaped = r#""\u0000""#;
    let object = r#"{"a\u0000":null}"#;
    legacy(&db, "items", &[escaped, object, "null"]);
    let conn = Connection::open(&db).unwrap();
    let lookup = |probe| {
        conn.query_params("SELECT n FROM items WHERE doc = $1", &[probe])
            .unwrap()
            .rows
    };
    for upgrade in [false, true] {
        if upgrade {
            conn.execute("REINDEX TABLE items").unwrap();
        }
        for (text, id) in [(escaped, 1), (object, 2)] {
            assert_eq!(lookup(Value::Json(text.into())), [vec![Value::Integer(id)]]);
            // SQL cannot convert this JSON text to JSONB. A binary string
            // can still hold a zero, so rendering it is not proof of equality.
            assert!(citadel_sql::json::text_to_jsonb(text).is_err());
            let mut binary = Vec::new();
            let node = serde_json::from_str(text).unwrap();
            citadel_sql::json::encode_canonical(&node, &mut binary).unwrap();
            assert!(lookup(Value::Jsonb(binary.into())).is_empty());
        }
        assert_eq!(
            lookup(citadel_sql::json::text_to_jsonb("null").unwrap()),
            [vec![Value::Integer(3)]]
        );
    }
}

#[test]
fn a_reused_index_name_does_not_inherit_the_old_format() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    let create = "CREATE UNIQUE INDEX parsed ON t (CAST(body AS JSON))";
    conn.execute(create).unwrap();
    let table = conn.table_schema("t").unwrap();
    let definition = table.indices[0].clone();
    drop(conn);
    save_tables(&db, &[table]);
    let conn = Connection::open(&db).unwrap();

    conn.execute("BEGIN").unwrap();
    conn.execute("DROP INDEX parsed").unwrap();
    // New definitions must use value keys even before the in-memory
    // catalog has been reloaded. CREATE INDEX itself reloads the table.
    let mut current = conn.table_schema("t").unwrap();
    assert!(current.indices.is_empty());
    current.indices.push(definition);
    assert_eq!(current.serialize()[0], 15);
    conn.execute(create).unwrap();
    conn.execute("COMMIT").unwrap();
    conn.execute(&format!("INSERT INTO t VALUES (1,'{FIRST}')"))
        .unwrap();
    let second = format!("INSERT INTO t VALUES (2,'{SAME}')");
    duplicate(&conn, &second);
    drop(conn);
    let conn = Connection::open(&db).unwrap();
    duplicate(&conn, &second);
    assert_eq!(shown(&conn, "SELECT id FROM t"), ["1"]);
}

#[test]
fn unrelated_tables_keep_the_previous_wire_format() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE ordinary(k INTEGER PRIMARY KEY, body JSONB UNIQUE,label TEXT COLLATE NOCASE UNIQUE)").unwrap();
    let table = conn.table_schema("ordinary").unwrap();
    let bytes = table.serialize();
    assert_eq!(bytes[0], 14);
    assert_eq!(TableSchema::deserialize(&bytes).unwrap().serialize(), bytes);
}

#[test]
fn a_document_function_can_require_value_keys_without_a_json_column() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX encoded ON t(TO_JSON(body))")
        .unwrap();
    let table = conn.table_schema("t").unwrap();
    drop(conn);
    save_tables(&db, &[table]);
    let conn = Connection::open(&db).unwrap();
    let insert = "INSERT INTO t VALUES(1,'sample')";
    requires_reindex(conn.execute(insert));
    conn.execute("REINDEX TABLE t").unwrap();
    conn.execute(insert).unwrap();
    duplicate(&conn, "INSERT INTO t VALUES(2,'sample')");
}

#[test]
fn replacing_the_last_legacy_json_column_uses_current_keys() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, doc JSON, extra JSON)")
        .unwrap();
    conn.execute("CREATE INDEX old_id ON t(TO_JSON(id))")
        .unwrap();
    let table = conn.table_schema("t").unwrap();
    drop(conn);
    save_tables(&db, &[table]);

    let conn = Connection::open(&db).unwrap();
    conn.execute("BEGIN").unwrap();
    // The surviving column and the independent expression index keep their formats.
    conn.execute("ALTER TABLE t DROP COLUMN extra").unwrap();
    assert_eq!(conn.table_schema("t").unwrap().serialize()[0], 14);
    conn.execute("ALTER TABLE t DROP COLUMN doc").unwrap();
    assert_eq!(conn.table_schema("t").unwrap().serialize()[0], 14);

    conn.execute("ALTER TABLE t ADD COLUMN doc JSON").unwrap();
    conn.execute("CREATE UNIQUE INDEX by_doc ON t(doc)")
        .unwrap();
    conn.execute("COMMIT").unwrap();
    conn.execute(&format!("INSERT INTO t VALUES (1,'{FIRST}')"))
        .unwrap();
    drop(conn);

    let conn = Connection::open(&db).unwrap();
    duplicate(&conn, &format!("INSERT INTO t VALUES (2,'{SAME}')"));
    assert_eq!(shown(&conn, "SELECT id FROM t"), ["1"]);
}
