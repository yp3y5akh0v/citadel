//! JSON constraints compare the document without rewriting the stored text.

mod arrays;
mod upgrade;

use citadel_sql::{Connection, SqlError, Value};

use crate::answers::{database, shown};

const FIRST: &str = r#"{"a":1, "b":2}"#;
const SAME: &str = r#"{"b":2,"a":1}"#;
const OTHER: &str = r#"{"b":3,"a":1}"#;

#[track_caller]
fn assert_uses_index(conn: &Connection<'_>, sql: &str, params: &[Value], index: &str) {
    let plan = conn
        .query_params(&format!("EXPLAIN {sql}"), params)
        .unwrap()
        .rows;
    let fragment = format!("USING INDEX {index} ");
    assert!(
        plan.iter()
            .any(|row| matches!(row.first(), Some(Value::Text(text)) if text.contains(&fragment))),
        "expected {index} for {sql}, got {plan:?}"
    );
}

#[track_caller]
fn unique_violation(conn: &Connection<'_>, sql: &str) {
    let err = conn.execute(sql).unwrap_err();
    assert!(
        matches!(err, SqlError::UniqueViolation(_)),
        "{sql}: {err:?}"
    );
}

#[track_caller]
fn duplicate(conn: &Connection<'_>, sql: &str) {
    assert!(
        matches!(
            conn.execute(sql),
            Err(SqlError::DuplicateKey | SqlError::UniqueViolation(_))
        ),
        "{sql}"
    );
}

#[test]
fn document_keys_keep_the_spelling_and_reject_equal_values() {
    for column in ["JSON", "JSONB"] {
        for constraint in ["PRIMARY KEY", "UNIQUE", ""] {
            let db = database();
            let conn = Connection::open(&db).unwrap();
            let id_key = if constraint == "PRIMARY KEY" {
                ""
            } else {
                "PRIMARY KEY"
            };
            conn.execute(&format!(
                "CREATE TABLE docs(id INTEGER {id_key}, doc {column} {constraint})"
            ))
            .unwrap();
            if constraint.is_empty() {
                conn.execute("CREATE UNIQUE INDEX doc_key ON docs(doc)")
                    .unwrap();
            }
            conn.execute(&format!(
                "INSERT INTO docs VALUES (1, '{FIRST}'), (2, '{OTHER}')"
            ))
            .unwrap();
            for spelling in [SAME, r#"{ "a":1,"b":2 }"#, r#"{"\u0061":1,"b":2}"#] {
                duplicate(&conn, &format!("INSERT INTO docs VALUES (3, '{spelling}')"));
                duplicate(
                    &conn,
                    &format!("UPDATE docs SET doc='{spelling}' WHERE id=2"),
                );
                let sql = format!("SELECT id FROM docs WHERE doc='{spelling}'");
                assert_eq!(shown(&conn, &sql), ["1"]);
            }
            let sql =
                format!("INSERT INTO docs VALUES (3,'{SAME}') ON CONFLICT(doc) DO UPDATE SET id=3");
            conn.execute(&sql).unwrap();
            assert_eq!(shown(&conn, "SELECT id FROM docs ORDER BY id"), ["2", "3"]);
            if column == "JSON" {
                let params = [Value::Text(SAME.into())];
                let stored = conn
                    .query_params("SELECT doc FROM docs WHERE doc=$1", &params)
                    .unwrap();
                assert_eq!(stored.rows, [vec![Value::Json(FIRST.into())]]);
                conn.execute_params("DELETE FROM docs WHERE doc=$1", &params)
                    .unwrap();
                assert_eq!(shown(&conn, "SELECT id FROM docs"), ["2"]);
            }
        }
    }
}

#[test]
fn indexes_seek_whole_documents_and_scan_for_comparisons_to_scalars() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE docs(doc JSON PRIMARY KEY, other JSON, n INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX by_other ON docs(other)")
        .unwrap();
    conn.execute(&format!(
        "INSERT INTO docs VALUES ('{FIRST}', '{SAME}', 1), ('{OTHER}', '{FIRST}', 2), \
         ('1', '1', 3), ('1.0', '1.0', 4)"
    ))
    .unwrap();
    for begin in [None, Some("BEGIN READ ONLY"), Some("BEGIN")] {
        if let Some(begin) = begin {
            conn.execute(begin).unwrap();
        }
        for (column, index, expected) in [
            ("doc", "__pk_docs", vec!["1"]),
            ("other", "by_other", vec!["1", "2"]),
        ] {
            for value in [
                format!("'{SAME}'"),
                format!("CAST('{FIRST}' AS JSON)"),
                format!("CAST('{FIRST}' AS JSONB)"),
            ] {
                let sql = format!("SELECT n FROM docs WHERE {column}={value} ORDER BY n");
                assert_eq!(shown(&conn, &sql), expected, "{begin:?} {sql}");
                assert_uses_index(&conn, &sql, &[], index);
            }
            assert_eq!(
                shown(
                    &conn,
                    &format!("SELECT n FROM docs WHERE {column}=1 ORDER BY n")
                ),
                ["3", "4"]
            );
            assert_eq!(
                shown(
                    &conn,
                    &format!("SELECT n FROM docs WHERE {column}<CAST('{SAME}' AS JSON) ORDER BY n")
                ),
                ["3", "4"]
            );
        }
        if begin.is_some() {
            conn.execute("ROLLBACK").unwrap();
        }
    }
}

#[test]
fn composite_and_partial_document_keys_follow_sql_equality() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, owner INTEGER, doc JSON, live INTEGER)",
    )
    .unwrap();
    conn.execute("CREATE UNIQUE INDEX active ON items(owner,doc) WHERE live=1")
        .unwrap();
    conn.execute(&format!("INSERT INTO items VALUES (1,1,'{FIRST}',1), (2,2,'{SAME}',1),(3,1,'{SAME}',0),(4,1,NULL,1),(5,1,NULL,1)")).unwrap();
    duplicate(&conn, "UPDATE items SET live=1 WHERE id=3");
    duplicate(&conn, &format!("INSERT INTO items VALUES (6,1,'{SAME}',1)"));
    assert_eq!(
        shown(
            &conn,
            &format!("SELECT id FROM items WHERE owner=1 AND doc='{SAME}' AND live=1")
        ),
        ["1"]
    );
    conn.execute(&format!("INSERT INTO items VALUES (6,1,'{SAME}',0)"))
        .unwrap();
    assert_eq!(
        shown(&conn, "SELECT COUNT(*) FROM items WHERE doc IS NULL"),
        ["2"]
    );
    unique_violation(&conn, "CREATE UNIQUE INDEX all_docs ON items(owner,doc)");
    assert_eq!(shown(&conn, "SELECT COUNT(*) FROM items"), ["6"]);
}

#[test]
fn foreign_keys_follow_documents_across_rewrites_and_deletion() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE parent(doc JSON PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE child(n INTEGER PRIMARY KEY, doc JSON REFERENCES parent(doc) ON UPDATE CASCADE ON DELETE CASCADE)").unwrap();
    conn.execute(&format!("INSERT INTO parent VALUES ('{FIRST}')"))
        .unwrap();
    conn.execute(&format!(
        "INSERT INTO child VALUES (1,'{SAME}'), (2,'{FIRST}')"
    ))
    .unwrap();
    assert!(matches!(
        conn.execute(&format!("INSERT INTO child VALUES (3,'{OTHER}')")),
        Err(SqlError::ForeignKeyViolation(_))
    ));
    conn.execute(&format!("UPDATE parent SET doc='{SAME}'"))
        .unwrap();
    // A spelling change is not a change of identity.
    assert_eq!(
        conn.query("SELECT doc FROM child ORDER BY n").unwrap().rows,
        [
            vec![Value::Json(SAME.into())],
            vec![Value::Json(FIRST.into())]
        ]
    );
    conn.execute(&format!(
        "UPDATE parent SET doc='{OTHER}' WHERE doc='{FIRST}'"
    ))
    .unwrap();
    assert_eq!(
        shown(
            &conn,
            &format!("SELECT n FROM child WHERE doc='{OTHER}' ORDER BY n")
        ),
        ["1", "2"]
    );
    conn.execute(r#"DELETE FROM parent WHERE doc='{"a":1,"b":3}'"#)
        .unwrap();
    assert!(shown(&conn, "SELECT n FROM child").is_empty());
}

#[test]
fn document_keys_fit_compact_numeric_arrays_and_keep_number_types() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE data(id INTEGER PRIMARY KEY, doc JSON UNIQUE)")
        .unwrap();
    let array = format!("[{}0]", "0,".repeat(800));
    conn.execute_params(
        "INSERT INTO data VALUES (1,$1)",
        &[Value::Text(array.clone().into())],
    )
    .unwrap();
    let compact = format!("SELECT id FROM data WHERE doc=CAST('{array}' AS JSONB)");
    assert_eq!(shown(&conn, &compact), ["1"]);
    duplicate(&conn, &format!("INSERT INTO data VALUES(2,' {array} ')"));
    conn.execute("INSERT INTO data VALUES (3,'1'), (4,'1.0'), (5,'9007199254740993'), (6,'9007199254740992.0')").unwrap();
    duplicate(&conn, "INSERT INTO data VALUES(7,'1e0')");
    conn.execute("REINDEX TABLE data").unwrap();
    for (spelling, id) in [
        ("1", "3"),
        ("1.00", "4"),
        ("9007199254740993", "5"),
        ("9007199254740992.0", "6"),
    ] {
        assert_eq!(
            shown(
                &conn,
                &format!("SELECT id FROM data WHERE doc='{spelling}'")
            ),
            [id]
        );
    }
}

#[test]
fn a_failed_statement_leaves_no_partial_keys_in_a_transaction() {
    for keys in [
        "doc JSON PRIMARY KEY,n INTEGER",
        "doc JSON UNIQUE,n INTEGER PRIMARY KEY",
    ] {
        let db = database();
        let conn = Connection::open(&db).unwrap();
        conn.execute(&format!("CREATE TABLE items ({keys})"))
            .unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO items VALUES ('[]', 3)").unwrap();
        conn.execute("SAVEPOINT before_documents").unwrap();
        duplicate(
            &conn,
            &format!("INSERT INTO items VALUES ('{FIRST}',1), ('{SAME}',2)"),
        );
        conn.execute("ROLLBACK TO before_documents").unwrap();
        assert_eq!(shown(&conn, "SELECT n FROM items ORDER BY n"), ["3"]);
        conn.execute("COMMIT").unwrap();
        conn.execute(&format!("INSERT INTO items VALUES ('{SAME}',1)"))
            .unwrap();
        assert_eq!(
            shown(&conn, &format!("SELECT n FROM items WHERE doc='{FIRST}'")),
            ["1"]
        );
    }
}

#[test]
fn document_expression_keys_survive_reopen_and_rebuild() {
    for expression in [
        "(doc)",
        "CAST(body AS JSON)",
        "COALESCE(doc, CAST(body AS JSON))",
        "CASE WHEN owner=1 THEN doc ELSE NULL END",
        "NULLIF(doc, CAST('{}' AS JSON))",
        "JSON_STRIP_NULLS(doc)",
        "TO_JSON(doc)",
        "GREATEST(doc, doc)",
    ] {
        let db = database();
        let conn = Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, owner INTEGER, doc JSON, body TEXT)")
            .unwrap();
        conn.execute(&format!("INSERT INTO t VALUES (1,1,'{FIRST}','{FIRST}')"))
            .unwrap();
        conn.execute(&format!(
            "CREATE UNIQUE INDEX doc_key ON t(owner,{expression})"
        ))
        .unwrap();
        let schema = conn.table_schema("t").unwrap();
        let index = schema.index_by_name("doc_key").unwrap();
        assert_eq!(index.collation_at(1), citadel_sql::types::Collation::Binary);
        assert_eq!(schema.serialize()[0], 15, "{expression}");
        let duplicate_row = format!("INSERT INTO t VALUES(2,1,'{SAME}','{SAME}')");
        duplicate(&conn, &duplicate_row);
        drop(conn);
        let conn = Connection::open(&db).unwrap();
        duplicate(&conn, &duplicate_row);
        conn.execute("REINDEX TABLE t").unwrap();
        duplicate(&conn, &duplicate_row);
        conn.execute(&format!("INSERT INTO t VALUES(2,2,'{SAME}','{SAME}')"))
            .unwrap();
        assert_eq!(
            shown(
                &conn,
                &format!(
                    "SELECT id FROM t WHERE ({expression})=CAST('{SAME}' AS JSON) AND owner=1"
                )
            ),
            ["1"]
        );
    }
}

#[test]
fn casts_choose_the_identity_used_by_an_expression_index() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX doc_key ON t(CAST(body AS JSON))")
        .unwrap();
    conn.execute(&format!("INSERT INTO t VALUES (1,'{FIRST}')"))
        .unwrap();
    let query = format!("SELECT id FROM t WHERE CAST(body AS JSON)='{SAME}'");
    assert_eq!(shown(&conn, &query), ["1"]);
    assert_uses_index(&conn, &query, &[], "doc_key");
    duplicate(&conn, &format!("INSERT INTO t VALUES (2,'{SAME}')"));
    conn.execute("CREATE TABLE exact(id INTEGER PRIMARY KEY, doc JSON)")
        .unwrap();
    conn.execute("CREATE UNIQUE INDEX spelling ON exact(CAST(doc AS TEXT))")
        .unwrap();
    conn.execute(&format!(
        "INSERT INTO exact VALUES(1,'{FIRST}'), (2,'{SAME}')"
    ))
    .unwrap();
    conn.execute("REINDEX TABLE exact").unwrap();
    assert_eq!(
        shown(
            &conn,
            &format!("SELECT id FROM exact WHERE CAST(doc AS TEXT)='{SAME}'")
        ),
        ["2"]
    );
}

#[test]
fn a_numeric_string_member_is_distinct_from_a_number_in_a_unique_key() {
    let db = database();
    let name = "$serde_json::private::Number";
    let object = format!(r#"{{"{name}":"1.0"}}"#);
    let escaped = r#"{"\u0024serde_json::private::Number":"1.0"}"#;
    for kind in ["JSON", "JSONB"] {
        let conn = Connection::open(&db).unwrap();
        let table = format!("docs_{kind}");
        conn.execute(&format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, v {kind} UNIQUE)"
        ))
        .unwrap();
        conn.execute(&format!(
            "INSERT INTO {table} VALUES (1,'1.0'), (2,'{object}')"
        ))
        .unwrap();
        duplicate(
            &conn,
            &format!("INSERT INTO {table} VALUES (3,'{escaped}')"),
        );
        conn.execute(&format!("REINDEX TABLE {table}")).unwrap();
        drop(conn);

        let conn = Connection::open(&db).unwrap();
        for (key, id) in [("1.0", 1), (&object, 2), (escaped, 2)] {
            let query = format!("SELECT id FROM {table} WHERE v = '{key}'");
            assert_eq!(conn.query(&query).unwrap().rows, [vec![Value::Integer(id)]]);
        }
    }
}

fn invalid_document_parameter(col: &str, value: Value) {
    for (id_key, doc_key) in [
        ("PRIMARY KEY", ""),
        ("PRIMARY KEY", "UNIQUE"),
        ("", "PRIMARY KEY"),
    ] {
        let db = database();
        let conn = Connection::open(&db).unwrap();
        conn.execute(&format!(
            "CREATE TABLE docs (id INTEGER {id_key}, v {col} {doc_key})"
        ))
        .unwrap();
        let params = std::slice::from_ref(&value);
        let insert = "INSERT INTO docs VALUES (1, $1)";
        assert!(matches!(
            conn.execute_params(insert, params),
            Err(SqlError::InvalidValue(_))
        ));
        assert!(matches!(
            conn.prepare(insert).unwrap().execute(params),
            Err(SqlError::InvalidValue(_))
        ));
        assert!(conn.query("SELECT * FROM docs").unwrap().rows.is_empty());
        conn.execute("INSERT INTO docs VALUES (1, '1')").unwrap();
        let update = "UPDATE docs SET v = $1";
        assert!(matches!(
            conn.execute_params(update, params),
            Err(SqlError::InvalidValue(_))
        ));
        assert!(matches!(
            conn.prepare(update).unwrap().execute(params),
            Err(SqlError::InvalidValue(_))
        ));
        assert_eq!(
            conn.query("SELECT CAST(v AS TEXT) FROM docs").unwrap().rows,
            [vec![Value::Text("1".into())]]
        );
    }
}

#[test]
fn typed_json_parameters_must_hold_valid_text() {
    invalid_document_parameter("JSON", Value::Json("{".into()));
}

#[test]
fn typed_json_parameters_must_hold_a_binary_header() {
    invalid_document_parameter("JSONB", Value::Jsonb(Vec::new().into()));
}

#[test]
fn typed_json_parameters_must_hold_exactly_one_document() {
    let Value::Jsonb(document) = citadel_sql::json::text_to_jsonb(r#"{"a":1,"b":2}"#).unwrap()
    else {
        unreachable!()
    };
    let mut trailing = document.to_vec();
    trailing.push(0);
    invalid_document_parameter("JSONB", Value::Jsonb(trailing.into()));
}

#[test]
fn typed_json_parameters_are_checked_at_each_sql_entry_point() {
    use citadel_sql::{executor, parser, schema::SchemaManager, ReadBudget};

    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, v JSONB)")
        .unwrap();
    let select = "SELECT v FROM docs WHERE v = $1";
    let insert = "INSERT INTO docs VALUES (1, $1)";
    let invalid = [Value::Jsonb(vec![0x00, 0x00].into())];
    let valid = [citadel_sql::json::text_to_jsonb("{}").unwrap()];
    assert!(matches!(
        conn.watch(select, &invalid),
        Err(SqlError::InvalidValue(_))
    ));
    assert!(matches!(
        conn.query_params_bounded(select, &invalid, &ReadBudget::new(128, 4096)),
        Err(SqlError::InvalidValue(_))
    ));
    assert!(matches!(
        conn.prepare(select).unwrap().query(&invalid),
        Err(SqlError::InvalidValue(_))
    ));
    assert!(matches!(
        conn.execute_params_batch_uncancelled_recovery(&[
            (insert, &valid),
            ("UPDATE docs SET v = $1", &invalid)
        ]),
        Err(SqlError::InvalidValue(_))
    ));
    let mut schema = SchemaManager::load(&db).unwrap();
    let parsed = parser::parse_submitted(insert).unwrap();
    let read = parser::parse_submitted(select).unwrap();
    assert!(matches!(
        executor::execute(&db, &mut schema, &parsed, &invalid),
        Err(SqlError::InvalidValue(_))
    ));
    {
        let mut txn = db.begin_read();
        assert!(matches!(
            executor::execute_with_read(&mut txn, &schema, &read, &invalid),
            Err(SqlError::InvalidValue(_))
        ));
    }
    {
        let mut txn = db.begin_write().unwrap();
        assert!(matches!(
            executor::execute_in_txn(&mut txn, &mut schema, &parsed, &invalid),
            Err(SqlError::InvalidValue(_))
        ));
        let parser::Statement::Insert(ins) = &parsed else {
            unreachable!()
        };
        assert!(matches!(
            executor::exec_insert_in_txn(&mut txn, &schema, ins, &invalid),
            Err(SqlError::InvalidValue(_))
        ));
        txn.commit().unwrap();
    }
    assert!(conn.query("SELECT id FROM docs").unwrap().rows.is_empty());
    conn.execute_params(insert, &valid).unwrap();
    assert_eq!(
        conn.query_params(select, &valid).unwrap().rows,
        [valid.to_vec()]
    );
}

#[test]
fn typed_json_parameters_require_canonical_binary_keys() {
    let db = database();
    let conn = Connection::open(&db).unwrap();
    let bad = [
        vec![0x01],          // null with a length
        vec![0x5c, 1, b'a'], // overlong string header
        vec![0x51, 0xff],
        vec![0x61, 0x30],
        vec![0x71, 0x00],
        vec![0x72, 0x51, b'a'], // key without value
        vec![0x76, 0x51, b'a', 0, 0x51, b'a', 0],
        vec![0x76, 0x51, b'b', 0, 0x51, b'a', 0],
        [&[0x40][..], &f64::NAN.to_le_bytes()].concat(),
    ];
    let stmt = conn.prepare("SELECT $1").unwrap();
    for bytes in bad {
        let value = Value::Jsonb(bytes.into());
        for arg in [
            value.clone(),
            Value::Array(vec![Value::Array(vec![value].into())].into()),
        ] {
            assert!(matches!(
                stmt.query_collect(&[arg]),
                Err(SqlError::InvalidValue(_))
            ));
        }
    }
    for size in [0, 1, 11, 12, 255, 256, 65535, 65536] {
        let text = format!(
            r#"{{"a":[true,null,0,1.25],"b":"{}","ø":false}}"#,
            "x".repeat(size)
        );
        let arg = citadel_sql::json::text_to_jsonb(&text).unwrap();
        assert_eq!(
            stmt.query_collect(std::slice::from_ref(&arg)).unwrap().rows,
            [vec![arg]]
        );
    }
}
