use super::*;
use crate::encoding::{encode_composite_key, encode_row};
use crate::types::{Collation, ColumnDef, DataType, IndexDef, IndexKind, TableCheckDef};
use citadel::Database;
use citadel_core::MAX_INLINE_VALUE_SIZE;

fn col(name: &str, dt: DataType, nullable: bool) -> ColumnDef {
    ColumnDef {
        name: name.into(),
        data_type: dt,
        nullable,
        position: 0,
        default_expr: None,
        default_sql: None,
        check_expr: None,
        check_sql: None,
        check_name: None,
        is_with_timezone: false,
        generated_expr: None,
        generated_sql: None,
        generated_kind: None,
        collation: Collation::Binary,
    }
}

fn i(n: i64) -> Value {
    Value::Integer(n)
}

fn schema(name: &str, cs: Vec<ColumnDef>, pk: Vec<u16>) -> TableSchema {
    let cs = cs
        .into_iter()
        .enumerate()
        .map(|(i, mut c)| {
            c.position = i as u16;
            c
        })
        .collect();
    TableSchema::new(name.into(), cs, pk, vec![], vec![], vec![])
}

#[test]
fn compile_update_unknown_table_errors() {
    let mgr = SchemaManager::empty();
    let upd = UpdateStmt {
        table: "missing".into(),
        assignments: vec![("v".into(), Expr::Literal(i(1)))],
        where_clause: None,
        returning: None,
    };
    assert!(CompiledUpdate::try_compile(&mgr, &upd).is_err());
}

fn update_database() -> Database {
    citadel::DatabaseBuilder::new("")
        .passphrase(b"test-passphrase")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

#[test]
fn compiled_update_rhs_nullable_range_reads_each_row_before_generated_columns() {
    for explicit in [false, true] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, a INTEGER, b INTEGER, \
             g INTEGER GENERATED ALWAYS AS (a + b) STORED)",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO t (id, a, b) VALUES (1, 5, 20), (2, 6, 30), (3, 7, NULL), (4, 8, 40)",
        )
        .unwrap();
        let stmt = conn
            .prepare("UPDATE t SET a = b + 1 WHERE id BETWEEN 1 AND 3")
            .unwrap();
        if explicit {
            conn.execute("BEGIN").unwrap();
        }
        assert_eq!(stmt.execute(&[]).unwrap(), 3);
        if explicit {
            conn.execute("COMMIT").unwrap();
        }
        assert_eq!(
            conn.query("SELECT id, a, b, g FROM t ORDER BY id")
                .unwrap()
                .rows,
            vec![
                vec![i(1), i(21), i(20), i(41)],
                vec![i(2), i(31), i(30), i(61)],
                vec![i(3), Value::Null, Value::Null, Value::Null],
                vec![i(4), i(8), i(40), i(48)],
            ],
            "explicit transaction: {explicit}"
        );
    }
}

#[test]
fn compiled_update_rhs_nullable_seq_scan_decodes_after_filtering() {
    for explicit in [false, true] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, a INTEGER, b INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 5, 10), (2, 6, 20), (3, 7, 30)")
            .unwrap();
        let stmt = conn
            .prepare("UPDATE t SET a = b + 1 WHERE b >= 20")
            .unwrap();
        if explicit {
            conn.execute("BEGIN").unwrap();
        }
        assert_eq!(stmt.execute(&[]).unwrap(), 2);
        if explicit {
            conn.execute("COMMIT").unwrap();
        }
        assert_eq!(
            conn.query("SELECT id, a, b FROM t ORDER BY id")
                .unwrap()
                .rows,
            vec![
                vec![i(1), i(5), i(10)],
                vec![i(2), i(21), i(20)],
                vec![i(3), i(31), i(30)],
            ],
            "explicit transaction: {explicit}"
        );
    }
}

#[test]
fn compiled_update_rhs_composite_pk_decodes_non_target_column() {
    for explicit in [false, true] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE t (p INTEGER NOT NULL, q INTEGER NOT NULL, a INTEGER, b INTEGER, \
             PRIMARY KEY (p, q))",
        )
        .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 1, 5, 20), (1, 2, 6, 30), (2, 2, 7, 40)")
            .unwrap();
        let stmt = conn
            .prepare("UPDATE t SET a = b + $1 WHERE p = 1 AND q = 2")
            .unwrap();
        if explicit {
            conn.execute("BEGIN").unwrap();
        }
        assert_eq!(stmt.execute(&[i(3)]).unwrap(), 1);
        if explicit {
            conn.execute("COMMIT").unwrap();
        }
        assert_eq!(
            conn.query("SELECT p, q, a, b FROM t ORDER BY p, q")
                .unwrap()
                .rows,
            vec![
                vec![i(1), i(1), i(5), i(20)],
                vec![i(1), i(2), i(33), i(30)],
                vec![i(2), i(2), i(7), i(40)],
            ],
            "explicit transaction: {explicit}"
        );
    }
}

#[test]
fn compiled_update_rhs_simultaneous_uses_old_values_and_generated_uses_new_values() {
    for not_null in [true, false] {
        for explicit in [false, true] {
            let db = update_database();
            let conn = crate::Connection::open(&db).unwrap();
            let nullable = if not_null { "NOT NULL" } else { "" };
            conn.execute(&format!(
                "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, a INTEGER {nullable}, \
                 b INTEGER {nullable}, c INTEGER {nullable}, \
                 g INTEGER GENERATED ALWAYS AS (a * 100 + b) STORED {nullable})"
            ))
            .unwrap();
            conn.execute("INSERT INTO t (id, a, b, c) VALUES (1, 5, 20, 3), (2, 6, 30, 4)")
                .unwrap();
            let stmt = conn
                .prepare("UPDATE t SET a = b + c, b = a + c WHERE id BETWEEN 1 AND 2")
                .unwrap();
            if explicit {
                conn.execute("BEGIN").unwrap();
            }
            assert_eq!(stmt.execute(&[]).unwrap(), 2);
            if explicit {
                conn.execute("COMMIT").unwrap();
            }
            assert_eq!(
                conn.query("SELECT id, a, b, c, g FROM t ORDER BY id")
                    .unwrap()
                    .rows,
                vec![
                    vec![i(1), i(23), i(8), i(3), i(2308)],
                    vec![i(2), i(34), i(10), i(4), i(3410)],
                ],
                "not null: {not_null}; explicit transaction: {explicit}"
            );
        }
    }
}

#[test]
fn compiled_update_later_overflow_aborts_autocommit() {
    for not_null in [false, true] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        let constraint = if not_null { "NOT NULL" } else { "" };
        conn.execute(&format!(
            "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, v INTEGER {constraint})"
        ))
        .unwrap();
        conn.execute(&format!("INSERT INTO t VALUES (1, 10), (2, {})", i64::MAX))
            .unwrap();
        let read = conn.prepare("SELECT id, v FROM t ORDER BY id").unwrap();
        let before = vec![vec![i(1), i(10)], vec![i(2), i(i64::MAX)]];
        assert_eq!(read.query_collect(&[]).unwrap().rows, before);
        let update = conn
            .prepare("UPDATE t SET v = v + $1 WHERE id BETWEEN 1 AND 2")
            .unwrap();
        assert!(
            matches!(update.execute(&[i(1)]), Err(SqlError::IntegerOverflow)),
            "not null: {not_null}"
        );
        assert_eq!(read.query_collect(&[]).unwrap().rows, before);
        // The failed autocommit releases its writer; a later successful write
        // must also invalidate the already-used SELECT result.
        conn.execute("UPDATE t SET v = 12 WHERE id = 1").unwrap();
        assert_eq!(
            read.query_collect(&[]).unwrap().rows,
            vec![vec![i(1), i(12)], vec![i(2), i(i64::MAX)]]
        );
    }
}

#[test]
fn compiled_update_later_overflow_refuses_explicit_prefix() {
    for commit in [false, true] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        conn.execute(&format!("INSERT INTO t VALUES (1, 10), (2, {})", i64::MAX))
            .unwrap();
        let read = conn.prepare("SELECT id, v FROM t ORDER BY id").unwrap();
        let before = vec![vec![i(1), i(10)], vec![i(2), i(i64::MAX)]];
        assert_eq!(read.query_collect(&[]).unwrap().rows, before);
        let update = conn
            .prepare("UPDATE t SET v = v + 1 WHERE id BETWEEN 1 AND 2")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        assert!(matches!(
            update.execute(&[]),
            Err(SqlError::IntegerOverflow)
        ));
        assert!(matches!(
            conn.query("SELECT 1"),
            Err(SqlError::Storage(citadel_core::Error::TransactionFailed))
        ));
        if commit {
            // A refused COMMIT aborts the failed transaction itself.
            assert!(matches!(
                conn.execute("COMMIT"),
                Err(SqlError::Storage(citadel_core::Error::TransactionFailed))
            ));
        } else {
            conn.execute("ROLLBACK").unwrap();
        }
        assert!(!conn.in_transaction());
        assert_eq!(read.query_collect(&[]).unwrap().rows, before);
        conn.execute("UPDATE t SET v = 12 WHERE id = 1").unwrap();
        assert_eq!(
            read.query_collect(&[]).unwrap().rows,
            vec![vec![i(1), i(12)], vec![i(2), i(i64::MAX)]]
        );
    }
}

#[test]
fn compiled_update_reused_nullable_and_text_width_changes() {
    for explicit in [false, true] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, n INTEGER, s TEXT, tail TEXT NOT NULL)",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO t VALUES (1, NULL, NULL, 'first'), (2, 20, 'seed', 'second'), \
             (3, 30, 'untouched', 'third')",
        )
        .unwrap();
        let update = conn
            .prepare("UPDATE t SET n = $1, s = $2 WHERE id BETWEEN 1 AND 2")
            .unwrap();
        let read = conn
            .prepare("SELECT id, n, s, tail FROM t ORDER BY id")
            .unwrap();
        assert_eq!(read.query_collect(&[]).unwrap().rows.len(), 3);
        if explicit {
            conn.execute("BEGIN").unwrap();
        }
        for (number, text) in [
            (i(7), Value::Text("short".into())),
            (Value::Null, Value::Text("L".repeat(6000).into())),
            (i(8), Value::Null),
            (Value::Null, Value::Text("M".repeat(8000).into())),
            (i(9), Value::Text("x".into())),
            (Value::Null, Value::Null),
        ] {
            assert_eq!(update.execute(&[number.clone(), text.clone()]).unwrap(), 2);
            assert_eq!(
                read.query_collect(&[]).unwrap().rows,
                vec![
                    vec![
                        i(1),
                        number.clone(),
                        text.clone(),
                        Value::Text("first".into())
                    ],
                    vec![i(2), number, text, Value::Text("second".into())],
                    vec![
                        i(3),
                        i(30),
                        Value::Text("untouched".into()),
                        Value::Text("third".into())
                    ],
                ],
                "explicit transaction: {explicit}"
            );
        }
        if explicit {
            conn.execute("COMMIT").unwrap();
        }
        assert_eq!(read.query_collect(&[]).unwrap().rows[0][1], Value::Null);
    }
}

#[test]
fn compiled_update_returning_relocates_generated_columns_after_row_rebuilds() {
    for explicit in [false, true] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, s TEXT, n INTEGER NOT NULL, \
             g TEXT GENERATED ALWAYS AS (COALESCE(s, 'nil') || ':') STORED, \
             h INTEGER GENERATED ALWAYS AS (LENGTH(COALESCE(s, '')) + n) STORED, \
             tail TEXT NOT NULL)",
        )
        .unwrap();
        conn.execute("INSERT INTO t (id, s, n, tail) VALUES (1, 'a', 10, 'first'), (2, 'seed', 20, 'second')")
            .unwrap();
        let update = conn
            .prepare(
                "UPDATE t SET s = $1, n = LENGTH(COALESCE(s, '')) + n WHERE id = $2 \
             RETURNING id, s, n, g, h, tail",
            )
            .unwrap();
        if explicit {
            conn.execute("BEGIN").unwrap();
        }
        let mut old_lengths = [1, 4];
        let mut numbers = [10, 20];
        for (id, text) in [
            (1, Some("L".repeat(6000))),
            (2, None),
            (1, None),
            (2, Some("x".into())),
            (1, Some("tail".into())),
            (2, Some("M".repeat(8000))),
        ] {
            let index = id as usize - 1;
            numbers[index] += old_lengths[index];
            let length = text.as_ref().map_or(0, |value| value.len() as i64);
            let generated = format!("{}:", text.as_deref().unwrap_or("nil"));
            let text = text.map_or(Value::Null, |value| Value::Text(value.into()));
            let expected = vec![
                i(id),
                text.clone(),
                i(numbers[index]),
                Value::Text(generated.into()),
                i(length + numbers[index]),
                Value::Text(if id == 1 { "first" } else { "second" }.into()),
            ];
            assert_eq!(
                update.query_collect(&[text, i(id)]).unwrap().rows,
                vec![expected.clone()],
                "explicit transaction: {explicit}; row: {id}",
            );
            assert_eq!(
                conn.query(&format!("SELECT * FROM t WHERE id = {id}"))
                    .unwrap()
                    .rows,
                vec![expected],
            );
            SCRATCH.with(|scratch| {
                assert!(
                    scratch.borrow().row.capacity() <= MAX_INLINE_VALUE_SIZE,
                    "a large replacement must not remain in the retained point buffer"
                );
            });
            old_lengths[index] = length;
        }
        if explicit {
            conn.execute("COMMIT").unwrap();
        }
    }
}

#[test]
fn compiled_update_nullable_self_arithmetic_preserves_nulls_and_sentinels() {
    for (expression, positive, negative) in [
        ("v + 2", 12, -2),
        ("2 + v", 12, -2),
        ("v - 2", 8, -6),
        ("v * 2", 20, -8),
        ("2 * v", 20, -8),
    ] {
        for explicit in [false, true] {
            let db = update_database();
            let conn = crate::Connection::open(&db).unwrap();
            conn.execute(
                "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, v INTEGER, tail TEXT NOT NULL)",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO t VALUES (1, NULL, 'null'), (2, 10, 'positive'), \
                 (3, -4, 'negative'), (4, 99, 'outside')",
            )
            .unwrap();
            let update = conn
                .prepare(&format!(
                    "UPDATE t SET v = {expression} WHERE id BETWEEN 1 AND 3"
                ))
                .unwrap();
            if explicit {
                conn.execute("BEGIN").unwrap();
            }
            assert_eq!(update.execute(&[]).unwrap(), 3);
            if explicit {
                conn.execute("COMMIT").unwrap();
            }
            assert_eq!(
                conn.query("SELECT id, v, tail FROM t ORDER BY id")
                    .unwrap()
                    .rows,
                vec![
                    vec![i(1), Value::Null, Value::Text("null".into())],
                    vec![i(2), i(positive), Value::Text("positive".into())],
                    vec![i(3), i(negative), Value::Text("negative".into())],
                    vec![i(4), i(99), Value::Text("outside".into())],
                ],
                "expression: {expression}; explicit transaction: {explicit}"
            );
        }
    }
}

#[test]
fn compiled_update_nullable_parameter_changes_integer_null_integer() {
    for explicit in [false, true] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, v INTEGER, tail TEXT NOT NULL)",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO t VALUES (1, NULL, 'first'), (2, 10, 'second'), (3, 30, 'outside')",
        )
        .unwrap();
        let update = conn
            .prepare("UPDATE t SET v = v + $1 WHERE id BETWEEN 1 AND 2")
            .unwrap();
        let read = conn
            .prepare("SELECT id, v, tail FROM t ORDER BY id")
            .unwrap();
        for (operand, expected) in [(i(2), i(12)), (Value::Null, Value::Null), (i(2), i(22))] {
            if expected == i(22) {
                conn.execute("UPDATE t SET v = 20 WHERE id = 2").unwrap();
            }
            if explicit {
                conn.execute("BEGIN").unwrap();
            }
            assert_eq!(update.execute(&[operand]).unwrap(), 2);
            if explicit {
                conn.execute("COMMIT").unwrap();
            }
            assert_eq!(
                read.query_collect(&[]).unwrap().rows,
                vec![
                    vec![i(1), Value::Null, Value::Text("first".into())],
                    vec![i(2), expected.clone(), Value::Text("second".into())],
                    vec![i(3), i(30), Value::Text("outside".into())],
                ]
            );
            assert_eq!(
                stored_update_row(&db, 2),
                crate::encoding::encode_row(&[expected, Value::Text("second".into())]),
                "a NULL parameter must use the resizing path without trailing bytes"
            );
        }
    }
}

fn stored_update_row(db: &Database, id: i64) -> Vec<u8> {
    db.begin_read()
        .table_get(b"t", &encode_composite_key(&[i(id)]))
        .unwrap()
        .unwrap()
}

fn nullable_update_v1_row(value: Option<i64>, tail: &str, sentinel: i64) -> Vec<u8> {
    let mut bytes = 3u16.to_le_bytes().to_vec();
    bytes.push(u8::from(value.is_none()));
    if let Some(value) = value {
        bytes.push(DataType::Integer.type_tag());
        bytes.extend_from_slice(&8u32.to_le_bytes());
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    bytes.push(DataType::Text.type_tag());
    bytes.extend_from_slice(&(tail.len() as u32).to_le_bytes());
    bytes.extend_from_slice(tail.as_bytes());
    bytes.push(DataType::Integer.type_tag());
    bytes.extend_from_slice(&8u32.to_le_bytes());
    bytes.extend_from_slice(&sentinel.to_le_bytes());
    bytes
}

#[test]
fn compiled_update_nullable_v1_null_row_is_not_reencoded() {
    for explicit in [false, true] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, v INTEGER, \
             tail TEXT NOT NULL, sentinel INTEGER NOT NULL)",
        )
        .unwrap();
        let null_row = nullable_update_v1_row(None, "unchanged bytes", 123);
        let integer_row = nullable_update_v1_row(Some(7), "integer tail", 456);
        let mut wtx = db.begin_write().unwrap();
        wtx.table_insert(b"t", &encode_composite_key(&[i(1)]), &null_row)
            .unwrap();
        wtx.table_insert(b"t", &encode_composite_key(&[i(2)]), &integer_row)
            .unwrap();
        wtx.commit().unwrap();
        let update = conn
            .prepare("UPDATE t SET v = v + 2 WHERE id BETWEEN 1 AND 2")
            .unwrap();
        if explicit {
            conn.execute("BEGIN").unwrap();
        }
        assert_eq!(update.execute(&[]).unwrap(), 2);
        if explicit {
            conn.execute("COMMIT").unwrap();
        }
        assert_eq!(stored_update_row(&db, 1), null_row);
        assert_eq!(
            stored_update_row(&db, 2),
            nullable_update_v1_row(Some(9), "integer tail", 456)
        );
        assert_eq!(
            conn.query("SELECT id, v, tail, sentinel FROM t ORDER BY id")
                .unwrap()
                .rows,
            vec![
                vec![
                    i(1),
                    Value::Null,
                    Value::Text("unchanged bytes".into()),
                    i(123)
                ],
                vec![i(2), i(9), Value::Text("integer tail".into()), i(456)],
            ]
        );
    }
}

#[test]
fn compiled_update_nullable_missing_added_slot_materializes_as_null() {
    for explicit in [false, true] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, c0 INTEGER, c1 INTEGER, \
             c2 INTEGER, c3 INTEGER, c4 INTEGER, c5 INTEGER, c6 INTEGER, c7 INTEGER)",
        )
        .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 10, 11, 12, 13, 14, 15, 16, 17), (2, 20, 21, 22, 23, 24, 25, 26, 27)")
            .unwrap();
        let before = [stored_update_row(&db, 1), stored_update_row(&db, 2)];
        conn.execute("ALTER TABLE t ADD COLUMN v INTEGER").unwrap();
        let update = conn
            .prepare("UPDATE t SET v = v + 1 WHERE id BETWEEN 1 AND 2")
            .unwrap();
        if explicit {
            conn.execute("BEGIN").unwrap();
        }
        assert_eq!(update.execute(&[]).unwrap(), 2);
        if explicit {
            conn.execute("COMMIT").unwrap();
        }
        for (index, raw) in before.iter().enumerate() {
            let mut values = crate::encoding::decode_row(raw).unwrap();
            values.push(Value::Null);
            assert_eq!(
                stored_update_row(&db, index as i64 + 1),
                encode_row(&values)
            );
        }
        assert_eq!(
            conn.query("SELECT id, c0, c7, v FROM t ORDER BY id")
                .unwrap()
                .rows,
            vec![
                vec![i(1), i(10), i(17), Value::Null],
                vec![i(2), i(20), i(27), Value::Null]
            ]
        );
    }
}

#[test]
fn compiled_update_nullable_multi_target_preserves_nulls_and_residual_filter() {
    for explicit in [false, true] {
        for residual in [false, true] {
            let db = update_database();
            let conn = crate::Connection::open(&db).unwrap();
            conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, a INTEGER, b INTEGER, tail TEXT NOT NULL)")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1, NULL, 5, 'keep'), (2, 7, NULL, 'skip'), (3, NULL, NULL, 'keep'), (4, 11, 12, 'outside')")
                .unwrap();
            let filter = if residual { " AND tail = 'keep'" } else { "" };
            let update = conn
                .prepare(&format!(
                    "UPDATE t SET a = a + 1, b = b * 2 WHERE id BETWEEN 1 AND 3{filter}"
                ))
                .unwrap();
            if explicit {
                conn.execute("BEGIN").unwrap();
            }
            assert_eq!(update.execute(&[]).unwrap(), if residual { 2 } else { 3 });
            if explicit {
                conn.execute("COMMIT").unwrap();
            }
            assert_eq!(
                conn.query("SELECT id, a, b, tail FROM t ORDER BY id")
                    .unwrap()
                    .rows,
                vec![
                    vec![i(1), Value::Null, i(10), Value::Text("keep".into())],
                    vec![
                        i(2),
                        i(if residual { 7 } else { 8 }),
                        Value::Null,
                        Value::Text("skip".into())
                    ],
                    vec![i(3), Value::Null, Value::Null, Value::Text("keep".into())],
                    vec![i(4), i(11), i(12), Value::Text("outside".into())],
                ]
            );
        }
    }
}

#[test]
fn compiled_update_nullable_first_and_later_overflow_refuses_explicit_prefix() {
    for (first, commit) in [(false, false), (false, true), (true, false), (true, true)] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, v INTEGER)")
            .unwrap();
        let (first_value, last_value) = if first {
            (i(i64::MAX), Value::Null)
        } else {
            (Value::Null, i(i64::MAX))
        };
        conn.execute(&format!(
            "INSERT INTO t VALUES (1, {first_value}), (2, 10), (3, {last_value})"
        ))
        .unwrap();
        let before = vec![
            vec![i(1), first_value],
            vec![i(2), i(10)],
            vec![i(3), last_value],
        ];
        let update = conn
            .prepare("UPDATE t SET v = v + 1 WHERE id BETWEEN 1 AND 3")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        assert!(matches!(
            update.execute(&[]),
            Err(SqlError::IntegerOverflow)
        ));
        assert!(matches!(
            conn.query("SELECT 1"),
            Err(SqlError::Storage(citadel_core::Error::TransactionFailed))
        ));
        if commit {
            assert!(matches!(
                conn.execute("COMMIT"),
                Err(SqlError::Storage(citadel_core::Error::TransactionFailed))
            ));
        } else {
            conn.execute("ROLLBACK").unwrap();
        }
        assert!(!conn.in_transaction());
        assert_eq!(
            conn.query("SELECT id, v FROM t ORDER BY id").unwrap().rows,
            before
        );
        conn.execute("UPDATE t SET v = 12 WHERE id = 2").unwrap();
        assert_eq!(
            conn.query("SELECT v FROM t WHERE id = 2").unwrap().rows,
            vec![vec![i(12)]]
        );
    }
}

#[test]
fn compiled_update_nullable_with_added_default_uses_resizing_path() {
    for explicit in [false, true] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, a INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, NULL), (2, 2), (3, 3)")
            .unwrap();
        let outside = stored_update_row(&db, 3);
        conn.execute("ALTER TABLE t ADD COLUMN b INTEGER NOT NULL DEFAULT 0")
            .unwrap();
        let update = conn
            .prepare("UPDATE t SET a = a + 1, b = 7 WHERE id BETWEEN 1 AND 2")
            .unwrap();
        if explicit {
            conn.execute("BEGIN").unwrap();
        }
        assert_eq!(update.execute(&[]).unwrap(), 2);
        if explicit {
            conn.execute("COMMIT").unwrap();
        }
        assert_eq!(
            conn.query("SELECT id, a, b FROM t ORDER BY id")
                .unwrap()
                .rows,
            vec![
                vec![i(1), Value::Null, i(7)],
                vec![i(2), i(3), i(7)],
                vec![i(3), i(3), i(0)]
            ]
        );
        assert_eq!(stored_update_row(&db, 1), encode_row(&[Value::Null, i(7)]));
        assert_eq!(stored_update_row(&db, 2), encode_row(&[i(3), i(7)]));
        assert_eq!(stored_update_row(&db, 3), outside);
    }
}

#[test]
fn general_admitted_update_materializes_added_defaults_in_both_fast_paths() {
    for fixed_width in [true, false] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER NOT NULL)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)")
            .unwrap();
        let outside = stored_update_row(&db, 3);
        conn.execute("ALTER TABLE t ADD COLUMN b INTEGER DEFAULT 10")
            .unwrap();
        conn.execute("ALTER TABLE t ADD COLUMN tail TEXT DEFAULT 'keep'")
            .unwrap();
        let mut schema = SchemaManager::load(&db).unwrap();
        let updates: &[(&str, u64)] = if fixed_width {
            &[("UPDATE t SET a = a + b WHERE id >= 1 AND id <= 2", 2)]
        } else {
            &[
                ("UPDATE t SET b = b + 1 WHERE id = 1", 1),
                ("UPDATE t SET b = b + 1 WHERE id >= 2 AND id <= 2", 1),
            ]
        };
        for &(sql, expected_count) in updates {
            let statement = crate::parser::parse_sql(sql).unwrap();
            // Use the public interpreted executor: Connection autocompiles
            // these statements and exercises its compiled path separately.
            assert!(matches!(
                super::super::execute(&db, &mut schema, &statement, &[]).unwrap(),
                ExecutionResult::RowsAffected(count) if count == expected_count
            ));
        }
        let expected_b = if fixed_width { 10 } else { 11 };
        let expected_a = |id| if fixed_width { id + 10 } else { id };
        assert_eq!(
            conn.query("SELECT * FROM t ORDER BY id").unwrap().rows,
            vec![
                vec![
                    i(1),
                    i(expected_a(1)),
                    i(expected_b),
                    Value::Text("keep".into())
                ],
                vec![
                    i(2),
                    i(expected_a(2)),
                    i(expected_b),
                    Value::Text("keep".into())
                ],
                vec![i(3), i(3), i(10), Value::Text("keep".into())],
            ]
        );
        for id in 1..=2 {
            assert_eq!(
                stored_update_row(&db, id),
                encode_row(&[i(expected_a(id)), i(expected_b), Value::Text("keep".into())])
            );
        }
        assert_eq!(stored_update_row(&db, 3), outside);
    }
}

#[test]
fn an_interpreted_key_range_update_reaches_the_numbers_under_its_bound_past_a_nan_key() {
    // A fixed-width column is patched in the stored rows and a text rewrites them: each
    // of the two reads the key range on its own.
    for (update, changed) in [
        (
            "UPDATE levels SET marker = 1 WHERE level < 1.0",
            "marker = 1",
        ),
        (
            "UPDATE levels SET note = 'low' WHERE level < 1.0",
            "note = 'low'",
        ),
    ] {
        let db = update_database();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE levels (level REAL PRIMARY KEY, marker INTEGER NOT NULL, note TEXT)",
        )
        .unwrap();
        // Arithmetic gives the NaN with the sign bit set, whose key sorts first.
        for level in [-1.5, 0.5, 2.5, -f64::NAN] {
            conn.execute_params(
                "INSERT INTO levels VALUES ($1, 0, NULL)",
                &[Value::Real(level)],
            )
            .unwrap();
        }
        let mut schema = SchemaManager::load(&db).unwrap();
        let statement = crate::parser::parse_sql(update).unwrap();
        super::super::execute(&db, &mut schema, &statement, &[]).unwrap();
        // Whether the NaN row itself passes the bound is another question than this one.
        let mut numbers: Vec<f64> = conn
            .query(&format!("SELECT level FROM levels WHERE {changed}"))
            .unwrap()
            .rows
            .iter()
            .filter_map(|row| match row[0] {
                Value::Real(level) if !level.is_nan() => Some(level),
                _ => None,
            })
            .collect();
        numbers.sort_by(f64::total_cmp);
        assert_eq!(numbers, [-1.5, 0.5], "{update}");
    }
}

#[test]
fn compiled_update_repeated_target_keeps_final_null_assignment() {
    for explicit in [false, true] {
        for condition in ["id = $1", "id BETWEEN $1 AND $1"] {
            let db = update_database();
            let conn = crate::Connection::open(&db).unwrap();
            conn.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY, x INTEGER, g INTEGER GENERATED ALWAYS AS (COALESCE(x, -1)) STORED)").unwrap();
            conn.execute("INSERT INTO t (id, x) VALUES (1, NULL), (2, 7)")
                .unwrap();
            let update = conn
                .prepare(&format!("UPDATE t SET x = 1, x = NULL WHERE {condition}"))
                .unwrap();
            if explicit {
                conn.execute("BEGIN").unwrap();
            }
            assert_eq!(update.execute(&[i(1)]).unwrap(), 1);
            assert_eq!(
                conn.query("SELECT id, x, g FROM t ORDER BY id")
                    .unwrap()
                    .rows,
                vec![vec![i(1), Value::Null, i(-1)], vec![i(2), i(7), i(7)]]
            );
            if explicit {
                conn.execute("COMMIT").unwrap();
            }
        }
    }
}

#[test]
fn update_scratch_releases_oversized_value_buffers_on_return_error_and_panic() {
    for outcome in 0..3 {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            with_scratch(|scratch| -> Result<()> {
                scratch.row.resize(MAX_INLINE_VALUE_SIZE * 3, 0x5a);
                match outcome {
                    0 => Ok(()),
                    1 => Err(SqlError::InvalidValue("rejected large replacement".into())),
                    2 => panic!("large replacement panicked"),
                    _ => unreachable!(),
                }
            })
        }));
        match outcome {
            0 => assert!(matches!(result, Ok(Ok(())))),
            1 => assert!(matches!(result, Ok(Err(SqlError::InvalidValue(_))))),
            2 => assert!(result.is_err()),
            _ => unreachable!(),
        }
        SCRATCH.with(|scratch| assert_eq!(scratch.borrow().row.capacity(), 0));
    }
}

#[test]
fn update_scratch_releases_rewrite_buffers_after_success_error_and_panic() {
    let original = encode_row(&[Value::Text("small".into())]);
    let large = Value::Text("x".repeat(MAX_INLINE_VALUE_SIZE * 3).into());
    for outcome in 0..3 {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            with_scratch(|scratch| -> Result<()> {
                *scratch = UpdateScratch::default();
                scratch.row.extend_from_slice(&original);
                let mut row = RowEditor::new(&mut scratch.row, &mut scratch.editor);
                row.patch(0, &large)?;
                row.patch(0, &Value::Text("small".into()))?;
                assert_eq!(scratch.row, original);
                // Rewriting the large row back to a small one swaps the large
                // allocation into the scratch, where the guard must release it.
                assert!(scratch.editor.rebuilt.capacity() > MAX_INLINE_VALUE_SIZE);
                match outcome {
                    0 => Ok(()),
                    1 => Err(SqlError::InvalidValue("rejected after rewrite".into())),
                    2 => panic!("panicked after rewrite"),
                    _ => unreachable!(),
                }
            })
        }));
        match outcome {
            0 => assert!(matches!(result, Ok(Ok(())))),
            1 => assert!(matches!(result, Ok(Err(SqlError::InvalidValue(_))))),
            2 => assert!(result.is_err()),
            _ => unreachable!(),
        }
        SCRATCH.with(|scratch| assert_eq!(scratch.borrow().editor.rebuilt.capacity(), 0));
    }

    let place = |rebuilt: &Vec<u8>| (rebuilt.as_ptr(), rebuilt.capacity());
    let retained = with_scratch(|scratch| {
        scratch.editor.rebuilt.reserve(64);
        place(&scratch.editor.rebuilt)
    });
    SCRATCH.with(|scratch| assert_eq!(place(&scratch.borrow().editor.rebuilt), retained));
}

#[test]
fn update_context_proof_checks_nested_and_hidden_expressions() {
    for sql in [
        "a + $1",
        "COALESCE(a, $1)",
        "CASE WHEN a IS NULL THEN $1 ELSE a END",
        "DATE('2024-01-01')",
        "CAST($1 AS TIMESTAMP)",
        "JSONB_PATH_EXISTS(j, '$.a')",
    ] {
        let expr = crate::parser::parse_sql_expr(sql).unwrap();
        assert!(expr_context_free(&expr), "{sql}");
    }
    for sql in [
        "CURRENT_DATE",
        "CURRENT_TIME",
        "CURRENT_TIMESTAMP",
        "LOCALTIMESTAMP",
        "STATEMENT_TIMESTAMP()",
        "CLOCK_TIMESTAMP()",
        "DATE($1)",
        "TIME(a)",
        "DATETIME('n' || 'ow')",
        "COALESCE(a, CURRENT_DATE)",
        "JSONB_PATH_EXISTS(j, $1)",
        "JSONB_PATH_EXISTS_TZ(j, '$.a')",
        "j @? '$.time_tz()'",
        "(SELECT 1) COLLATE NOCASE",
    ] {
        let expr = crate::parser::parse_sql_expr(sql).unwrap();
        assert!(!expr_context_free(&expr), "{sql}");
    }
    let mut table = schema(
        "t",
        vec![
            col("id", DataType::Integer, false),
            col("a", DataType::Integer, true),
        ],
        vec![0],
    );
    let Statement::Update(stmt) =
        crate::parser::parse_sql("UPDATE t SET a=a+$1 WHERE id=$2").unwrap()
    else {
        panic!("expected UPDATE");
    };
    let context_free = |table: &TableSchema| {
        let plan = UpdatePlan::compile(&SchemaManager::empty(), table, &stmt).unwrap();
        plan.unwrap().session_context_free
    };
    assert!(context_free(&table));
    table.columns[1].default_expr = Some(crate::parser::parse_sql_expr("DATE($1)").unwrap());
    assert!(!context_free(&table));
    table.columns[1].default_expr = None;
    // Legacy catalog expressions also fail the temporal proof, even though
    // current persistent-expression DDL rejects this generated definition.
    table.columns[1].generated_expr = Some(crate::parser::parse_sql_expr("CURRENT_DATE").unwrap());
    assert!(!context_free(&table));
    table.columns[1].generated_expr = None;
    let of_session = crate::parser::parse_sql_expr("a > 0 OR CURRENT_DATE IS NULL").unwrap();
    table.check_constraints = vec![TableCheckDef {
        name: None,
        expr: of_session.clone(),
        sql: String::new(),
    }];
    assert!(!context_free(&table));
    table.check_constraints.clear();
    let sql = Some(String::new());
    let kind = IndexKind::BTree;
    let partial = |expr| {
        IndexDef::from_column_lists("p".into(), vec![0], vec![], false, sql, Some(expr), kind)
    };
    table.indices = vec![partial(of_session)];
    assert!(!context_free(&table));
}

#[test]
fn legacy_cross_type_stored_update_rewrites_preserve_neighbors() {
    for text in ["7", "12345678"] {
        for prepared in [false, true] {
            for explicit in [false, true] {
                let db = update_database();
                let conn = crate::Connection::open(&db).unwrap();
                conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,x INTEGER NOT NULL,label TEXT,d INTEGER NOT NULL,sentinel INTEGER NOT NULL)").unwrap();
                // Deliberately create the representation older lazy DEFAULT
                // materialization could persist. The 8-byte text payload is the
                // important fixed-width patch hazard; the 1-byte case must grow.
                let mut wtx = db.begin_write().unwrap();
                for (id, x, label) in [(1, 10, "first"), (2, 20, "second")] {
                    wtx.table_insert(
                        b"t",
                        &encode_composite_key(&[i(id)]),
                        &encode_row(&[
                            i(x),
                            Value::Text(label.into()),
                            Value::Text(text.into()),
                            i(42),
                        ]),
                    )
                    .unwrap();
                }
                wtx.commit().unwrap();
                assert_eq!(
                    conn.query("SELECT d FROM t WHERE id=1").unwrap().rows,
                    vec![vec![Value::Text(text.into())]]
                );
                if explicit {
                    conn.execute("BEGIN").unwrap();
                    conn.execute("SAVEPOINT original").unwrap();
                }
                for sql in [
                    "UPDATE t SET d=9 WHERE id=1",
                    "UPDATE t SET x=x+1 WHERE id=2",
                    "UPDATE t SET d=9 WHERE id BETWEEN 2 AND 3",
                ] {
                    if prepared {
                        assert_eq!(conn.prepare(sql).unwrap().execute(&[]).unwrap(), 1);
                    } else {
                        assert!(matches!(
                            conn.execute(sql).unwrap(),
                            crate::ExecutionResult::RowsAffected(1)
                        ));
                    }
                }
                assert_eq!(
                    conn.query("SELECT * FROM t ORDER BY id").unwrap().rows,
                    vec![
                        vec![i(1), i(10), Value::Text("first".into()), i(9), i(42)],
                        vec![i(2), i(21), Value::Text("second".into()), i(9), i(42)],
                    ]
                );
                if explicit {
                    conn.execute("ROLLBACK TO original").unwrap();
                    assert_eq!(
                        conn.query("SELECT d FROM t ORDER BY id").unwrap().rows,
                        vec![
                            vec![Value::Text(text.into())],
                            vec![Value::Text(text.into())]
                        ]
                    );
                    conn.execute("COMMIT").unwrap();
                } else {
                    assert_eq!(
                        stored_update_row(&db, 2),
                        encode_row(&[i(21), Value::Text("second".into()), i(9), i(42)])
                    );
                }
            }
        }
    }
}

#[test]
fn legacy_range_set_and_generated_rewrites_preserve_snapshots_and_error_rollback() {
    for prepared in [false, true] {
        for explicit in [false, true] {
            for late_error in [false, true] {
                let db = update_database();
                let conn = crate::Connection::open(&db).unwrap();
                conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,x INTEGER NOT NULL,y INTEGER NOT NULL,g INTEGER NOT NULL GENERATED ALWAYS AS(x+y) STORED,sentinel TEXT)").unwrap();
                let overflow_tail = "z".repeat(citadel_core::MAX_INLINE_VALUE_SIZE + 33);
                let old_rows = [
                    vec![i(10), i(20), i(30), Value::Text("first".into())],
                    vec![
                        i(11),
                        Value::Text("12345678".into()),
                        i(32),
                        Value::Text("second".into()),
                    ],
                    vec![
                        i(12),
                        i(22),
                        Value::Text("7".into()),
                        Value::Text("third".into()),
                    ],
                    vec![
                        i(if late_error { i64::MAX } else { 13 }),
                        i(23),
                        Value::Null,
                        Value::Text(overflow_tail.clone().into()),
                    ],
                ];
                let mut original: Vec<Vec<u8>> =
                    old_rows.iter().map(|row| encode_row(row)).collect();
                // A valid V1 row whose legacy TEXT target has the same payload
                // width as INTEGER. Other rows exercise V2 framing and NULLs.
                let mut v1 = 4u16.to_le_bytes().to_vec();
                v1.push(0);
                for value in &old_rows[1] {
                    let payload = match value {
                        Value::Integer(value) => value.to_le_bytes().to_vec(),
                        Value::Text(value) => value.as_bytes().to_vec(),
                        _ => unreachable!(),
                    };
                    v1.push(value.data_type().type_tag());
                    v1.extend_from_slice(&(payload.len() as u32).to_le_bytes());
                    v1.extend_from_slice(&payload);
                }
                original[1] = v1;
                let mut tx = db.begin_write().unwrap();
                for (index, bytes) in original.iter().enumerate() {
                    tx.table_insert(b"t", &encode_composite_key(&[i(index as i64 + 1)]), bytes)
                        .unwrap();
                }
                tx.commit().unwrap();
                let mut old_reader = db.begin_read();
                if explicit {
                    conn.execute("BEGIN").unwrap();
                    conn.execute("SAVEPOINT original").unwrap();
                }
                // x is patched first. Both a later SET target and generated
                // targets can require detached replacement on following rows.
                let sql = "UPDATE t SET x=x+1,y=9 WHERE id BETWEEN 1 AND 4";
                let result = if prepared {
                    conn.prepare(sql).unwrap().execute(&[])
                } else {
                    conn.execute(sql).map(|result| match result {
                        crate::ExecutionResult::RowsAffected(count) => count,
                        _ => panic!("UPDATE must report affected rows"),
                    })
                };
                if late_error {
                    assert!(
                        matches!(result, Err(SqlError::IntegerOverflow)),
                        "{result:?}"
                    );
                } else {
                    assert_eq!(result.unwrap(), 4);
                    let expected: Vec<Vec<Value>> = old_rows
                        .iter()
                        .enumerate()
                        .map(|(index, row)| {
                            vec![
                                i(index as i64 + 1),
                                i(index as i64 + 11),
                                i(9),
                                i(index as i64 + 20),
                                row[3].clone(),
                            ]
                        })
                        .collect();
                    assert_eq!(
                        conn.query("SELECT * FROM t ORDER BY id").unwrap().rows,
                        expected
                    );
                }
                // Even an error after both in-place and deferred rows must not
                // publish that prefix; savepoint rollback restores exact bytes.
                if explicit {
                    conn.execute("ROLLBACK TO original").unwrap();
                    conn.execute("COMMIT").unwrap();
                }
                for (index, bytes) in original.iter().enumerate() {
                    let id = index as i64 + 1;
                    assert_eq!(
                        old_reader
                            .table_get(b"t", &encode_composite_key(&[i(id)]))
                            .unwrap()
                            .as_deref(),
                        Some(bytes.as_slice())
                    );
                    if explicit || late_error {
                        assert_eq!(stored_update_row(&db, id), *bytes);
                    } else {
                        // V1 may remain V1 if all replacements fit its cells;
                        // the public semantics and neighboring values agree.
                        assert_eq!(
                            crate::encoding::decode_row(&stored_update_row(&db, id)).unwrap(),
                            vec![
                                i(index as i64 + 11),
                                i(9),
                                i(index as i64 + 20),
                                old_rows[index][3].clone()
                            ]
                        );
                    }
                }
            }
        }
    }
}
