use super::*;
use crate::parser::SelectColumn;
use citadel::{Argon2Profile, DatabaseBuilder};

fn i(n: i64) -> Value {
    Value::Integer(n)
}

#[test]
fn truncate_returning_admits_each_materialized_value_once_before_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseBuilder::new(dir.path().join("returning-budget.db"))
        .passphrase(b"returning-budget")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT)")
        .unwrap();
    let insert = conn.prepare("INSERT INTO t VALUES($1,$2)").unwrap();
    for id in 0..3 {
        insert
            .execute(&[i(id), Value::Text("x".repeat(12_000).into())])
            .unwrap();
    }
    let schema = SchemaManager::load(&db).unwrap();
    let stmt = DeleteStmt {
        table: "t".into(),
        where_clause: None,
        returning: Some(vec![SelectColumn::AllColumns]),
    };
    let mut max = 0;
    let mut total = 0;
    db.begin_read()
        .table_for_each(b"t", |_, value| {
            max = max.max(value.len());
            total += value.len();
            Ok(())
        })
        .unwrap();
    for allowance in [total - 1, total] {
        let mut writer = db.begin_write().unwrap();
        let budget = citadel_txn::ReadBudget::new(max, allowance);
        writer.set_read_budget(Some(budget.clone()));
        let marker = writer.mutation_marker();
        let result = exec_delete_in_txn(&mut writer, &schema, &stmt);
        if allowance < total {
            assert!(matches!(
                result,
                Err(SqlError::Storage(
                    citadel_core::Error::ReadBudgetExceeded { .. }
                ))
            ));
            assert!(!writer.mutated_since(marker));
            assert!(!writer.is_poisoned());
        } else {
            let ExecutionResult::Query(result) = result.unwrap() else {
                panic!("missing RETURNING result")
            };
            assert_eq!(result.rows.len(), 3);
            assert_eq!(budget.remaining(), 0);
            assert_eq!(writer.table_entry_count(b"t").unwrap(), 0);
        }
        // Dropping restores each attempt, including the successful truncate.
    }
    assert_eq!(
        conn.query("SELECT COUNT(*) FROM t").unwrap().rows,
        [vec![i(3)]]
    );
    assert!(db.manager().integrity_check().unwrap().is_ok());
}

#[test]
fn truncate_returning_checks_the_requested_fk_name_before_alias_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseBuilder::new(dir.path().join("returning-alias.db"))
        .passphrase(b"returning-alias")
        .argon2_profile(Argon2Profile::Iot)
        .create()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE child(id INTEGER PRIMARY KEY, p INTEGER REFERENCES parent(id))")
        .unwrap();
    conn.execute("CREATE TABLE temp_parent(id INTEGER PRIMARY KEY)")
        .unwrap();
    let mut schema = SchemaManager::load(&db).unwrap();
    schema.register_temp_alias("parent", "temp_parent".into());
    let table = schema.get("parent").unwrap();
    assert_eq!(table.name, "temp_parent");
    assert!(schema.child_fks_for(&table.name).is_empty());
    assert!(!schema.child_fks_for("parent").is_empty());
    let stmt = DeleteStmt {
        table: "parent".into(),
        where_clause: None,
        returning: Some(vec![SelectColumn::AllColumns]),
    };
    let mut writer = db.begin_write().unwrap();
    let marker = writer.mutation_marker();
    assert!(try_truncate(&mut writer, &schema, table, "parent", &stmt)
        .unwrap()
        .is_none());
    assert!(!writer.mutated_since(marker));
}

/// Which DELETEs have a plan, and which need the row engine.
#[test]
fn a_plan_is_for_deletes_that_reach_no_further_than_index_entries() {
    let db = DatabaseBuilder::new("")
        .passphrase(b"delete-plan")
        .argon2_profile(Argon2Profile::Iot)
        .create_in_memory()
        .unwrap();
    let conn = crate::Connection::open(&db).unwrap();
    for sql in [
        "CREATE TABLE indexed (id INTEGER PRIMARY KEY, a INTEGER, b TEXT UNIQUE)",
        "CREATE INDEX indexed_a ON indexed (a) WHERE a > 0",
        "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
        "CREATE TABLE children (id INTEGER PRIMARY KEY, p INTEGER REFERENCES parents(id))",
        "CREATE TABLE logged (id INTEGER PRIMARY KEY)",
        "CREATE TRIGGER on_delete AFTER DELETE ON logged FOR EACH ROW BEGIN \
         INSERT INTO parents VALUES (OLD.id); END",
        "CREATE TABLE vectors (id INTEGER PRIMARY KEY, v VECTOR(3))",
        "CREATE INDEX vectors_v ON vectors USING ann (v)",
        "CREATE TABLE computed (id INTEGER PRIMARY KEY, a INTEGER, \
         g INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL)",
    ] {
        conn.execute(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    drop(conn);
    let schema = SchemaManager::load(&db).unwrap();
    for (sql, planned) in [
        ("DELETE FROM indexed WHERE id = 1", true),
        ("DELETE FROM indexed WHERE a > 5 OR b = 'x'", true),
        ("DELETE FROM indexed WHERE id = 1 RETURNING *", true),
        ("DELETE FROM indexed WHERE id = 1 RETURNING a + 1", true),
        ("DELETE FROM indexed WHERE id = 1 RETURNING upper(b)", false),
        ("DELETE FROM indexed WHERE id = 1 RETURNING old.a", false),
        ("DELETE FROM indexed WHERE id = (SELECT 1)", false),
        ("DELETE FROM indexed", false),
        ("DELETE FROM children WHERE id = 1", true),
        ("DELETE FROM parents WHERE id = 1", false),
        ("DELETE FROM logged WHERE id = 1", false),
        ("DELETE FROM vectors WHERE id = 1", false),
        ("DELETE FROM computed WHERE id = 1", true),
        ("DELETE FROM computed WHERE id = 1 RETURNING a, g", true),
    ] {
        let Ok(Statement::Delete(stmt)) = crate::parser::parse_sql(sql) else {
            panic!("{sql}");
        };
        let compiled = CompiledDelete::try_compile(&schema, &stmt).unwrap();
        assert_eq!(compiled.plan.is_some(), planned, "{sql}");
    }
}
