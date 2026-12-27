use super::*;
use crate::parser::{TriggerEvent, TriggerGranularity, TriggerTiming};
use crate::types::TriggerDef;

fn database() -> Database {
    citadel::DatabaseBuilder::new("")
        .passphrase(b"schema-tests")
        .argon2_profile(citadel::Argon2Profile::Iot)
        .create_in_memory()
        .unwrap()
}

fn sample_trigger(name: &str, target: &str) -> TriggerDef {
    TriggerDef {
        name: name.into(),
        timing: TriggerTiming::After,
        events: vec![TriggerEvent::Insert],
        target: target.into(),
        granularity: TriggerGranularity::ForEachRow,
        referencing: None,
        when_sql: None,
        body_sql: "BEGIN INSERT INTO audit VALUES (1); END".into(),
        enabled: true,
        created_at_micros: 1234567,
    }
}

#[test]
fn register_trigger_returns_in_target_lookup() {
    let mut s = SchemaManager::empty();
    s.register_trigger(sample_trigger("t1", "users"));
    let trigs = s.triggers_for("users");
    assert_eq!(trigs.len(), 1);
    assert_eq!(trigs[0].name, "t1");
}

#[test]
fn triggers_sorted_by_name_pg_faithful() {
    let mut s = SchemaManager::empty();
    s.register_trigger(sample_trigger("t_zebra", "users"));
    s.register_trigger(sample_trigger("t_apple", "users"));
    s.register_trigger(sample_trigger("t_mango", "users"));
    let trigs = s.triggers_for("users");
    assert_eq!(trigs[0].name, "t_apple");
    assert_eq!(trigs[1].name, "t_mango");
    assert_eq!(trigs[2].name, "t_zebra");
}

#[test]
fn remove_trigger_removes_from_bucket() {
    let mut s = SchemaManager::empty();
    s.register_trigger(sample_trigger("t1", "users"));
    s.register_trigger(sample_trigger("t2", "users"));
    let removed = s.remove_trigger("t1");
    assert!(removed.is_some());
    let trigs = s.triggers_for("users");
    assert_eq!(trigs.len(), 1);
    assert_eq!(trigs[0].name, "t2");
}

#[test]
fn remove_unknown_trigger_returns_none() {
    let mut s = SchemaManager::empty();
    s.register_trigger(sample_trigger("t1", "users"));
    assert!(s.remove_trigger("does_not_exist").is_none());
}

#[test]
fn set_trigger_enabled_toggles_flag() {
    let mut s = SchemaManager::empty();
    s.register_trigger(sample_trigger("t1", "users"));
    assert!(s.set_trigger_enabled("t1", false));
    assert!(!s.triggers_for("users")[0].enabled);
    assert!(s.set_trigger_enabled("t1", true));
    assert!(s.triggers_for("users")[0].enabled);
}

#[test]
fn set_all_triggers_enabled_flips_target_bucket() {
    let mut s = SchemaManager::empty();
    s.register_trigger(sample_trigger("a", "users"));
    s.register_trigger(sample_trigger("b", "users"));
    s.register_trigger(sample_trigger("c", "users"));
    let count = s.set_all_triggers_enabled("users", false);
    assert_eq!(count, 3);
    for t in s.triggers_for("users") {
        assert!(!t.enabled);
    }
}

#[test]
fn find_trigger_by_name_returns_target() {
    let mut s = SchemaManager::empty();
    s.register_trigger(sample_trigger("audit_users", "users"));
    s.register_trigger(sample_trigger("audit_orders", "orders"));
    let (target, t) = s.find_trigger("audit_orders").unwrap();
    assert_eq!(target, "orders");
    assert_eq!(t.name, "audit_orders");
}

#[test]
fn all_triggers_iterates_across_targets() {
    let mut s = SchemaManager::empty();
    s.register_trigger(sample_trigger("t1", "users"));
    s.register_trigger(sample_trigger("t2", "orders"));
    s.register_trigger(sample_trigger("t3", "users"));
    assert_eq!(s.all_triggers().count(), 3);
}

#[test]
fn generation_bumps_on_register_remove_and_toggle() {
    let mut s = SchemaManager::empty();
    let g0 = s.generation();
    s.register_trigger(sample_trigger("t", "x"));
    let g1 = s.generation();
    assert!(g1 > g0);
    s.set_trigger_enabled("t", false);
    let g2 = s.generation();
    assert!(g2 > g1);
    s.remove_trigger("t");
    let g3 = s.generation();
    assert!(g3 > g2);
}

#[test]
fn restore_snapshot_never_rewinds_generation() {
    let mut s = SchemaManager::empty();
    let snap = s.save_snapshot();
    s.register_trigger(sample_trigger("t1", "users"));
    let before_restore = s.generation();
    s.restore_snapshot(snap);
    assert!(s.generation() > before_restore);
}

#[test]
fn restore_snapshot_without_changes_keeps_generation() {
    // The counter must not move here, or every DML-only savepoint rollback
    // would recompile all prepared statements.
    let mut s = SchemaManager::empty();
    let snap = s.save_snapshot();
    let gen = s.generation();
    s.restore_snapshot(snap);
    assert_eq!(s.generation(), gen);
}

#[test]
fn a_snapshot_shares_the_catalogs_until_they_change() {
    let mut schema = SchemaManager::empty();
    schema.register_trigger(sample_trigger("first", "users"));
    let snapshot = schema.save_snapshot();
    assert!(Arc::ptr_eq(&schema.catalogs, &snapshot.catalogs));

    schema.register_trigger(sample_trigger("second", "users"));
    assert_eq!(schema.triggers_for("users").len(), 2);
    schema.restore_snapshot(snapshot);
    assert_eq!(schema.triggers_for("users").len(), 1);
}

#[test]
fn bump_generation_past_is_strictly_greater() {
    let mut s = SchemaManager::empty();
    let base = s.generation();
    s.bump_generation_past(base + 100);
    assert!(s.generation() > base + 100);
    let cur = s.generation();
    s.bump_generation_past(0);
    assert_eq!(s.generation(), cur);
}

fn view(sql: &str) -> ViewDef {
    ViewDef {
        name: "v".into(),
        sql: sql.into(),
        column_aliases: vec![],
    }
}

#[test]
fn stored_sql_is_parsed_once_in_a_generation() {
    fn check<T>(parsed: impl Fn(&str) -> Arc<T>, [sql, other]: [&str; 2]) {
        assert!(Arc::ptr_eq(&parsed(sql), &parsed(sql)), "{sql}");
        assert!(!Arc::ptr_eq(&parsed(sql), &parsed(other)), "{other}");
    }
    let s = SchemaManager::empty();
    check(
        |sql| s.trigger_body(sql).unwrap(),
        ["DELETE FROM audit", "DELETE FROM other"],
    );
    check(
        |sql| s.trigger_condition(sql).unwrap(),
        ["new.id > 1", "new.id > 2"],
    );
    check(
        |sql| s.view_query(&view(sql)).unwrap(),
        ["SELECT 1", "SELECT 2"],
    );
}

#[test]
fn a_new_generation_drops_the_stored_sql_parsed_before_it() {
    let mut s = SchemaManager::empty();
    s.trigger_body("DELETE FROM audit").unwrap();
    s.trigger_condition("new.id > 1").unwrap();
    s.view_query(&view("SELECT 1")).unwrap();
    s.register_trigger(sample_trigger("t", "x"));
    s.trigger_body("DELETE FROM other").unwrap();
    s.trigger_condition("new.id > 2").unwrap();
    s.view_query(&view("SELECT 2")).unwrap();
    let state = s.statement.borrow();
    assert_eq!(state.trigger_bodies.parsed.len(), 1);
    assert_eq!(state.trigger_conditions.parsed.len(), 1);
    assert_eq!(state.view_queries.parsed.len(), 1);
}

#[test]
fn own_commit_binding_keeps_exact_generation_and_external_ddl_is_admitted() {
    use crate::connection::Connection;
    use crate::types::Value;
    let db = database();
    let conn = Connection::open(&db).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, value INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 7)").unwrap();
    let own_generation = db.manager().commit_generation();
    assert_eq!(
        conn.inner
            .borrow()
            .schema
            .catalog_binding
            .unwrap()
            .commit_generation,
        Some(own_generation)
    );
    let insert = conn.prepare("INSERT INTO t VALUES ($1, $2)").unwrap();
    let other = Connection::open(&db).unwrap();
    other
        .execute("CREATE UNIQUE INDEX unique_value ON t(value)")
        .unwrap();
    let external_generation = db.manager().commit_generation();
    assert!(external_generation > own_generation);
    // Publishing an older completed writer cannot claim the later commit.
    conn.inner
        .borrow_mut()
        .schema
        .bind_committed_catalog(db.manager().instance_id(), own_generation);
    assert!(insert
        .execute(&[Value::Integer(2), Value::Integer(7)])
        .is_err());
    assert_eq!(
        conn.query("SELECT COUNT(*) FROM t").unwrap().rows,
        vec![vec![Value::Integer(1)]]
    );
    insert
        .execute(&[Value::Integer(2), Value::Integer(8)])
        .unwrap();
    assert_eq!(
        conn.inner
            .borrow()
            .schema
            .catalog_binding
            .unwrap()
            .commit_generation,
        Some(db.manager().commit_generation())
    );
}

#[test]
fn commit_binding_does_not_bless_unbound_local_definitions_or_other_owner() {
    let mut schema = SchemaManager::empty();
    schema.catalog_origin = Some(7);
    schema.catalog_stamps = Some([None; 4]);
    schema.catalog_binding = Some(CatalogBinding {
        commit_generation: Some(10),
        local_generation: schema.generation,
    });
    schema.bind_committed_catalog(8, 11);
    assert_eq!(schema.catalog_binding.unwrap().commit_generation, Some(10));
    assert!(schema.is_as_committed());
    schema.bump_generation_past(schema.generation);
    schema.bind_committed_catalog(7, 12);
    assert_eq!(schema.catalog_binding.unwrap().commit_generation, Some(10));
    assert!(!schema.is_as_committed());
}

#[test]
fn a_restored_snapshot_brings_back_which_index_is_missing() {
    let db = database();
    crate::connection::Connection::open(&db)
        .unwrap()
        .execute("CREATE TABLE t (id TEXT COLLATE NOCASE PRIMARY KEY)")
        .unwrap();
    let mut schema = SchemaManager::load(&db).unwrap();
    let complete = schema.save_snapshot();
    let mut table = schema.get("t").unwrap().clone();
    table.indices.clear();
    schema.register(table);
    assert_eq!(schema.missing_constraint_index(), Some("t"));
    schema.restore_snapshot(complete);
    assert_eq!(schema.missing_constraint_index(), None);
}

#[test]
fn unregistering_a_transition_releases_its_schema() {
    let schema = SchemaManager::empty();
    let name = "new_rows";
    let install = || {
        let table = TableSchema::new(name.into(), vec![], vec![], vec![], vec![], vec![]);
        let handle = Arc::downgrade(&table.shared_column_map());
        schema.register_transition_schema(name.into(), table);
        assert!(handle.upgrade().is_some());
        handle
    };
    let first = install();
    let second = install();
    assert!(first.upgrade().is_none());
    schema.unregister_transition_schema(name);
    assert!(second.upgrade().is_none());
}

#[test]
fn trigger_scopes_discard_their_aliases_and_keep_statement_state() {
    let schema = SchemaManager::empty();
    schema.mark_dml_append("before", 20);
    let condition = schema.trigger_condition("new.id > 1").unwrap();
    let stage = |scope: &mut super::transitions::TriggerScope<'_>, name: &str| {
        let table = TableSchema::new(name.into(), vec![], vec![], vec![], vec![], vec![]);
        let weak = Arc::downgrade(&table.shared_column_map());
        scope
            .schema()
            .register_transition_schema(name.into(), table);
        scope.bind("active", name).unwrap();
        weak
    };
    let mut outer = schema.trigger_scope();
    let old = stage(&mut outer, "outside");
    assert_eq!(outer.schema().get("ACTIVE").unwrap().name, "outside");
    assert!(!schema.contains("active"));
    let mut inner = outer.schema().trigger_scope();
    assert_eq!(inner.schema().get("active").unwrap().name, "outside");
    let alias = stage(&mut inner, "inside");
    assert_eq!(inner.schema().get("active").unwrap().name, "inside");
    assert!(Arc::ptr_eq(
        &condition,
        &inner.schema().trigger_condition("new.id > 1").unwrap()
    ));
    inner.schema().mark_dml_append("before", 2);
    inner.schema().mark_dml("after");
    drop(inner);
    assert!(alias.upgrade().is_none());
    assert!(old.upgrade().is_some());
    assert_eq!(outer.schema().get("active").unwrap().name, "outside");
    drop(outer);
    assert!(old.upgrade().is_none());
    assert!(!schema.contains("active"));
    assert!(Arc::ptr_eq(
        &condition,
        &schema.trigger_condition("new.id > 1").unwrap()
    ));
    let changes = schema.drain_dml_dirty();
    assert_eq!(changes.appends, [("before".to_string(), 2)]);
    assert_eq!(changes.mutating, ["after"]);
}

#[test]
fn trigger_scopes_return_statement_state_on_unwind() {
    let schema = SchemaManager::empty();
    schema.mark_dml_append("before", 5);
    let body = "DELETE FROM audit";
    let query = view("SELECT 1");
    let parsed = schema.trigger_body(body).unwrap();
    let cached = schema.view_query(&query).unwrap();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let scope = schema.trigger_scope();
        let inner = scope.schema();
        assert!(schema.statement.try_borrow().is_err());
        assert!(Arc::ptr_eq(&parsed, &inner.trigger_body(body).unwrap()));
        assert!(Arc::ptr_eq(&cached, &inner.view_query(&query).unwrap()));
        inner.mark_dml("during");
        panic!("trigger body failed");
    }));
    let payload = outcome.unwrap_err();
    assert_eq!(payload.downcast_ref::<&str>(), Some(&"trigger body failed"));
    assert!(Arc::ptr_eq(&parsed, &schema.trigger_body(body).unwrap()));
    assert!(Arc::ptr_eq(&cached, &schema.view_query(&query).unwrap()));
    let writes = schema.drain_dml_dirty();
    assert_eq!(writes.appends, [("before".to_string(), 5)]);
    assert_eq!(writes.mutating, ["during"]);
}
