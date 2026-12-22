use crate::error::{Result, SqlError};
use crate::parser::{
    CreateTriggerStmt, DropTriggerStmt, Expr, Statement, TriggerEvent, TriggerGranularity,
    TriggerTiming,
};
use crate::schema::SchemaManager;
use crate::types::{Collation, ExecutionResult, TriggerDef, Value};

pub(super) const MAX_TRIGGER_DEPTH: usize = 32;

thread_local! {
    static TRIGGER_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn enter_trigger() -> Result<TriggerGuard> {
    TRIGGER_DEPTH.with(|c| {
        let d = c.get();
        if d >= MAX_TRIGGER_DEPTH {
            return Err(SqlError::Unsupported(format!(
                "trigger recursion limit ({MAX_TRIGGER_DEPTH}) exceeded"
            )));
        }
        c.set(d + 1);
        Ok(TriggerGuard)
    })
}

struct TriggerGuard;
impl Drop for TriggerGuard {
    fn drop(&mut self) {
        TRIGGER_DEPTH.with(|c| c.set(c.get().saturating_sub(1)));
    }
}

/// True if any enabled BEFORE/AFTER trigger (row- or statement-level) fires
/// on UPDATE for `table`. Fast lanes must bail so the firing path runs.
pub(super) fn has_update_triggers(schema: &SchemaManager, table: &str) -> bool {
    schema.triggers_for(table).iter().any(|t| {
        t.enabled
            && (t.timing == TriggerTiming::After || t.timing == TriggerTiming::Before)
            && t.events
                .iter()
                .any(|e| matches!(e, TriggerEvent::Update(_)))
    })
}

/// True if any enabled BEFORE/AFTER trigger (row- or statement-level) fires
/// on INSERT for `table`. Fast lanes must bail so the firing path runs.
pub(super) fn has_insert_triggers(schema: &SchemaManager, table: &str) -> bool {
    schema.triggers_for(table).iter().any(|t| {
        t.enabled
            && (t.timing == TriggerTiming::After || t.timing == TriggerTiming::Before)
            && t.events.iter().any(|e| matches!(e, TriggerEvent::Insert))
    })
}

/// True if any enabled BEFORE/AFTER trigger (row- or statement-level) fires
/// on DELETE for `table`. Fast lanes must bail so the firing path runs.
pub(super) fn has_delete_triggers(schema: &SchemaManager, table: &str) -> bool {
    schema.triggers_for(table).iter().any(|t| {
        t.enabled
            && (t.timing == TriggerTiming::After || t.timing == TriggerTiming::Before)
            && t.events.iter().any(|e| matches!(e, TriggerEvent::Delete))
    })
}

pub(super) fn exec_create_trigger_in_txn(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &mut SchemaManager,
    stmt: &CreateTriggerStmt,
) -> Result<ExecutionResult> {
    validate_trigger_shape(stmt, schema)?;

    if schema.find_trigger(&stmt.name).is_some() {
        if stmt.if_not_exists {
            return Ok(ExecutionResult::Ok);
        }
        return Err(SqlError::Unsupported(format!(
            "trigger '{}' already exists",
            stmt.name
        )));
    }

    let target_storage = match schema.get(&stmt.target) {
        Some(ts) => ts.name.clone(),
        None => match schema.get_view(&stmt.target.to_ascii_lowercase()) {
            Some(_) => stmt.target.to_ascii_lowercase(),
            None => return Err(SqlError::TableNotFound(stmt.target.clone())),
        },
    };

    let td = TriggerDef {
        name: stmt.name.to_ascii_lowercase(),
        timing: stmt.timing,
        events: stmt.events.clone(),
        target: target_storage,
        granularity: stmt.granularity,
        referencing: stmt.referencing.clone(),
        when_sql: stmt.when_sql.clone(),
        body_sql: stmt.body_sql.clone(),
        enabled: true,
        created_at_micros: crate::datetime::txn_or_clock_micros(),
    };
    SchemaManager::save_trigger(wtx, &td)?;
    schema.register_trigger(td);
    Ok(ExecutionResult::Ok)
}

pub(super) fn exec_drop_trigger_in_txn(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &mut SchemaManager,
    stmt: &DropTriggerStmt,
) -> Result<ExecutionResult> {
    if schema.find_trigger(&stmt.name).is_none() {
        if stmt.if_exists {
            return Ok(ExecutionResult::Ok);
        }
        return Err(SqlError::Unsupported(format!(
            "trigger '{}' not found",
            stmt.name
        )));
    }
    SchemaManager::delete_trigger(wtx, &stmt.name)?;
    schema.remove_trigger(&stmt.name);
    Ok(ExecutionResult::Ok)
}

fn validate_trigger_shape(stmt: &CreateTriggerStmt, schema: &SchemaManager) -> Result<()> {
    let target_is_view = schema.get_view(&stmt.target.to_ascii_lowercase()).is_some();
    let target_is_table = schema.get(&stmt.target).is_some();

    match stmt.timing {
        TriggerTiming::InsteadOf => {
            if !target_is_view {
                return Err(SqlError::Unsupported(
                    "INSTEAD OF triggers can only be created on views".into(),
                ));
            }
            if stmt.granularity == TriggerGranularity::ForEachStatement {
                return Err(SqlError::Unsupported(
                    "INSTEAD OF triggers must be FOR EACH ROW".into(),
                ));
            }
        }
        TriggerTiming::Before | TriggerTiming::After => {
            if !target_is_table && !target_is_view {
                return Err(SqlError::TableNotFound(stmt.target.clone()));
            }
        }
    }

    for ev in &stmt.events {
        match ev {
            TriggerEvent::Insert | TriggerEvent::Update(_) | TriggerEvent::Delete => {}
        }
    }

    // Public AST callers can supply the expression and persisted SQL separately.
    // Validate both: the trigger fires from the stored SQL.
    let stored_when = stmt
        .when_sql
        .as_deref()
        .map(crate::parser::parse_sql_expr)
        .transpose()?;
    if stmt
        .when_expr
        .as_ref()
        .is_some_and(crate::parser::has_subquery)
        || stored_when
            .as_ref()
            .is_some_and(crate::parser::has_subquery)
    {
        return Err(SqlError::Unsupported(
            "subqueries are not supported in trigger WHEN conditions".into(),
        ));
    }

    for body_stmt in &stmt.body {
        match body_stmt {
            Statement::Insert(_)
            | Statement::Update(_)
            | Statement::Delete(_)
            | Statement::Select(_) => {}
            other => {
                return Err(SqlError::Unsupported(format!(
                    "trigger body may only contain INSERT/UPDATE/DELETE/SELECT, got: {other:?}"
                )));
            }
        }
    }

    Ok(())
}

/// The rows of a firing: OLD and NEW as the event has them, and their columns. A statement
/// trigger has neither row and no columns.
#[derive(Default)]
struct TriggerBindings<'a> {
    old_row: Option<&'a [Value]>,
    new_row: Option<&'a [Value]>,
    columns: &'a [crate::types::ColumnDef],
}

impl TriggerBindings<'_> {
    /// What `row.column` reads in this firing, `row` being OLD or NEW: the column's value,
    /// which keeps the column's collation. A row the event lacks has no column.
    fn value(&self, row: &str, column: &str) -> Result<Expr> {
        let values = if row.eq_ignore_ascii_case("old") {
            self.old_row
        } else {
            self.new_row
        };
        let index = self
            .columns
            .iter()
            .position(|candidate| candidate.name.eq_ignore_ascii_case(column));
        values
            .zip(index)
            .map(|(values, index)| Expr::BoundColumn {
                value: values[index].clone(),
                collation: self.columns[index].collation,
            })
            .ok_or_else(|| SqlError::ColumnNotFound(column.to_ascii_lowercase()))
    }
}

/// `UPDATE OF col_list` narrows: fires only when an affected column appears in the list.
fn event_matches(trigger_ev: &TriggerEvent, fired: FireEvent<'_>) -> bool {
    match (trigger_ev, fired) {
        (TriggerEvent::Insert, FireEvent::Insert) => true,
        (TriggerEvent::Delete, FireEvent::Delete) => true,
        (TriggerEvent::Update(cols), FireEvent::Update { changed_columns }) => {
            if cols.is_empty() {
                true
            } else {
                cols.iter()
                    .any(|c| changed_columns.iter().any(|cc| cc.eq_ignore_ascii_case(c)))
            }
        }
        _ => false,
    }
}

#[derive(Clone, Copy)]
pub(crate) enum FireEvent<'a> {
    Insert,
    Update { changed_columns: &'a [String] },
    Delete,
}

/// Synthetic ColumnDef list for a view's OLD/NEW binding — types default to Text since
/// OLD/NEW lookups return the underlying `Value` directly and never consult them.
pub(crate) fn view_columns_from_aliases(aliases: &[String]) -> Vec<crate::types::ColumnDef> {
    aliases
        .iter()
        .enumerate()
        .map(|(i, name)| crate::types::ColumnDef {
            name: name.to_ascii_lowercase(),
            data_type: crate::types::DataType::Text,
            nullable: true,
            position: i as u16,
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
        })
        .collect()
}

pub(crate) fn has_instead_of(schema: &SchemaManager, target: &str, event: FireEvent<'_>) -> bool {
    has_row_triggers(schema, target, TriggerTiming::InsteadOf, event)
}

fn row_trigger_matches(trigger: &TriggerDef, timing: TriggerTiming, event: FireEvent<'_>) -> bool {
    trigger.enabled
        && trigger.timing == timing
        && trigger.granularity == TriggerGranularity::ForEachRow
        && trigger.events.iter().any(|e| event_matches(e, event))
}

pub(super) fn has_row_triggers(
    schema: &SchemaManager,
    target: &str,
    timing: TriggerTiming,
    event: FireEvent<'_>,
) -> bool {
    schema
        .triggers_for(target)
        .iter()
        .any(|t| row_trigger_matches(t, timing, event))
}

/// Which triggers an event of a table fires around the statement and around each row.
#[derive(Default)]
pub(super) struct FiredTriggers {
    pub(super) before_statement: bool,
    pub(super) before_row: bool,
    pub(super) after_row: bool,
    pub(super) after_statement: bool,
}

impl FiredTriggers {
    pub(super) fn new(schema: &SchemaManager, table: &str, event: FireEvent<'_>) -> Self {
        let mut fired = Self::default();
        for trigger in schema.triggers_for(table) {
            if !trigger.enabled || !trigger.events.iter().any(|e| event_matches(e, event)) {
                continue;
            }
            match (trigger.timing, trigger.granularity) {
                (TriggerTiming::Before, TriggerGranularity::ForEachStatement) => {
                    fired.before_statement = true;
                }
                (TriggerTiming::Before, TriggerGranularity::ForEachRow) => fired.before_row = true,
                (TriggerTiming::After, TriggerGranularity::ForEachRow) => fired.after_row = true,
                (TriggerTiming::After, TriggerGranularity::ForEachStatement) => {
                    fired.after_statement = true;
                }
                (TriggerTiming::InsteadOf, _) => {}
            }
        }
        fired
    }

    pub(super) fn any_row(&self) -> bool {
        self.before_row || self.after_row
    }

    pub(super) fn any(&self) -> bool {
        self.any_row() || self.before_statement || self.after_statement
    }
}

/// Returns `Ok(true)` if an INSTEAD OF trigger handled the event — caller skips real DML.
#[allow(clippy::too_many_arguments)]
pub(crate) fn fire_row_triggers(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    target: &str,
    timing: TriggerTiming,
    event: FireEvent<'_>,
    old_row: Option<&[Value]>,
    new_row: Option<&[Value]>,
    table_cols: &[crate::types::ColumnDef],
) -> Result<bool> {
    let cancel = wtx.cancel_token().cloned();
    let cancel = cancel.as_ref();
    let _guard = enter_trigger()?;
    let candidates = schema
        .triggers_for(target)
        .iter()
        .filter(|t| row_trigger_matches(t, timing, event));
    let bindings = TriggerBindings {
        old_row,
        new_row,
        columns: table_cols,
    };

    let mut handled_instead_of = false;
    for td in candidates {
        let pre_when_pass = match &td.when_sql {
            None => true,
            Some(when_sql) => evaluate_when(schema, when_sql, &bindings, cancel)?,
        };
        if !pre_when_pass {
            continue;
        }
        execute_trigger_body(wtx, schema, &td.body_sql, Some(&bindings))?;
        if td.timing == TriggerTiming::InsteadOf {
            handled_instead_of = true;
        }
    }
    Ok(handled_instead_of)
}

fn evaluate_when(
    schema: &SchemaManager,
    when_sql: &str,
    bindings: &TriggerBindings<'_>,
    cancel: Option<&citadel::CancelToken>,
) -> Result<bool> {
    let when_expr = schema.trigger_condition(when_sql)?;
    let col_map = crate::eval::ColumnMap::new(bindings.columns);
    let row_for_default = bindings.new_row.or(bindings.old_row).unwrap_or(&[]);
    let ctx = crate::eval::EvalCtx::with_old_new(
        &col_map,
        row_for_default,
        bindings.old_row,
        bindings.new_row,
    )
    .with_cancel(cancel);
    let val = crate::eval::eval_expr(&when_expr, &ctx)?;
    Ok(crate::eval::is_truthy(&val))
}

/// `REFERENCING NEW/OLD TABLE AS` is materialized as ephemeral real tables in `wtx`
/// so any scan path resolves them; aliases live on a per-thread stack for the body's run.
#[allow(clippy::too_many_arguments)]
pub(crate) fn fire_statement_triggers(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    target: &str,
    timing: TriggerTiming,
    event: FireEvent<'_>,
    table_cols: &[crate::types::ColumnDef],
    old_rows: &[Vec<Value>],
    new_rows: &[Vec<Value>],
) -> Result<()> {
    let cancel = wtx.cancel_token().cloned();
    let cancel = cancel.as_ref();
    let candidates = schema.triggers_for(target).iter().filter(|t| {
        t.enabled
            && t.timing == timing
            && t.granularity == TriggerGranularity::ForEachStatement
            && t.events.iter().any(|e| event_matches(e, event))
    });

    for td in candidates {
        let _guard = enter_trigger()?;
        if let Some(when_sql) = &td.when_sql {
            if !evaluate_when(schema, when_sql, &TriggerBindings::default(), cancel)? {
                continue;
            }
        }
        let mut storages: Vec<Vec<u8>> = Vec::new();
        let mut aliases: rustc_hash::FxHashMap<String, String> = rustc_hash::FxHashMap::default();
        if let Some(ref tt) = td.referencing {
            if let Some(new_alias) = tt.new_table_alias.as_ref() {
                let storage = format!(
                    "__trans_{}_{}_new",
                    td.name.to_ascii_lowercase(),
                    transition_seq()
                );
                provision_transition_table(wtx, schema, &storage, target, table_cols, new_rows)?;
                aliases.insert(new_alias.to_ascii_lowercase(), storage.clone());
                storages.push(storage.into_bytes());
            }
            if let Some(old_alias) = tt.old_table_alias.as_ref() {
                let storage = format!(
                    "__trans_{}_{}_old",
                    td.name.to_ascii_lowercase(),
                    transition_seq()
                );
                provision_transition_table(wtx, schema, &storage, target, table_cols, old_rows)?;
                aliases.insert(old_alias.to_ascii_lowercase(), storage.clone());
                storages.push(storage.into_bytes());
            }
        }
        let _trans_guard = if aliases.is_empty() {
            None
        } else {
            Some(crate::schema::push_transition_tables(aliases.clone()))
        };

        let body_res = execute_trigger_body(wtx, schema, &td.body_sql, None);

        drop(_trans_guard);
        for storage in &storages {
            let storage_str = std::str::from_utf8(storage).map_err(|_| {
                SqlError::Unsupported("invalid utf8 in transition storage name".into())
            })?;
            schema.unregister_transition_schema(storage_str);
            let _ = wtx.drop_table(storage);
        }
        body_res?;
    }
    Ok(())
}

fn transition_seq() -> u64 {
    thread_local! {
        static SEQ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }
    SEQ.with(|c| {
        let v = c.get() + 1;
        c.set(v);
        v
    })
}

fn provision_transition_table(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    storage_name: &str,
    target_name: &str,
    table_cols: &[crate::types::ColumnDef],
    rows: &[Vec<Value>],
) -> Result<()> {
    let ts = match schema.get(target_name) {
        Some(t) => crate::types::TableSchema::new(
            storage_name.to_string(),
            t.columns.clone(),
            vec![],
            vec![],
            vec![],
            vec![],
        ),
        None => crate::types::TableSchema::new(
            storage_name.to_string(),
            table_cols.to_vec(),
            vec![],
            vec![],
            vec![],
            vec![],
        ),
    };
    // Transition rows encode every logical column, including the base PK.
    ts.validate_storage_layout()?;
    wtx.create_table(storage_name.as_bytes())
        .map_err(SqlError::Storage)?;
    schema.register_transition_schema(storage_name.to_string(), ts);

    // Bypass the regular INSERT path: no constraints, no triggers, row index = storage key.
    let mut key_buf = Vec::with_capacity(8);
    let mut value_buf = Vec::with_capacity(256);
    for (i, row) in rows.iter().enumerate() {
        crate::encoding::encode_int_key_into(i as i64, &mut key_buf);
        crate::encoding::encode_row_into(row, &mut value_buf);
        wtx.table_insert(storage_name.as_bytes(), &key_buf, &value_buf)
            .map_err(SqlError::Storage)?;
        key_buf.clear();
        value_buf.clear();
    }
    Ok(())
}

/// Runs a trigger's stored body. A row trigger passes the rows of its firing, which the
/// body's statements read as OLD and NEW.
fn execute_trigger_body(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    body_sql: &str,
    rows: Option<&TriggerBindings<'_>>,
) -> Result<()> {
    let body = schema.trigger_body(body_sql)?.to_vec();
    let stmts = match rows {
        Some(rows) => {
            crate::parser::bind_trigger_rows(body, &|row, column| rows.value(row, column))?
        }
        None => crate::parser::resolve_stored(body)?,
    };
    for stmt in stmts {
        match &stmt {
            Statement::Insert(ins) => {
                super::dml::exec_insert_in_admitted_txn(wtx, schema, ins, &[])?;
            }
            Statement::Update(upd) => {
                super::write::exec_update_in_txn(wtx, schema, upd)?;
            }
            Statement::Delete(del) => {
                super::write::exec_delete_in_txn(wtx, schema, del)?;
            }
            Statement::Select(sq) => {
                super::cte::exec_select_query_in_txn(wtx, schema, sq)?;
            }
            other => {
                return Err(SqlError::Unsupported(format!(
                    "trigger body cannot execute {other:?}"
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancelled_row_trigger_when_poisoned_the_enclosing_write() {
        use citadel::{Argon2Profile, DatabaseBuilder};

        let dir = tempfile::tempdir().unwrap();
        let db = DatabaseBuilder::new(dir.path().join("trigger-when-cancel.citadel"))
            .passphrase(b"trigger-when-cancel-passphrase")
            .argon2_profile(Argon2Profile::Iot)
            .create()
            .unwrap();
        let conn = crate::Connection::open(&db).unwrap();
        conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        conn.execute(
            "CREATE TRIGGER inspect_body AFTER INSERT ON docs FOR EACH ROW \
             WHEN TO_TSVECTOR(NEW.body) IS NOT NULL BEGIN SELECT 1; END",
        )
        .unwrap();
        conn.execute("BEGIN").unwrap();

        let token = citadel::CancelToken::new();
        db.set_cancel(Some(token.clone()));
        let error = {
            let _cancel = crate::fts::cancel_tokenize_after(token, 1);
            conn.execute("INSERT INTO docs VALUES (1, 'several words to tokenize')")
                .expect_err("the trigger WHEN expression discarded its cancellation token")
        };
        assert!(matches!(
            error,
            SqlError::Storage(citadel_core::Error::Interrupted)
        ));

        db.set_cancel(None);
        let commit_error = conn
            .execute("COMMIT")
            .expect_err("the interrupted trigger left its write transaction committable");
        assert!(matches!(
            commit_error,
            SqlError::Storage(citadel_core::Error::Interrupted)
        ));
        drop(conn);

        let conn = crate::Connection::open(&db).unwrap();
        let result = conn.query("SELECT COUNT(*) FROM docs").unwrap();
        assert_eq!(result.rows, vec![vec![Value::Integer(0)]]);
    }
}
