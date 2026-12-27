use super::normalize::normalize;
use super::output_columns::relation_columns;
use super::CteContext;
use crate::error::{Result, SqlError};
use crate::eval::{eval_expr, holds, ColumnMap, EvalCtx};
use crate::parser::{
    CreateTriggerStmt, DropTriggerStmt, Expr, Statement, TriggerEvent, TriggerGranularity,
    TriggerTiming,
};
use crate::schema::SchemaManager;
use crate::types::{ExecutionResult, TableSchema, TriggerDef, Value};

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
            if target_is_view && stmt.granularity == TriggerGranularity::ForEachRow {
                return Err(SqlError::Unsupported(
                    "BEFORE and AFTER triggers on a view must be FOR EACH STATEMENT".into(),
                ));
            }
        }
    }

    check_update_columns(stmt, schema)?;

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

/// Refuses `UPDATE OF` a column that the table or view does not have.
fn check_update_columns(stmt: &CreateTriggerStmt, schema: &SchemaManager) -> Result<()> {
    let ctes = CteContext::default();
    let Some(columns) = relation_columns(schema, &ctes, None, &stmt.target) else {
        return Ok(());
    };
    let columns = ColumnMap::new(&columns);
    let updated = stmt.events.iter().flat_map(|event| match event {
        TriggerEvent::Update(names) => names.as_slice(),
        TriggerEvent::Insert | TriggerEvent::Delete => &[],
    });
    for name in updated {
        columns.resolve(&name.to_ascii_lowercase())?;
    }
    Ok(())
}

/// The rows of a firing: OLD and NEW as the event has them, and the table they are of. A
/// statement trigger has none of these.
#[derive(Default)]
struct TriggerBindings<'a> {
    old_row: Option<&'a [Value]>,
    new_row: Option<&'a [Value]>,
    table: Option<&'a TableSchema>,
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
        let column = column.to_ascii_lowercase();
        let Some((values, table)) = values.zip(self.table) else {
            return Err(SqlError::ColumnNotFound(column));
        };
        let index = table.column_map().resolve(&column)?;
        Ok(Expr::BoundColumn {
            value: values[index].clone(),
            collation: table.columns[index].collation,
        })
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

/// Fires the triggers of `table`, or of the view it stands for, on a row that changes.
pub(crate) fn fire_row_triggers(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    table: &TableSchema,
    timing: TriggerTiming,
    event: FireEvent<'_>,
    old_row: Option<&[Value]>,
    new_row: Option<&[Value]>,
) -> Result<()> {
    let cancel = wtx.cancel_token().cloned();
    let cancel = cancel.as_ref();
    let _guard = enter_trigger()?;
    let candidates = schema
        .triggers_for(&table.name)
        .iter()
        .filter(|t| row_trigger_matches(t, timing, event));
    let bindings = TriggerBindings {
        old_row,
        new_row,
        table: Some(table),
    };

    for td in candidates {
        let pre_when_pass = match &td.when_sql {
            None => true,
            Some(when_sql) => evaluate_when(schema, when_sql, &bindings, cancel)?,
        };
        if pre_when_pass {
            execute_trigger_body(wtx, schema, &td.body_sql, Some(&bindings))?;
        }
    }
    Ok(())
}

fn evaluate_when(
    schema: &SchemaManager,
    when_sql: &str,
    bindings: &TriggerBindings<'_>,
    cancel: Option<&citadel::CancelToken>,
) -> Result<bool> {
    let when_expr = schema.trigger_condition(when_sql)?;
    let no_columns = ColumnMap::new(&[]);
    let row_for_default = bindings.new_row.or(bindings.old_row).unwrap_or(&[]);
    let ctx = EvalCtx::with_old_new(
        bindings
            .table
            .map_or(&no_columns, |table| table.column_map()),
        row_for_default,
        bindings.old_row,
        bindings.new_row,
    )
    .with_cancel(cancel);
    holds(&eval_expr(&when_expr, &ctx)?)
}

/// `REFERENCING NEW/OLD TABLE AS` is materialized as ephemeral real tables in `wtx`
/// so any scan path resolves them. Only this body and its nested triggers see the aliases.
pub(crate) fn fire_statement_triggers(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    table: &TableSchema,
    timing: TriggerTiming,
    event: FireEvent<'_>,
    old_rows: &[Vec<Value>],
    new_rows: &[Vec<Value>],
) -> Result<()> {
    let cancel = wtx.cancel_token().cloned();
    let cancel = cancel.as_ref();
    let candidates = schema.triggers_for(&table.name).iter().filter(|t| {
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
        let Some(tt) = &td.referencing else {
            execute_trigger_body(wtx, schema, &td.body_sql, None)?;
            continue;
        };
        let mut scope = schema.trigger_scope();
        let mut storages = Vec::with_capacity(2);
        let mut result = (|| {
            for (alias, side, rows) in [
                (&tt.new_table_alias, "new", new_rows),
                (&tt.old_table_alias, "old", old_rows),
            ] {
                let Some(alias) = alias else { continue };
                let trigger = td.name.to_ascii_lowercase();
                let storage = format!("__trans_{trigger}_{}_{side}", transition_seq());
                wtx.create_table(storage.as_bytes())
                    .map_err(SqlError::Storage)?;
                storages.push(storage.clone());
                provision_transition_table(wtx, scope.schema(), &storage, table, rows)?;
                scope.bind(alias, &storage)?;
            }
            execute_trigger_body(wtx, scope.schema(), &td.body_sql, None)
        })();
        drop(scope);
        for storage in storages {
            // Clean up both sides even after a failed body. Preserve the first
            // error and propagate a cleanup failure to the statement savepoint.
            result = result.and(
                wtx.drop_table(storage.as_bytes())
                    .map_err(SqlError::Storage),
            );
        }
        result?;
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
    table: &TableSchema,
    rows: &[Vec<Value>],
) -> Result<()> {
    let ts = TableSchema::new(
        storage_name.to_string(),
        table.columns.clone(),
        vec![],
        vec![],
        vec![],
        vec![],
    );
    // Transition rows encode every logical column, including the base PK.
    ts.validate_storage_layout()?;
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
    for mut stmt in stmts {
        normalize(schema, &mut stmt);
        match &stmt {
            Statement::Insert(ins) => {
                super::dml::exec_insert_in_admitted_txn(wtx, schema, ins, &[])?;
            }
            Statement::Update(upd) => {
                super::exec_update_in_txn(wtx, schema, upd)?;
            }
            Statement::Delete(del) => {
                super::exec_delete_in_txn(wtx, schema, del)?;
            }
            Statement::Select(sq) => {
                super::cte::exec_select_query(wtx, schema, sq)?;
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
