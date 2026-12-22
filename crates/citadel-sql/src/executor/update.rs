//! UPDATE statements. One that changes nothing but rows and their index entries has a plan, which
//! works on the rows in their stored form. The row engine carries out all others.

use std::cell::{RefCell, RefMut};

use citadel_txn::write_txn::{BatchWrite, WriteTxn};

use super::compile::{ActiveTxnRef, CompiledPlan};
use super::correlated::{
    filter_mutation_correlated_rows, materialize_closed_subqueries, mutation_has_correlated_where,
    CorrelationCtx, SetRowBinder,
};
use super::dml::{exec_subquery_write, materialize_expr, resolve_assignments, update_has_subquery};
use super::helpers::{expr_context_free, filter_keyed_rows, writable_table};
use super::key_source::KeySource;
use super::returning::{ChangedRows, Returning};
use super::row_editor::RowEditor;
use super::row_mutation;
use super::row_update::{RowUpdate, RowUpdater, UpdateScratch};
use super::scan::{collect_keyed_rows_write, copy_passing_rows, KeyRanges, ReadOrder};
use super::triggers::{self, FireEvent};
use super::view::rows_of_view;
use super::CteContext;
use crate::encoding::encode_composite_key_into;
use crate::error::{Result, SqlError};
use crate::eval::{eval_expr, ColumnMap, EvalCtx};
use crate::parser::{BinOp, Expr, Statement, TriggerTiming, UpdateStmt};
use crate::planner::{plan_select, ScanPlan};
use crate::schema::SchemaManager;
use crate::types::{ExecutionResult, TableSchema, Value};

pub struct CompiledUpdate {
    /// The name that the table is stored under.
    table: String,
    plan: Option<UpdatePlan>,
}

impl CompiledUpdate {
    pub fn try_compile(schema: &SchemaManager, stmt: &UpdateStmt) -> Result<Option<Self>> {
        let name = stmt.table.to_ascii_lowercase();
        // The name of a materialized view leads to its backing table as well.
        if schema.get_view(&name).is_some() || schema.get_matview(&name).is_some() {
            return Ok(Some(Self {
                table: name,
                plan: None,
            }));
        }
        let table = schema
            .get(&name)
            .ok_or_else(|| SqlError::TableNotFound(stmt.table.clone()))?;
        Ok(Some(Self {
            table: table.name.clone(),
            plan: UpdatePlan::compile(schema, table, stmt)?,
        }))
    }
}

impl CompiledPlan for CompiledUpdate {
    fn execute(
        &self,
        schema: &SchemaManager,
        stmt: &Statement,
        _params: &[Value],
        txn: ActiveTxnRef<'_, '_>,
    ) -> Result<ExecutionResult> {
        let Statement::Update(stmt) = stmt else {
            return Err(SqlError::Unsupported(
                "CompiledUpdate received non-UPDATE statement".into(),
            ));
        };
        let ActiveTxnRef::Write(wtx) = txn else {
            return Err(SqlError::Unsupported(
                "cannot execute mutating statement inside a read-only transaction".into(),
            ));
        };
        let Some(plan) = &self.plan else {
            return exec_update_in_txn(wtx, schema, stmt);
        };
        let table = schema
            .get(&self.table)
            .ok_or_else(|| SqlError::TableNotFound(stmt.table.clone()))?;
        // No mark_dml: only vector indexes ask for it, and a table with one has no plan.
        with_scratch(|scratch| plan.execute(wtx, table, &stmt.where_clause, scratch))
    }

    fn can_skip_session_context(&self) -> bool {
        self.plan
            .as_ref()
            .is_some_and(|plan| plan.session_context_free)
    }
}

thread_local! {
    static SCRATCH: RefCell<UpdateScratch> = RefCell::default();
}

/// Lends the scratch of this thread. Memory that only a long row needed is given back, even
/// after an error or a panic.
fn with_scratch<R>(run: impl FnOnce(&mut UpdateScratch) -> R) -> R {
    struct Lent<'a>(RefMut<'a, UpdateScratch>);
    impl Drop for Lent<'_> {
        fn drop(&mut self) {
            self.0.shrink();
        }
    }
    SCRATCH.with(|scratch| run(&mut Lent(scratch.borrow_mut()).0))
}

struct UpdatePlan {
    update: RowUpdate,
    /// The key of the one row to change, if the WHERE clause names nothing else.
    key: Option<KeySource>,
    returning: Option<Returning>,
    session_context_free: bool,
}

impl UpdatePlan {
    /// None for a statement that the row engine has to carry out.
    fn compile(
        schema: &SchemaManager,
        table: &TableSchema,
        stmt: &UpdateStmt,
    ) -> Result<Option<Self>> {
        if update_has_subquery(stmt) {
            return Ok(None);
        }
        let assignments = resolve_assignments(table, &stmt.assignments)?;
        let returning = match &stmt.returning {
            None => None,
            Some(list) => match Returning::of(table, list) {
                Some(returning) => Some(returning),
                None => return Ok(None),
            },
        };
        let Some(update) = RowUpdate::compile(schema, table, &assignments, None) else {
            return Ok(None);
        };
        let set_list = stmt.assignments.iter().map(|(_, expr)| expr);
        // A row from before a column was added gets its default, so any of them can be evaluated.
        let of_columns = table.columns.iter().flat_map(|column| {
            let default = column.default_expr.iter();
            default.chain(&column.generated_expr)
        });
        let mut expressions = set_list.chain(&stmt.where_clause).chain(of_columns);
        Ok(Some(Self {
            session_context_free: update.is_context_free(table)
                && expressions.all(expr_context_free),
            update,
            key: KeySource::of_statement(table, &stmt.where_clause),
            returning,
        }))
    }

    fn execute(
        &self,
        wtx: &mut WriteTxn<'_>,
        table: &TableSchema,
        where_clause: &Option<Expr>,
        scratch: &mut UpdateScratch,
    ) -> Result<ExecutionResult> {
        let changed = self.change(wtx, table, where_clause, scratch)?;
        Ok(changed.into_result())
    }

    fn change(
        &self,
        wtx: &mut WriteTxn<'_>,
        table: &TableSchema,
        where_clause: &Option<Expr>,
        scratch: &mut UpdateScratch,
    ) -> Result<ChangedRows<'_>> {
        if let Some(source) = &self.key {
            if source.encode_into(table, &mut scratch.key)? {
                return self.change_key(wtx, table, scratch);
            }
        }
        let scan = plan_select(table, where_clause);
        match &scan {
            ScanPlan::PkLookup {
                pk_values,
                full_cover: true,
            } => {
                encode_composite_key_into(pk_values, &mut scratch.key);
                self.change_key(wtx, table, scratch)
            }
            ScanPlan::PkRangeScan {
                range_conds,
                full_cover: true,
                ..
            } if self.changes_in_place(table) => {
                self.change_ranges(wtx, table, range_conds, scratch)
            }
            scan => self.change_rows(wtx, table, scan, where_clause, scratch),
        }
    }

    /// Changes the row whose key is in the scratch.
    fn change_key(
        &self,
        wtx: &mut WriteTxn<'_>,
        table: &TableSchema,
        scratch: &mut UpdateScratch,
    ) -> Result<ChangedRows<'_>> {
        let UpdateScratch {
            key,
            row,
            values,
            editor,
            expander,
        } = scratch;
        let cancel = wtx.cancel_token().cloned();
        let mut updater = RowUpdater::new(&self.update, table, cancel.clone(), values);
        let mut changed = ChangedRows::new(self.returning.as_ref());
        let name = table.name.as_bytes();
        wtx.table_update_with_buffer(name, key, row, |row| -> Result<()> {
            if let Some(expanded) = expander.expand(table, key, row, cancel.as_ref())? {
                *row = expanded;
            }
            updater.change(key, &mut RowEditor::new(row, editor))?;
            changed.add(table, key, row, cancel.as_ref())
        })?;
        updater.finish(wtx)?;
        Ok(changed)
    }

    fn changes_in_place(&self, table: &TableSchema) -> bool {
        self.returning.is_none()
            && !self.update.reaches_an_index()
            && self.update.keeps_length(table)
    }

    /// Changes the rows of key ranges where they are stored.
    fn change_ranges(
        &self,
        wtx: &mut WriteTxn<'_>,
        table: &TableSchema,
        bounds: &[(BinOp, Value)],
        scratch: &mut UpdateScratch,
    ) -> Result<ChangedRows<'_>> {
        let UpdateScratch {
            values,
            editor,
            expander,
            ..
        } = scratch;
        let cancel = wtx.cancel_token().cloned();
        let mut updater = RowUpdater::new(&self.update, table, cancel.clone(), values);
        let mut changed = ChangedRows::new(None);
        let mut expanded_rows = Vec::new();
        // A SELECT reads exactly these ranges.
        for range in KeyRanges::new(&[], bounds).iter(ReadOrder::Forward) {
            let (name, end) = (table.name.as_bytes(), range.end.as_deref());
            changed.count += wtx.table_update_key_range(name, &range.first, end, |key, row| {
                let mut expanded = expander.expand(table, key, row, cancel.as_ref())?;
                let written = self.update.written_slots(table);
                let mut row = RowEditor::in_place(row, &mut expanded, editor, written)?;
                updater.change_row(key, &mut row)?;
                let in_place = expanded.is_none();
                expanded_rows.extend(expanded.map(|row| (key.to_vec(), row)));
                Ok::<_, SqlError>(Some(in_place))
            })?;
        }
        changed.count += expanded_rows.len() as u64;
        store_rows(wtx, table, expanded_rows)?;
        Ok(changed)
    }

    /// Changes all rows that a scan finds.
    fn change_rows(
        &self,
        wtx: &mut WriteTxn<'_>,
        table: &TableSchema,
        scan: &ScanPlan,
        where_clause: &Option<Expr>,
        scratch: &mut UpdateScratch,
    ) -> Result<ChangedRows<'_>> {
        let UpdateScratch {
            values,
            editor,
            expander,
            ..
        } = scratch;
        let mut found = Vec::new();
        copy_passing_rows(wtx, table, scan, where_clause, &mut found)?;
        let (keys, mut rows): (Vec<_>, Vec<_>) = found.into_iter().unzip();

        let cancel = wtx.cancel_token().cloned();
        let mut updater = RowUpdater::new(&self.update, table, cancel.clone(), values);
        let mut changed = ChangedRows::new(self.returning.as_ref());
        for (key, row) in keys.iter().zip(&mut rows) {
            if let Some(expanded) = expander.expand(table, key, row, cancel.as_ref())? {
                *row = expanded;
            }
            updater.change(key, &mut RowEditor::new(row, editor))?;
            changed.add(table, key, row, cancel.as_ref())?;
        }
        store_rows(wtx, table, keys.iter().zip(rows).collect())?;
        updater.finish(wtx)?;
        Ok(changed)
    }
}

/// Replaces rows that are stored under the same keys.
fn store_rows<K: AsRef<[u8]> + Ord>(
    wtx: &mut WriteTxn<'_>,
    table: &TableSchema,
    rows: Vec<(K, Vec<u8>)>,
) -> Result<()> {
    let rows = rows.into_iter();
    let mut puts: Vec<_> = rows.map(|(key, row)| (key, BatchWrite::Put(row))).collect();
    // An index finds the rows in its own order.
    puts.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
    wtx.table_write_sorted(table.name.as_bytes(), &puts)
        .map_err(SqlError::Storage)?;
    Ok(())
}

pub(super) fn exec_update_in_txn(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    stmt: &UpdateStmt,
) -> Result<ExecutionResult> {
    let cancel = wtx.cancel_token().cloned();
    let cancel = cancel.as_ref();
    let name = stmt.table.to_ascii_lowercase();
    if let Some(view) = schema.get_view(&name) {
        let event = FireEvent::Update {
            changed_columns: &[],
        };
        if !triggers::has_instead_of(schema, &name, event) {
            return Err(SqlError::CannotModifyView(stmt.table.clone()));
        }
        return update_view(wtx, schema, &name, &view.column_aliases, stmt);
    }
    let table = writable_table(schema, &stmt.table)?;
    let ctx = CorrelationCtx {
        outer_schema: table,
        outer_alias: Some(&stmt.table),
    };
    let ctes = CteContext::default();
    let mut correlated_rows = None;
    let rewritten;
    let stmt = if mutation_has_correlated_where(wtx, &stmt.where_clause, &ctx, schema)? {
        let mut rows = collect_keyed_rows_write(wtx, table, &None)?;
        let remaining = filter_mutation_correlated_rows(
            wtx,
            schema,
            &ctes,
            &stmt.where_clause,
            &ctx,
            &mut rows,
            |(_, row)| row,
        )?;
        correlated_rows = Some(rows);
        rewritten = UpdateStmt {
            table: stmt.table.clone(),
            assignments: stmt.assignments.clone(),
            where_clause: remaining,
            returning: stmt.returning.clone(),
        };
        &rewritten
    } else {
        stmt
    };
    let materialized;
    let stmt = if update_has_subquery(stmt) {
        // A SET subquery that reads the target row stays for each row to bind.
        let assignments = stmt
            .assignments
            .iter()
            .map(|(name, expr)| {
                let expr = materialize_closed_subqueries(wtx, schema, &ctes, expr, &ctx)?;
                Ok((name.clone(), expr))
            })
            .collect::<Result<Vec<_>>>()?;
        let where_clause = stmt
            .where_clause
            .as_ref()
            .map(|expr| {
                materialize_expr(expr, &mut |sub| {
                    exec_subquery_write(wtx, schema, sub, &ctes)
                })
            })
            .transpose()?;
        materialized = UpdateStmt {
            table: stmt.table.clone(),
            assignments,
            where_clause,
            returning: stmt.returning.clone(),
        };
        &materialized
    } else {
        stmt
    };
    let mut binder = SetRowBinder::new(schema, &ctes, &stmt.assignments, &ctx, cancel)?;
    schema.mark_dml(&table.name);
    if table.has_ann_index() {
        super::ann_persist::purge_segment(wtx, &table.name)?;
    }
    if correlated_rows.is_none() && binder.is_none() {
        if let Some(plan) = UpdatePlan::compile(schema, table, stmt)? {
            return with_scratch(|scratch| plan.execute(wtx, table, &stmt.where_clause, scratch));
        }
    }

    let rows = match correlated_rows {
        Some(rows) => filter_keyed_rows(rows, &stmt.where_clause, table.column_map(), cancel)?,
        None => collect_keyed_rows_write(wtx, table, &stmt.where_clause)?,
    };
    let Some(binder) = &mut binder else {
        return row_mutation::update_rows(wtx, schema, table, stmt, rows, None, false);
    };
    let refresh_bound = binder.prepare_refresh(wtx, schema, table)?;
    let mut bind = |wtx: &mut WriteTxn<'_>, row: &[Value]| binder.bind(wtx, schema, &ctes, row);
    row_mutation::update_rows(
        wtx,
        schema,
        table,
        stmt,
        rows,
        Some(&mut bind),
        refresh_bound,
    )
}

/// Fires the INSTEAD OF triggers of a view for each row that the UPDATE names.
fn update_view(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    view: &str,
    aliases: &[String],
    stmt: &UpdateStmt,
) -> Result<ExecutionResult> {
    let (names, rows) = rows_of_view(wtx, schema, view, aliases, &stmt.where_clause)?;
    let columns = triggers::view_columns_from_aliases(&names);
    let col_map = ColumnMap::new(&columns);
    let cancel = wtx.cancel_token().cloned();
    let targets: Vec<(usize, &Expr)> = stmt
        .assignments
        .iter()
        .map(|(column, expr)| {
            let mut names = names.iter();
            let position = names.position(|name| name.eq_ignore_ascii_case(column));
            let position = position.ok_or_else(|| SqlError::ColumnNotFound(column.clone()))?;
            Ok((position, expr))
        })
        .collect::<Result<_>>()?;
    let assigned = stmt.assignments.iter().map(|(column, _)| column.clone());
    let changed_columns: Vec<String> = assigned.collect();

    let count = rows.len() as u64;
    for old in rows {
        let mut new = old.clone();
        for (position, expr) in &targets {
            let ctx = EvalCtx::new(&col_map, &old).with_cancel(cancel.as_ref());
            new[*position] = eval_expr(expr, &ctx)?;
        }
        triggers::fire_row_triggers(
            wtx,
            schema,
            view,
            TriggerTiming::InsteadOf,
            FireEvent::Update {
                changed_columns: &changed_columns,
            },
            Some(&old),
            Some(&new),
            &columns,
        )?;
    }
    Ok(ExecutionResult::RowsAffected(count))
}

#[cfg(test)]
#[path = "update_tests.rs"]
mod tests;
