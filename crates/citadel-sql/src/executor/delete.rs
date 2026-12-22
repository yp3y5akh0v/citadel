//! DELETE statements. One that removes nothing but rows and their index entries has a plan, which
//! reads of a row only what its indexes need. The row engine carries out all others.

use std::collections::BTreeSet;

use citadel::CancelToken;
use citadel_txn::write_txn::WriteTxn;

use super::compile::{ActiveTxnRef, CompiledPlan};
use super::correlated::{
    filter_mutation_correlated_rows, mutation_has_correlated_where, CorrelationCtx,
};
use super::dml::{delete_has_subquery, exec_subquery_write, materialize_delete};
use super::helpers::{
    filter_keyed_rows, project_returning, truncate_index, writable_table, PartialDecodeCtx,
};
use super::key_source::KeySource;
use super::returning::{ChangedRows, Returning};
use super::row_mutation;
use super::scan::{collect_keyed_rows_write, visit_passing_rows};
use super::table_writes::TableWrites;
use super::triggers::{self, FireEvent};
use super::view::rows_of_view;
use super::CteContext;
use crate::encoding::encode_composite_key;
use crate::error::{Result, SqlError};
use crate::parser::{DeleteStmt, Expr, Statement, TriggerTiming};
use crate::planner::{plan_select, ScanPlan};
use crate::schema::SchemaManager;
use crate::types::{ExecutionResult, TableSchema, Value};

pub struct CompiledDelete {
    /// The name that the table is stored under.
    table: String,
    plan: Option<DeletePlan>,
}

impl CompiledDelete {
    pub fn try_compile(schema: &SchemaManager, stmt: &DeleteStmt) -> Option<Self> {
        let name = stmt.table.to_ascii_lowercase();
        // The name of a materialized view leads to its backing table as well.
        if schema.get_view(&name).is_some() || schema.get_matview(&name).is_some() {
            return Some(Self {
                table: name,
                plan: None,
            });
        }
        let table = schema.get(&name)?;
        Some(Self {
            table: table.name.clone(),
            plan: DeletePlan::compile(schema, table, stmt),
        })
    }
}

impl CompiledPlan for CompiledDelete {
    fn execute(
        &self,
        schema: &SchemaManager,
        stmt: &Statement,
        _params: &[Value],
        txn: ActiveTxnRef<'_, '_>,
    ) -> Result<ExecutionResult> {
        let Statement::Delete(stmt) = stmt else {
            return Err(SqlError::Unsupported(
                "CompiledDelete received non-DELETE statement".into(),
            ));
        };
        let ActiveTxnRef::Write(wtx) = txn else {
            return Err(SqlError::Unsupported(
                "cannot execute mutating statement inside a read-only transaction".into(),
            ));
        };
        let Some(plan) = &self.plan else {
            return exec_delete_in_txn(wtx, schema, stmt);
        };
        let table = schema
            .get(&self.table)
            .ok_or_else(|| SqlError::TableNotFound(stmt.table.clone()))?;
        // No mark_dml: only vector indexes ask for it, and a table with one has no plan.
        plan.execute(wtx, table, &stmt.where_clause)
    }
}

struct DeletePlan {
    /// The key of the one row to delete, if the WHERE clause names nothing else.
    key: Option<KeySource>,
    /// Reads what the indexes need of a row.
    indexed: PartialDecodeCtx,
    returning: Option<Returning>,
}

impl DeletePlan {
    /// None for a statement that the row engine has to carry out.
    fn compile(schema: &SchemaManager, table: &TableSchema, stmt: &DeleteStmt) -> Option<Self> {
        // Without a condition the table can be emptied as a whole. A vector index is stored for
        // the table as a whole and outlives no change of a row.
        if stmt.where_clause.is_none()
            || delete_has_subquery(stmt)
            || table.has_ann_index()
            || !schema.child_fks_for(&table.name).is_empty()
            || triggers::has_delete_triggers(schema, &table.name)
        {
            return None;
        }
        let returning = match &stmt.returning {
            None => None,
            Some(list) => Some(Returning::of(table, list)?),
        };
        let indexes = table.indices.iter();
        let indexed: BTreeSet<usize> = indexes
            .flat_map(|index| index.read_columns(&table.columns))
            .collect();
        Some(Self {
            key: KeySource::of_statement(table, &stmt.where_clause),
            indexed: PartialDecodeCtx::new(table, &Vec::from_iter(indexed)),
            returning,
        })
    }

    fn execute(
        &self,
        wtx: &mut WriteTxn<'_>,
        table: &TableSchema,
        where_clause: &Option<Expr>,
    ) -> Result<ExecutionResult> {
        let deleted = self.delete(wtx, table, where_clause)?;
        Ok(deleted.into_result())
    }

    fn delete(
        &self,
        wtx: &mut WriteTxn<'_>,
        table: &TableSchema,
        where_clause: &Option<Expr>,
    ) -> Result<ChangedRows<'_>> {
        if let Some(source) = &self.key {
            let mut key = Vec::new();
            if source.encode_into(table, &mut key)? {
                return self.delete_key(wtx, table, &key);
            }
        }
        let scan = plan_select(table, where_clause);
        if let ScanPlan::PkLookup {
            pk_values,
            full_cover: true,
        } = &scan
        {
            return self.delete_key(wtx, table, &encode_composite_key(pk_values));
        }
        let mut removal = Removal::new(self, wtx, table);
        visit_passing_rows(wtx, table, &scan, where_clause, |key, row| {
            removal.add(key, row)
        })?;
        removal.finish(wtx)
    }

    fn delete_key(
        &self,
        wtx: &mut WriteTxn<'_>,
        table: &TableSchema,
        key: &[u8],
    ) -> Result<ChangedRows<'_>> {
        let name = table.name.as_bytes();
        if table.indices.is_empty() && self.returning.is_none() {
            let mut deleted = ChangedRows::new(None);
            deleted.count = wtx
                .table_delete(name, key)
                .map_err(SqlError::Storage)?
                .into();
            return Ok(deleted);
        }
        let mut removal = Removal::new(self, wtx, table);
        if let Some(row) = wtx.table_get(name, key).map_err(SqlError::Storage)? {
            removal.add(key, &row)?;
        }
        removal.finish(wtx)
    }
}

/// The rows that one statement deletes.
struct Removal<'p, 't> {
    plan: &'p DeletePlan,
    table: &'t TableSchema,
    cancel: Option<CancelToken>,
    writes: TableWrites<'t>,
    deleted: ChangedRows<'p>,
    /// What the indexes need of the row at hand.
    values: Vec<Value>,
}

impl<'p, 't> Removal<'p, 't> {
    fn new(plan: &'p DeletePlan, wtx: &WriteTxn<'_>, table: &'t TableSchema) -> Self {
        let cancel = wtx.cancel_token().cloned();
        Self {
            plan,
            table,
            writes: TableWrites::new(table, cancel.clone()),
            cancel,
            deleted: ChangedRows::new(plan.returning.as_ref()),
            values: Vec::new(),
        }
    }

    fn add(&mut self, key: &[u8], row: &[u8]) -> Result<()> {
        let cancel = self.cancel.as_ref();
        let decoder = &self.plan.indexed;
        decoder.decode_into_with_cancel(key, row, &mut self.values, cancel)?;
        self.deleted.add(self.table, key, row, cancel)?;
        self.writes.delete((&self.values, key.to_vec()))
    }

    fn finish(self, wtx: &mut WriteTxn<'_>) -> Result<ChangedRows<'p>> {
        self.writes.write(wtx)?;
        Ok(self.deleted)
    }
}

/// Without a condition, children or triggers every row goes by itself, and all of them at once.
/// RETURNING is projected after the mutation, as the row engine does it.
fn try_truncate(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    table: &TableSchema,
    requested_name: &str,
    stmt: &DeleteStmt,
) -> Result<Option<ExecutionResult>> {
    if stmt.where_clause.is_some()
        || !schema.child_fks_for(&table.name).is_empty()
        || (requested_name != table.name && !schema.child_fks_for(requested_name).is_empty())
        || triggers::has_delete_triggers(schema, &table.name)
        // The row engine refreshes rows with references of their own, which also spends their
        // materialization budget. Keep that contract for RETURNING.
        || (stmt.returning.is_some() && !table.foreign_keys.is_empty())
    {
        return Ok(None);
    }
    let returning_rows = stmt
        .returning
        .as_ref()
        .map(|_| {
            collect_keyed_rows_write(wtx, table, &None).map(|rows| {
                rows.into_iter()
                    .map(|(_, old)| (Some(old), None))
                    .collect::<Vec<_>>()
            })
        })
        .transpose()?;
    let count = if returning_rows.as_ref().is_some_and(Vec::is_empty) {
        // Nothing to delete is nothing written.
        0
    } else {
        let count = wtx
            .table_truncate(table.name.as_bytes())
            .map_err(SqlError::Storage)?;
        for index in &table.indices {
            let index_table = TableSchema::index_table_name(&table.name, &index.name);
            truncate_index(wtx, &index_table, index)?;
        }
        count
    };
    let result = match (&stmt.returning, returning_rows) {
        (Some(columns), Some(rows)) => ExecutionResult::Query(project_returning(
            table,
            columns,
            &rows,
            wtx.cancel_token(),
        )?),
        _ => ExecutionResult::RowsAffected(count),
    };
    Ok(Some(result))
}

pub(super) fn exec_delete_in_txn(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    stmt: &DeleteStmt,
) -> Result<ExecutionResult> {
    let cancel = wtx.cancel_token().cloned();
    let cancel = cancel.as_ref();
    let name = stmt.table.to_ascii_lowercase();
    if let Some(view) = schema.get_view(&name) {
        if !triggers::has_instead_of(schema, &name, FireEvent::Delete) {
            return Err(SqlError::CannotModifyView(stmt.table.clone()));
        }
        return delete_from_view(wtx, schema, &name, &view.column_aliases, stmt);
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
        rewritten = DeleteStmt {
            table: stmt.table.clone(),
            where_clause: remaining,
            returning: stmt.returning.clone(),
        };
        &rewritten
    } else {
        stmt
    };
    let materialized;
    let stmt = if delete_has_subquery(stmt) {
        materialized = materialize_delete(stmt, &mut |sub| {
            exec_subquery_write(wtx, schema, sub, &ctes)
        })?;
        &materialized
    } else {
        stmt
    };
    schema.mark_dml(&table.name);
    if table.has_ann_index() {
        super::ann_persist::purge_segment(wtx, &table.name)?;
    }

    let rows = match correlated_rows {
        Some(rows) => filter_keyed_rows(rows, &stmt.where_clause, table.column_map(), cancel)?,
        None => {
            if let Some(result) = try_truncate(wtx, schema, table, &name, stmt)? {
                return Ok(result);
            }
            if let Some(plan) = DeletePlan::compile(schema, table, stmt) {
                return plan.execute(wtx, table, &stmt.where_clause);
            }
            collect_keyed_rows_write(wtx, table, &stmt.where_clause)?
        }
    };
    row_mutation::delete_rows(wtx, schema, table, stmt.returning.clone(), rows)
}

/// Fires the INSTEAD OF triggers of a view for each row that the DELETE names.
fn delete_from_view(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    view: &str,
    aliases: &[String],
    stmt: &DeleteStmt,
) -> Result<ExecutionResult> {
    let (names, rows) = rows_of_view(wtx, schema, view, aliases, &stmt.where_clause)?;
    let columns = triggers::view_columns_from_aliases(&names);
    let count = rows.len() as u64;
    for old in rows {
        triggers::fire_row_triggers(
            wtx,
            schema,
            view,
            TriggerTiming::InsteadOf,
            FireEvent::Delete,
            Some(&old),
            None,
            &columns,
        )?;
    }
    Ok(ExecutionResult::RowsAffected(count))
}

#[cfg(test)]
#[path = "delete_tests.rs"]
mod tests;
