//! Statements that change a view. Its INSTEAD OF triggers make the changes, once for each row
//! that a statement names. All of these rows are settled before the first trigger runs.

use std::borrow::Cow;

use citadel_txn::write_txn::WriteTxn;

use super::correlated::{CorrelationCtx, SetRowBinder};
use super::cte::build_cte_schema;
use super::dml::{check_value_count, exec_subquery_write, insert_source_rows};
use super::helpers::{project_returning, ReturningRow};
use super::triggers::{fire_row_triggers, fire_statement_triggers, FireEvent, FiredTriggers};
use super::view::rows_to_change;
use super::CteContext;
use crate::error::{Result, SqlError};
use crate::eval::{eval_expr, ColumnMap, EvalCtx};
use crate::parser::{
    DeleteStmt, Expr, InsertSource, InsertStmt, SelectColumn, SelectStmt, TriggerTiming, UpdateStmt,
};
use crate::schema::SchemaManager;
use crate::types::{ExecutionResult, TableSchema, Value, ViewDef};

/// `ctes` are those of the statement that the INSERT is a part of.
pub(super) fn insert_into_view(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    view: &ViewDef,
    stmt: &InsertStmt,
    params: &[Value],
    ctes: &CteContext,
) -> Result<ExecutionResult> {
    if stmt.on_conflict.is_some() {
        return Err(SqlError::Unsupported("ON CONFLICT on a view".into()));
    }
    // One row is enough to learn the columns.
    let first_row = SelectStmt {
        limit: Some(Expr::Literal(Value::Integer(1))),
        ..rows_to_change(schema, view, &None)
    };
    let (view, _) = shown_rows(wtx, schema, view, &first_row)?;
    let places = if stmt.columns.is_empty() {
        (0..view.columns.len()).collect()
    } else {
        column_places(&view, &stmt.columns)?
    };
    let given: Vec<Vec<Value>> = match &stmt.source {
        InsertSource::Values(rows) => {
            let columns = ColumnMap::new(&[]);
            let ctx = EvalCtx::with_params(&columns, &[], params).with_cancel(wtx.cancel_token());
            let values = |row: &Vec<Expr>| {
                check_value_count(places.len(), row.len())?;
                row.iter().map(|expr| eval_expr(expr, &ctx)).collect()
            };
            rows.iter().map(values).collect::<Result<_>>()?
        }
        InsertSource::Select(query) => insert_source_rows(wtx, schema, query, ctes, places.len())?,
    };
    let new_row = |values: Vec<Value>| {
        let mut row = vec![Value::Null; view.columns.len()];
        for (place, value) in places.iter().zip(values) {
            row[*place] = value;
        }
        (None, Some(row))
    };
    let rows = given.into_iter().map(new_row).collect();
    change(wtx, schema, &view, FireEvent::Insert, rows, &stmt.returning)
}

/// `event` names the columns that the statement assigns.
pub(super) fn update_view(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    view: &ViewDef,
    stmt: &UpdateStmt,
    event: FireEvent<'_>,
) -> Result<ExecutionResult> {
    let query = rows_to_change(schema, view, &stmt.where_clause);
    let (view, old_rows) = shown_rows(wtx, schema, view, &query)?;
    let places = column_places(&view, stmt.assignments.iter().map(|(name, _)| name))?;
    let ctes = CteContext::default();
    let ctx = CorrelationCtx {
        outer_schema: &view,
        outer_name: &stmt.table,
        ctes: &ctes,
    };
    let cancel = wtx.cancel_token().cloned();
    let mut binder = SetRowBinder::new(schema, &stmt.assignments, &ctx, cancel.as_ref())?;
    let mut assignments = Cow::Borrowed(&stmt.assignments);
    let mut rows = Vec::with_capacity(old_rows.len());
    for old in old_rows {
        if let Some(binder) = &mut binder {
            assignments = Cow::Owned(binder.bind(wtx, schema, &ctes, &old)?);
        }
        let ctx = EvalCtx::new(view.column_map(), &old).with_cancel(cancel.as_ref());
        let mut new = old.clone();
        for (place, (_, value)) in places.iter().zip(assignments.iter()) {
            new[*place] = eval_expr(value, &ctx)?;
        }
        rows.push((Some(old), Some(new)));
    }
    change(wtx, schema, &view, event, rows, &stmt.returning)
}

pub(super) fn delete_from_view(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    view: &ViewDef,
    stmt: &DeleteStmt,
) -> Result<ExecutionResult> {
    let query = rows_to_change(schema, view, &stmt.where_clause);
    let (view, old_rows) = shown_rows(wtx, schema, view, &query)?;
    let rows = old_rows.into_iter().map(|old| (Some(old), None)).collect();
    change(wtx, schema, &view, FireEvent::Delete, rows, &stmt.returning)
}

/// The rows that `query` reads of `view`, and the view as a table with its columns.
fn shown_rows(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    view: &ViewDef,
    query: &SelectStmt,
) -> Result<(TableSchema, Vec<Vec<Value>>)> {
    let rows = exec_subquery_write(wtx, schema, query, &CteContext::default())?;
    let view = build_cte_schema(&view.name, &rows)?;
    Ok((view, rows.result.rows))
}

fn column_places<'n>(
    view: &TableSchema,
    names: impl IntoIterator<Item = &'n String>,
) -> Result<Vec<usize>> {
    let columns = view.column_map();
    let names = names.into_iter();
    names
        .map(|name| columns.resolve(&name.to_ascii_lowercase()))
        .collect()
}

/// Fires the triggers of a view for the rows that a statement changes, each row as it was
/// before and as it is after.
fn change(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    view: &TableSchema,
    event: FireEvent<'_>,
    rows: Vec<ReturningRow>,
    returning: &Option<Vec<SelectColumn>>,
) -> Result<ExecutionResult> {
    let fired = FiredTriggers::new(schema, &view.name, event);
    if fired.before_statement {
        fire_statement_triggers(wtx, schema, view, TriggerTiming::Before, event, &[], &[])?;
    }
    for (old, new) in &rows {
        let (old, new) = (old.as_deref(), new.as_deref());
        fire_row_triggers(wtx, schema, view, TriggerTiming::InsteadOf, event, old, new)?;
    }
    if fired.after_statement {
        let old: Vec<_> = rows.iter().filter_map(|(old, _)| old.clone()).collect();
        let new: Vec<_> = rows.iter().filter_map(|(_, new)| new.clone()).collect();
        fire_statement_triggers(wtx, schema, view, TriggerTiming::After, event, &old, &new)?;
    }
    Ok(match returning {
        None => ExecutionResult::RowsAffected(rows.len() as u64),
        Some(columns) => {
            ExecutionResult::Query(project_returning(view, columns, &rows, wtx.cancel_token())?)
        }
    })
}
