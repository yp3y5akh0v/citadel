use std::cell::Cell;

use citadel_txn::read_txn::ReadView;
use citadel_txn::write_txn::WriteTxn;

use crate::error::{Result, SqlError};
use crate::parser::*;
use crate::schema::SchemaManager;
use crate::types::*;

use super::normalize::normalize_select;
use super::output_columns::query_output_collations;
use super::{CteContext, CteRows};

thread_local! {
    static VIEW_DEPTH: Cell<u32> = const { Cell::new(0) };
}

const MAX_VIEW_DEPTH: u32 = 32;

/// Held while a view is read, which may read others. Views that read each other in a circle
/// end in an error.
pub(super) struct ViewScope(());

impl ViewScope {
    pub(super) fn enter(view: &ViewDef) -> Result<Self> {
        let depth = VIEW_DEPTH.get();
        if depth == MAX_VIEW_DEPTH {
            return Err(SqlError::CircularViewReference(view.name.clone()));
        }
        VIEW_DEPTH.set(depth + 1);
        Ok(Self(()))
    }
}

impl Drop for ViewScope {
    fn drop(&mut self) {
        VIEW_DEPTH.set(VIEW_DEPTH.get() - 1);
    }
}

pub(super) fn exec_view_with_read(
    rtx: &mut ReadView<'_, '_>,
    schema: &SchemaManager,
    view: &ViewDef,
) -> Result<CteRows> {
    view_rows(schema, view, |query| {
        super::exec_select_query_with_read(rtx, schema, query)
    })
}

pub(super) fn exec_view_write(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    view: &ViewDef,
) -> Result<CteRows> {
    view_rows(schema, view, |query| {
        super::exec_select_query_in_txn(wtx, schema, query)
    })
}

/// The rows of a view, whose query `run` answers. They keep the collations of the columns the
/// query selected, so reading a NOCASE column through a view compares the way reading it
/// directly does.
fn view_rows(
    schema: &SchemaManager,
    view: &ViewDef,
    run: impl FnOnce(&SelectQuery) -> Result<ExecutionResult>,
) -> Result<CteRows> {
    let _scope = ViewScope::enter(view)?;
    let query = schema.view_query(view)?;
    let ExecutionResult::Query(mut result) = run(&query)? else {
        return Err(SqlError::InvalidValue(
            "view query did not return results".into(),
        ));
    };
    apply_view_aliases(&mut result, &view.column_aliases);
    let ctes = CteContext::default();
    let collations = query_output_collations(schema, &ctes, &query, result.columns.len());
    Ok(CteRows::new(result, collations))
}

/// The query for the rows of a view that a statement changes, ready to run.
pub(super) fn rows_to_change(
    schema: &SchemaManager,
    view: &ViewDef,
    where_clause: &Option<Expr>,
) -> SelectStmt {
    let mut query = SelectStmt {
        columns: vec![SelectColumn::AllColumns],
        from: view.name.clone(),
        where_clause: where_clause.clone(),
        ..SelectStmt::default()
    };
    normalize_select(schema, &mut query);
    query
}

pub(super) fn apply_view_aliases(qr: &mut QueryResult, aliases: &[String]) {
    for (i, alias) in aliases.iter().enumerate() {
        if i < qr.columns.len() {
            qr.columns[i] = alias.clone();
        }
    }
}

pub(super) fn build_view_schema(name: &str, view: &CteRows) -> Result<TableSchema> {
    super::build_cte_schema(name, view)
}

#[cfg(test)]
#[path = "view_tests.rs"]
mod tests;
