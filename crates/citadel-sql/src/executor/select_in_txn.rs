//! SELECT inside a write transaction, which also sees what the transaction has written.

use crate::error::{Result, SqlError};
use crate::parser::*;
use crate::schema::SchemaManager;
use crate::types::*;

use super::correlated::*;
use super::dml::*;
use super::scan::*;
use super::select::*;
use super::view::*;
use super::CteContext;

fn has_derived_in_stmt(stmt: &SelectStmt) -> bool {
    stmt.from_subquery.is_some() || stmt.joins.iter().any(|j| j.subquery.is_some())
}

pub(super) fn exec_select_in_txn(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    stmt: &SelectStmt,
    ctes: &CteContext,
) -> Result<ExecutionResult> {
    super::join::validate_join_sources(stmt)?;
    let cancel = wtx.cancel_token().cloned();
    let cancel = cancel.as_ref();
    if stmt.from.is_empty() && stmt.from_subquery.is_none() {
        if stmt_has_subquery(stmt) {
            let outer = OuterScope::single("", None, &[]);
            return finish_captured_select(
                schema,
                ctes,
                stmt.clone(),
                &outer,
                vec![Vec::new()],
                Vec::new(),
                0,
                cancel,
                &mut |sub| exec_subquery_write(wtx, schema, sub, ctes),
            );
        }
        return super::exec_select_no_from(stmt, cancel);
    }

    if let Some((stmt, ctes)) =
        super::select::materialize_table_function(schema, stmt, ctes, cancel)?
    {
        return super::exec_select_in_txn(wtx, schema, &stmt, &ctes);
    }
    if stmt
        .joins
        .iter()
        .any(|j| j.subquery.as_ref().is_some_and(|s| s.lateral))
    {
        return super::select::exec_select_lateral_in_txn(wtx, schema, stmt, ctes);
    }
    if has_derived_in_stmt(stmt) {
        let (stmt, ctes) = super::select::materialize_derived_tables(
            schema,
            stmt,
            ctes,
            &mut super::select::WriteIo { wtx: &mut *wtx },
        )?;
        return super::exec_select_in_txn(wtx, schema, &stmt, &ctes);
    }

    let lower_name = stmt.from.to_ascii_lowercase();

    if let Some(cte_result) = super::materialized_source(&lower_name, schema, ctes, cancel)? {
        if stmt.joins.is_empty() {
            return super::exec_select_from_cte(
                schema,
                ctes,
                &cte_result,
                stmt,
                &mut |sub| exec_subquery_write(wtx, schema, sub, ctes),
                cancel,
            );
        }
        let mut sources = ctes.clone();
        sources.insert(lower_name.clone(), cte_result);
        return exec_join_sources_in_txn(wtx, schema, stmt, &sources, ctes);
    }

    if !ctes.is_empty()
        && stmt
            .joins
            .iter()
            .any(|j| ctes.contains_key(&j.table.name.to_ascii_lowercase()))
    {
        return exec_join_sources_in_txn(wtx, schema, stmt, ctes, ctes);
    }

    if let Some(view_def) = schema.get_view(&lower_name) {
        if let Some(fused) = try_fuse_view(stmt, schema, view_def, ctes.keys().map(String::as_str))?
        {
            return super::exec_select_in_txn(wtx, schema, &fused, ctes);
        }
        let view_qr = exec_view_write(wtx, schema, view_def)?;
        if stmt.joins.is_empty() {
            return super::exec_select_from_cte(
                schema,
                ctes,
                &view_qr,
                stmt,
                &mut |sub| exec_subquery_write(wtx, schema, sub, ctes),
                cancel,
            );
        }
        let mut view_ctes = ctes.clone();
        view_ctes.insert(lower_name.clone(), view_qr.shared());
        return exec_join_sources_in_txn(wtx, schema, stmt, &view_ctes, ctes);
    }

    let has_view_or_virtual_join = stmt.joins.iter().any(|j| {
        let name = j.table.name.to_ascii_lowercase();
        schema.get_view(&name).is_some() || super::virtual_table(&name, schema).is_some()
    });
    if has_view_or_virtual_join {
        let mut view_ctes = ctes.clone();
        for j in &stmt.joins {
            let jname = j.table.name.to_ascii_lowercase();
            if let Some(vd) = schema.get_view(&jname) {
                if let std::collections::hash_map::Entry::Vacant(e) = view_ctes.entry(jname) {
                    let vqr = exec_view_write(wtx, schema, vd)?;
                    e.insert(vqr.shared());
                }
            }
        }
        return exec_join_sources_in_txn(wtx, schema, stmt, &view_ctes, ctes);
    }

    if !stmt.joins.is_empty() {
        if !stmt_has_subquery(stmt) {
            return super::exec_select_join_in_txn(wtx, schema, stmt);
        }
        if let Some(result) = exec_correlated_join_in_txn(wtx, schema, stmt, ctes)? {
            return Ok(result);
        }
        let materialized =
            materialize_stmt(stmt, &mut |sub| exec_subquery_write(wtx, schema, sub, ctes))?;
        return super::exec_select_join_in_txn(wtx, schema, &materialized);
    }

    let user_name = stmt.from.to_ascii_lowercase();
    let table_schema = schema
        .get(&user_name)
        .ok_or_else(|| SqlError::TableNotFound(stmt.from.clone()))?;
    let lower_name = table_schema.name.clone();

    // A subquery that reads the row must see each row, so it cannot be
    // materialized once with the closed subqueries below.
    if stmt_has_subquery(stmt) {
        let outer = OuterScope::single(
            &stmt.from,
            stmt.from_alias.as_deref(),
            &table_schema.columns,
        );
        if requires_subquery_runtime(schema, ctes, stmt, &outer, cancel)? {
            let corr_ctx = CorrelationCtx {
                outer_schema: table_schema,
                outer_alias: stmt.from_alias.as_deref().or(Some(&stmt.from)),
            };
            let (mut rows, _) = collect_rows_write(wtx, table_schema, &None, None)?;
            let where_clause = filter_mutation_correlated_rows(
                wtx,
                schema,
                ctes,
                &stmt.where_clause,
                &corr_ctx,
                &mut rows,
                Vec::as_slice,
            )?;
            let partial = SelectStmt {
                where_clause,
                ..stmt.clone()
            };
            return finish_captured_select(
                schema,
                ctes,
                partial,
                &outer,
                rows,
                table_schema.columns.clone(),
                table_schema.columns.len(),
                cancel,
                &mut |sub| exec_subquery_write(wtx, schema, sub, ctes),
            );
        }
    }

    let materialized;
    let stmt = if stmt_has_subquery(stmt) {
        materialized =
            materialize_stmt(stmt, &mut |sub| exec_subquery_write(wtx, schema, sub, ctes))?;
        &materialized
    } else {
        stmt
    };

    if let Some(result) = try_count_star_shortcut(stmt, || {
        wtx.table_entry_count(lower_name.as_bytes())
            .map_err(SqlError::Storage)
    })? {
        return Ok(result);
    }

    if let Some(plan) = StreamAggPlan::try_new(stmt, table_schema)? {
        if let Some(states) = plan.fold_key_ends(wtx, table_schema, &stmt.where_clause, cancel)? {
            return plan.finish(states, stmt);
        }
        let mut states: Vec<AggState> = plan.ops.iter().map(|(op, _)| AggState::new(op)).collect();
        let mut scan_err: Option<SqlError> = None;
        if stmt.where_clause.is_none() {
            wtx.table_scan_from(lower_name.as_bytes(), b"", |key, value| {
                Ok(plan.feed_row_raw(key, value, &mut states, &mut scan_err))
            })
            .map_err(SqlError::Storage)?;
        } else {
            states = plan.fold_filtered(wtx, table_schema, &stmt.where_clause, cancel)?;
        }
        if let Some(e) = scan_err {
            return Err(e);
        }
        return plan.finish(states, stmt);
    }

    if let Some(plan) = StreamGroupByPlan::try_new(stmt, table_schema)? {
        return plan.execute(wtx, table_schema, &stmt.where_clause, cancel);
    }

    if let Some(plan) = super::ann_topk::VectorTopKPlan::try_new(stmt, table_schema)? {
        return plan.execute(wtx, table_schema, stmt);
    }

    let scan_limit = compute_scan_limit(stmt, table_schema);
    let ordered = order_scan(table_schema, stmt, scan_limit.as_ref(), || {
        wtx.table_entry_count(lower_name.as_bytes())
            .map_err(SqlError::Storage)
    })?;
    // An index that gives a page its order reads fewer rows than the whole table.
    let plan = match ordered {
        Some(scan) => scan,
        None => {
            if let Some(plan) = TopKScanPlan::try_new(stmt, table_schema)? {
                return plan.execute(wtx, table_schema, stmt, cancel);
            }
            if let Some(result) =
                super::select::try_plain_projection_scan(stmt, table_schema, cancel, |cb| {
                    wtx.table_scan_from(lower_name.as_bytes(), b"", |key, value| Ok(cb(key, value)))
                })
            {
                return result;
            }
            predicate_scan(table_schema, stmt, scan_limit.as_ref(), false)
        }
    };
    let (rows, predicate_applied) =
        collect_select_rows_write(wtx, table_schema, stmt, scan_limit.as_ref(), plan)?;
    super::process_select(
        rows,
        super::SelectCtx::new(&table_schema.columns, stmt, cancel)
            .predicate_applied(predicate_applied),
    )
}

/// A join over CTEs, views and tables. `sources` resolves the joined names;
/// subqueries run with the statement's own `ctes`.
fn exec_join_sources_in_txn(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    stmt: &SelectStmt,
    sources: &CteContext,
    ctes: &CteContext,
) -> Result<ExecutionResult> {
    let cancel = wtx.cancel_token().cloned();
    let cancel = cancel.as_ref();
    let scanned = super::scan_join_sources(
        stmt,
        sources,
        &mut |name| super::scan_table_write_or_view(wtx, schema, name),
        cancel,
    )?;
    super::exec_select_join_with_ctes(schema, ctes, stmt, scanned, cancel, &mut |sub| {
        exec_subquery_write(wtx, schema, sub, ctes)
    })
}

/// A join of base tables whose subqueries read the joined row. Every joined
/// row keeps every column, since such a subquery may read any of them.
/// Returns None when no subquery reads the joined row.
fn exec_correlated_join_in_txn(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    stmt: &SelectStmt,
    ctes: &CteContext,
) -> Result<Option<ExecutionResult>> {
    let cancel = wtx.cancel_token().cloned();
    let cancel = cancel.as_ref();
    let tables = super::join_tables(schema, stmt)?;
    let outer = joined_scope(stmt, &tables);
    if !requires_subquery_runtime(schema, ctes, stmt, &outer, cancel)? {
        return Ok(None);
    }
    let mut stmt = stmt.clone();
    materialize_join_conditions(schema, ctes, &mut stmt, &outer, cancel, &mut |sub| {
        exec_subquery_write(wtx, schema, sub, ctes)
    })?;
    if stmt.joins.iter().any(|join| {
        join.on_clause
            .as_ref()
            .is_some_and(super::dml::has_conditional_subquery)
    }) {
        // Load source rows before a lazy ON query borrows the same writer.
        return exec_join_sources_in_txn(wtx, schema, &stmt, ctes, ctes).map(Some);
    }
    let (rows, columns) = super::join_rows(wtx, &stmt, &tables, None)?;
    let row_width = columns.len();
    finish_captured_select(
        schema,
        ctes,
        stmt,
        &outer,
        rows,
        columns,
        row_width,
        cancel,
        &mut |sub| exec_subquery_write(wtx, schema, sub, ctes),
    )
    .map(Some)
}

#[cfg(test)]
#[path = "select_in_txn_tests.rs"]
mod tests;
