use citadel_txn::read_txn::ReadView;

use crate::error::{Result, SqlError};
use crate::eval::{eval_expr, is_truthy, ColumnMap, EvalCtx};
use crate::parser::*;
use crate::schema::SchemaManager;
use crate::types::*;

use super::aggregate::*;
use super::{CteContext, CteRows};

pub(super) fn exec_select_query_with_read(
    rtx: &mut ReadView<'_, '_>,
    schema: &SchemaManager,
    sq: &SelectQuery,
) -> Result<ExecutionResult> {
    if any_dml_cte(sq) {
        return Err(SqlError::Unsupported(
            "DML CTE bodies require an active write transaction".into(),
        ));
    }
    exec_nested_query_with_read(rtx, schema, sq, &CteContext::default())
}

/// A query whose own CTEs are defined over `outer`, the CTEs of the statement
/// a derived table is part of.
pub(super) fn exec_nested_query_with_read(
    rtx: &mut ReadView<'_, '_>,
    schema: &SchemaManager,
    sq: &SelectQuery,
    outer: &CteContext,
) -> Result<ExecutionResult> {
    if sq.ctes.is_empty() {
        return super::exec_query_body_with_read(rtx, schema, &sq.body, outer);
    }
    if let Some(fused) = try_fuse_cte(sq) {
        return super::exec_query_body_with_read(rtx, schema, &fused, outer);
    }
    let cancel = rtx.cancel_token().cloned();
    let ctes = materialize_all_ctes_with_outer(
        &sq.ctes,
        sq.recursive,
        outer,
        cancel.as_ref(),
        &mut |body, ctx| {
            let result = super::exec_query_body_with_read_qr(rtx, schema, body, ctx)?;
            let collations =
                super::dml::body_output_collations(schema, ctx, body, result.columns.len());
            Ok(CteRows::new(result, collations))
        },
    )?;
    super::exec_query_body_with_read(rtx, schema, &sq.body, &ctes)
}

fn any_dml_cte(sq: &SelectQuery) -> bool {
    sq.ctes.iter().any(|cte| {
        matches!(
            &cte.body,
            QueryBody::Insert(_) | QueryBody::Update(_) | QueryBody::Delete(_)
        )
    })
}

pub(super) fn exec_select_query_in_txn(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    sq: &SelectQuery,
) -> Result<ExecutionResult> {
    exec_nested_query_in_txn(wtx, schema, sq, &CteContext::default())
}

/// A query whose own CTEs are defined over `outer`, the CTEs of the statement
/// a derived table is part of.
pub(super) fn exec_nested_query_in_txn(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    sq: &SelectQuery,
    outer: &CteContext,
) -> Result<ExecutionResult> {
    if sq.ctes.is_empty() {
        return super::exec_query_body_in_txn(wtx, schema, &sq.body, outer);
    }
    if let Some(fused) = try_fuse_cte(sq) {
        return super::exec_query_body_in_txn(wtx, schema, &fused, outer);
    }
    let cancel = wtx.cancel_token().cloned();
    let ctes = materialize_all_ctes_with_outer(
        &sq.ctes,
        sq.recursive,
        outer,
        cancel.as_ref(),
        &mut |body, ctx| {
            let result = super::exec_query_body_write(wtx, schema, body, ctx)?;
            let collations =
                super::dml::body_output_collations(schema, ctx, body, result.columns.len());
            Ok(CteRows::new(result, collations))
        },
    )?;
    super::exec_query_body_in_txn(wtx, schema, &sq.body, &ctes)
}

/// Inline a single simple CTE into a query against its table. The table takes
/// the name the outer query reads the CTE by, and the outer query may read only
/// the columns the CTE selects, so every name resolves as it would against the
/// materialized CTE. Any other shape is materialized.
pub(super) fn try_fuse_cte(sq: &SelectQuery) -> Option<QueryBody> {
    if sq.ctes.len() != 1 || sq.recursive {
        return None;
    }
    let cte = &sq.ctes[0];
    if !cte.column_aliases.is_empty() {
        return None;
    }

    let inner = match &cte.body {
        QueryBody::Select(s) => s.as_ref(),
        _ => return None,
    };

    if !inner.joins.is_empty()
        || !inner.group_by.is_empty()
        || inner.distinct
        || inner.having.is_some()
        || inner.limit.is_some()
        || inner.offset.is_some()
        || !inner.order_by.is_empty()
        || inner.from_subquery.is_some()
        || inner.from_args.is_some()
        || inner.from_json_table.is_some()
        || super::stmt_has_subquery(inner)
        || inner
            .where_clause
            .as_ref()
            .is_some_and(reads_qualified_column)
    {
        return None;
    }

    // None when the CTE selects every column of its table.
    let selected = match inner.columns.as_slice() {
        [SelectColumn::AllColumns] => None,
        columns => {
            let mut names: Vec<&str> = Vec::with_capacity(columns.len());
            for column in columns {
                match column {
                    SelectColumn::Expr {
                        expr: Expr::Column(name),
                        alias: None,
                    } if !names.contains(&name.as_str()) => names.push(name),
                    _ => return None,
                }
            }
            Some(names)
        }
    };

    let outer = match &sq.body {
        QueryBody::Select(s) => s.as_ref(),
        _ => return None,
    };
    // A subquery reads the CTE through scopes the fused table would not keep.
    if !outer.from.eq_ignore_ascii_case(&cte.name)
        || !outer.joins.is_empty()
        || outer.from_args.is_some()
        || super::stmt_has_subquery(outer)
    {
        return None;
    }
    let visible = outer.from_alias.as_deref().unwrap_or(&cte.name);
    let exposes = |name: &str| selected.as_ref().is_none_or(|names| names.contains(&name));
    let mut readable = true;
    let mut check = |expr: &Expr| match expr {
        Expr::Column(name) => readable &= exposes(name),
        Expr::QualifiedColumn { table, column } => {
            readable &= table.eq_ignore_ascii_case(visible) && exposes(column)
        }
        _ => {}
    };
    let selections = outer.columns.iter().filter_map(|column| match column {
        SelectColumn::Expr { expr, .. } => Some(expr),
        _ => None,
    });
    for expr in selections
        .chain(&outer.where_clause)
        .chain(&outer.group_by)
        .chain(&outer.having)
        .chain(outer.order_by.iter().map(|item| &item.expr))
        .chain(&outer.limit)
        .chain(&outer.offset)
    {
        crate::parser::visit_expr(expr, &mut check);
    }
    if !readable {
        return None;
    }
    let columns = outer
        .columns
        .iter()
        .flat_map(|column| match (column, &selected) {
            (SelectColumn::AllColumns, Some(_)) => inner.columns.clone(),
            _ => vec![column.clone()],
        })
        .collect();

    let merged_where = match (&inner.where_clause, &outer.where_clause) {
        (Some(iw), Some(ow)) => Some(Expr::BinaryOp {
            left: Box::new(iw.clone()),
            op: BinOp::And,
            right: Box::new(ow.clone()),
        }),
        (Some(w), None) | (None, Some(w)) => Some(w.clone()),
        (None, None) => None,
    };

    let fused = SelectStmt {
        columns,
        from: inner.from.clone(),
        from_alias: Some(visible.to_string()),
        from_subquery: None,
        from_args: None,
        from_json_table: None,
        joins: vec![],
        distinct: outer.distinct,
        where_clause: merged_where,
        order_by: outer.order_by.clone(),
        limit: outer.limit.clone(),
        offset: outer.offset.clone(),
        group_by: outer.group_by.clone(),
        having: outer.having.clone(),
    };

    Some(QueryBody::Select(Box::new(fused)))
}

pub(super) fn reads_qualified_column(expr: &Expr) -> bool {
    let mut found = false;
    crate::parser::visit_expr(expr, &mut |node| {
        found |= matches!(node, Expr::QualifiedColumn { .. })
    });
    found
}

pub(super) fn materialize_all_ctes_with_outer(
    defs: &[CteDefinition],
    recursive: bool,
    outer: &CteContext,
    cancel: Option<&citadel::CancelToken>,
    exec_body: &mut dyn FnMut(&QueryBody, &CteContext) -> Result<CteRows>,
) -> Result<CteContext> {
    super::check_cancelled(cancel)?;
    if recursive {
        for cte in defs {
            if matches!(
                &cte.body,
                QueryBody::Insert(_) | QueryBody::Update(_) | QueryBody::Delete(_)
            ) {
                return Err(SqlError::Unsupported(
                    "Recursive self-references in data-modifying statements are not allowed".into(),
                ));
            }
        }
    }
    let mut ctx = outer.clone();
    for cte in defs {
        super::check_cancelled(cancel)?;
        let qr = if recursive && cte_body_references_self(&cte.body, &cte.name) {
            materialize_recursive_cte(cte, &ctx, cancel, exec_body)?
        } else {
            materialize_cte(cte, &ctx, exec_body)?
        };
        ctx.insert(cte.name.clone(), qr.shared());
    }
    Ok(ctx)
}

pub(super) fn materialize_cte(
    cte: &CteDefinition,
    ctx: &CteContext,
    exec_body: &mut dyn FnMut(&QueryBody, &CteContext) -> Result<CteRows>,
) -> Result<CteRows> {
    let mut rows = exec_body(&cte.body, ctx)?;
    if !cte.column_aliases.is_empty() {
        if cte.column_aliases.len() != rows.result.columns.len() {
            return Err(SqlError::CteColumnAliasMismatch {
                name: cte.name.clone(),
                expected: cte.column_aliases.len(),
                got: rows.result.columns.len(),
            });
        }
        // Renaming a column does not change what it was projected from, so the collations
        // stay as they are.
        rows.result.columns = cte.column_aliases.clone();
    }
    Ok(rows)
}

const MAX_RECURSIVE_ITERATIONS: usize = 10_000;

/// The recursive arm of a CTE is a UNION branch: it has the anchor's columns.
fn check_recursive_width(anchor: usize, recursive: usize) -> Result<()> {
    if anchor != recursive {
        return Err(SqlError::CompoundColumnCountMismatch {
            left: anchor,
            right: recursive,
        });
    }
    Ok(())
}

pub(super) fn materialize_recursive_cte(
    cte: &CteDefinition,
    ctx: &CteContext,
    cancel: Option<&citadel::CancelToken>,
    exec_body: &mut dyn FnMut(&QueryBody, &CteContext) -> Result<CteRows>,
) -> Result<CteRows> {
    super::check_cancelled(cancel)?;
    if matches!(
        &cte.body,
        QueryBody::Insert(_) | QueryBody::Update(_) | QueryBody::Delete(_)
    ) {
        return Err(SqlError::Unsupported(
            "Recursive self-references in data-modifying statements are not allowed".into(),
        ));
    }
    let (anchor_body, recursive_body, union_all) = match &cte.body {
        QueryBody::Compound(comp) if matches!(comp.op, SetOp::Union) => {
            (&*comp.left, &*comp.right, comp.all)
        }
        _ => return Err(SqlError::RecursiveCteNoUnion(cte.name.clone())),
    };

    // The anchor decides the shape, so its collations are the whole CTE's: the recursive
    // arm is required to union-compatible with it.
    let anchor = exec_body(anchor_body, ctx)?;
    let collations = anchor.collations;
    let columns = if !cte.column_aliases.is_empty() {
        if cte.column_aliases.len() != anchor.result.columns.len() {
            return Err(SqlError::CteColumnAliasMismatch {
                name: cte.name.clone(),
                expected: cte.column_aliases.len(),
                got: anchor.result.columns.len(),
            });
        }
        cte.column_aliases.clone()
    } else {
        anchor.result.columns
    };

    let mut accumulated = anchor.result.rows;
    let mut work_start = 0;
    let mut work_end = accumulated.len();
    let mut seen = if !union_all {
        let mut s = super::helpers::RowKeys::with_capacity(collations.clone(), accumulated.len());
        for (i, row) in accumulated.iter().enumerate() {
            if i & 0xff == 0 {
                super::check_cancelled(cancel)?;
            }
            s.insert(row);
        }
        Some(s)
    } else {
        None
    };

    let cte_key = cte.name.clone();

    let fast_sel = match recursive_body {
        QueryBody::Select(sel)
            if sel.from.eq_ignore_ascii_case(&cte_key)
                && sel.joins.is_empty()
                && sel.group_by.is_empty()
                && !sel.distinct
                && sel.having.is_none()
                && sel.limit.is_none()
                && sel.offset.is_none()
                && sel.order_by.is_empty()
                && !super::stmt_has_subquery(sel) =>
        {
            Some(sel.as_ref())
        }
        _ => None,
    };

    if let Some(sel) = fast_sel {
        let width = sel
            .columns
            .iter()
            .map(|column| match column {
                SelectColumn::Expr { .. } => 1,
                SelectColumn::AllColumns | SelectColumn::AllFromOld | SelectColumn::AllFromNew => {
                    columns.len()
                }
            })
            .sum();
        check_recursive_width(columns.len(), width)?;
        let cte_cols: Vec<ColumnDef> = columns
            .iter()
            .enumerate()
            .map(|(i, name)| ColumnDef {
                name: name.clone(),
                data_type: DataType::Null,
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
                collation: collations.get(i).copied().unwrap_or_default(),
            })
            .collect();
        let col_map = ColumnMap::new(&cte_cols);
        let ncols = sel.columns.len();

        let mut step_rows: Vec<Vec<Value>> = Vec::new();
        let mut row_buf: Vec<Value> = Vec::with_capacity(ncols);
        for iteration in 0..MAX_RECURSIVE_ITERATIONS {
            super::check_cancelled(cancel)?;
            if work_start >= work_end {
                break;
            }

            step_rows.clear();
            for (i, row) in accumulated[work_start..work_end].iter().enumerate() {
                if i & 0xff == 0 {
                    super::check_cancelled(cancel)?;
                }
                let ctx = EvalCtx::new(&col_map, row).with_cancel(cancel);
                if let Some(ref w) = sel.where_clause {
                    match eval_expr(w, &ctx) {
                        Ok(val) if is_truthy(&val) => {}
                        Ok(_) => continue,
                        Err(e) => return Err(e),
                    }
                }
                row_buf.clear();
                for col in &sel.columns {
                    match col {
                        SelectColumn::Expr { expr, .. } => {
                            row_buf.push(eval_expr(expr, &ctx)?);
                        }
                        SelectColumn::AllColumns
                        | SelectColumn::AllFromOld
                        | SelectColumn::AllFromNew => {
                            row_buf.extend_from_slice(row);
                        }
                    }
                }
                step_rows.push(std::mem::replace(&mut row_buf, Vec::with_capacity(ncols)));
            }

            if step_rows.is_empty() {
                break;
            }

            if let Some(ref mut seen_set) = seen {
                let mut kept = 0;
                for i in 0..step_rows.len() {
                    if i & 0xff == 0 {
                        super::check_cancelled(cancel)?;
                    }
                    if seen_set.insert(&step_rows[i]) {
                        step_rows.swap(kept, i);
                        kept += 1;
                    }
                }
                step_rows.truncate(kept);
            }

            if step_rows.is_empty() {
                break;
            }

            work_start = accumulated.len();
            accumulated.append(&mut step_rows);
            work_end = accumulated.len();

            if iteration == MAX_RECURSIVE_ITERATIONS - 1 {
                return Err(SqlError::RecursiveCteMaxIterations(
                    cte_key.clone(),
                    MAX_RECURSIVE_ITERATIONS,
                ));
            }
        }
    } else {
        let working_rows =
            super::clone_cte_rows_with_cancel(&accumulated[work_start..work_end], cancel)?;
        let mut iter_ctx = ctx.clone();
        let working = CteRows::new(
            QueryResult {
                columns: columns.clone(),
                rows: working_rows,
            },
            collations.clone(),
        )
        .shared();
        iter_ctx.insert(cte_key.clone(), std::sync::Arc::clone(&working));

        for iteration in 0..MAX_RECURSIVE_ITERATIONS {
            super::check_cancelled(cancel)?;
            if iter_ctx.get(&cte_key).unwrap().result.rows.is_empty() {
                break;
            }

            let iter_rows = exec_body(recursive_body, &iter_ctx)?;
            check_recursive_width(columns.len(), iter_rows.result.columns.len())?;
            if iter_rows.result.rows.is_empty() {
                break;
            }

            let new_rows = if let Some(ref mut seen_set) = seen {
                let mut new_rows = Vec::new();
                for (i, row) in iter_rows.result.rows.into_iter().enumerate() {
                    if i & 0xff == 0 {
                        super::check_cancelled(cancel)?;
                    }
                    if seen_set.insert(&row) {
                        new_rows.push(row);
                    }
                }
                new_rows
            } else {
                iter_rows.result.rows
            };

            if new_rows.is_empty() {
                break;
            }

            super::extend_cte_rows_with_cancel(&mut accumulated, &new_rows, cancel)?;
            iter_ctx.insert(cte_key.clone(), working.with_rows(new_rows).shared());

            if iteration == MAX_RECURSIVE_ITERATIONS - 1 {
                return Err(SqlError::RecursiveCteMaxIterations(
                    cte_key.clone(),
                    MAX_RECURSIVE_ITERATIONS,
                ));
            }
        }

        iter_ctx.remove(&cte_key);
    }

    super::check_cancelled(cancel)?;
    Ok(CteRows::new(
        QueryResult {
            columns,
            rows: accumulated,
        },
        collations,
    ))
}

pub(super) fn cte_body_references_self(body: &QueryBody, name: &str) -> bool {
    match body {
        QueryBody::Select(sel) => {
            sel.from.eq_ignore_ascii_case(name)
                || sel
                    .joins
                    .iter()
                    .any(|j| j.table.name.eq_ignore_ascii_case(name))
        }
        QueryBody::Compound(comp) => {
            cte_body_references_self(&comp.left, name)
                || cte_body_references_self(&comp.right, name)
        }
        QueryBody::Insert(_) | QueryBody::Update(_) | QueryBody::Delete(_) => false,
    }
}

/// The rows of a CTE, derived table or view, presented as a table. Collations come
/// from the columns the rows were projected from; reporting binary loses them at the
/// boundary, so a NOCASE column would compare byte-exact through a derived table.
pub(super) fn build_cte_schema(name: &str, cte: &CteRows) -> Result<TableSchema> {
    TableSchema::validate_column_count(cte.result.columns.len())?;
    let columns: Vec<ColumnDef> = cte
        .result
        .columns
        .iter()
        .enumerate()
        .map(|(i, col_name)| {
            super::helpers::projected_column(col_name.clone(), i, cte.collation_at(i))
        })
        .collect();
    Ok(TableSchema::new(
        name.into(),
        columns,
        vec![],
        vec![],
        vec![],
        vec![],
    ))
}

/// `ctes` are the CTEs visible to `stmt`; `cte` is the source it reads.
pub(super) fn exec_select_from_cte(
    schema: &SchemaManager,
    ctes: &CteContext,
    cte: &CteRows,
    stmt: &SelectStmt,
    exec_sub: &mut dyn FnMut(&SelectStmt) -> Result<CteRows>,
    cancel: Option<&citadel::CancelToken>,
) -> Result<ExecutionResult> {
    let cte_schema = build_cte_schema(&stmt.from, cte)?;
    if super::stmt_has_subquery(stmt) {
        let outer =
            super::OuterScope::single(&stmt.from, stmt.from_alias.as_deref(), &cte_schema.columns);
        if super::correlated::requires_subquery_runtime(schema, ctes, stmt, &outer, cancel)? {
            let rows = super::clone_cte_rows_with_cancel(&cte.result.rows, cancel)?;
            let row_width = cte_schema.columns.len();
            return super::finish_captured_select(
                schema,
                ctes,
                stmt.clone(),
                &outer,
                rows,
                cte_schema.columns,
                row_width,
                cancel,
                exec_sub,
            );
        }
    }
    let actual_stmt;
    let s = if super::stmt_has_subquery(stmt) {
        actual_stmt = super::materialize_stmt(stmt, exec_sub)?;
        &actual_stmt
    } else {
        stmt
    };

    let ctx = super::SelectCtx::new(&cte_schema.columns, s, cancel);

    // Window functions run over the groups; `process_select` orders that.
    if is_grouped(s) && !super::has_any_window_function(s) {
        if let Some(ref where_expr) = s.where_clause {
            let col_map = ColumnMap::new(&cte_schema.columns);
            let mut filtered = Vec::new();
            for (row_idx, row) in cte.result.rows.iter().enumerate() {
                super::check_cte_cancel_at(cancel, row_idx)?;
                if is_truthy(&eval_expr(
                    where_expr,
                    &EvalCtx::new(&col_map, row).with_cancel(cancel),
                )?) {
                    filtered.push(row.clone());
                }
            }
            super::check_cancelled(cancel)?;
            return exec_aggregate(&filtered, ctx);
        }
        return exec_aggregate(&cte.result.rows, ctx);
    }

    super::process_select(
        super::clone_cte_rows_with_cancel(&cte.result.rows, cancel)?,
        ctx,
    )
}

#[cfg(test)]
#[path = "cte_tests.rs"]
mod tests;
