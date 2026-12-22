use std::cell::Cell;

use citadel_txn::read_txn::ReadView;

use crate::error::{Result, SqlError};
use crate::parser::*;
use crate::schema::SchemaManager;
use crate::types::*;

use super::CteRows;

thread_local! {
    static VIEW_DEPTH: Cell<u32> = const { Cell::new(0) };
}

const MAX_VIEW_DEPTH: u32 = 32;

pub(super) fn exec_view_with_read(
    rtx: &mut ReadView<'_, '_>,
    schema: &SchemaManager,
    view_def: &ViewDef,
) -> Result<CteRows> {
    let depth = VIEW_DEPTH.with(|d| {
        let v = d.get() + 1;
        d.set(v);
        v
    });
    if depth > MAX_VIEW_DEPTH {
        VIEW_DEPTH.with(|d| d.set(d.get() - 1));
        return Err(SqlError::CircularViewReference(view_def.name.clone()));
    }

    let result = (|| {
        let stmt = crate::parser::parse_sql(&view_def.sql)?;
        let sq = match stmt {
            Statement::Select(sq) => sq,
            _ => return Err(SqlError::InvalidValue("view body is not a SELECT".into())),
        };
        match super::exec_select_query_with_read(rtx, schema, &sq)? {
            ExecutionResult::Query(mut qr) => {
                apply_view_aliases(&mut qr, &view_def.column_aliases);
                Ok(view_rows(schema, &sq, qr))
            }
            _ => Err(SqlError::InvalidValue(
                "view query did not return results".into(),
            )),
        }
    })();

    VIEW_DEPTH.with(|d| d.set(d.get() - 1));
    result
}

pub(super) fn exec_view_write(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    view_def: &ViewDef,
) -> Result<CteRows> {
    let depth = VIEW_DEPTH.with(|d| {
        let v = d.get() + 1;
        d.set(v);
        v
    });
    if depth > MAX_VIEW_DEPTH {
        VIEW_DEPTH.with(|d| d.set(d.get() - 1));
        return Err(SqlError::CircularViewReference(view_def.name.clone()));
    }

    let result = (|| {
        let stmt = crate::parser::parse_sql(&view_def.sql)?;
        let sq = match stmt {
            Statement::Select(sq) => sq,
            _ => return Err(SqlError::InvalidValue("view body is not a SELECT".into())),
        };
        match super::exec_select_query_in_txn(wtx, schema, &sq)? {
            ExecutionResult::Query(mut qr) => {
                apply_view_aliases(&mut qr, &view_def.column_aliases);
                Ok(view_rows(schema, &sq, qr))
            }
            _ => Err(SqlError::InvalidValue(
                "view query did not return results".into(),
            )),
        }
    })();

    VIEW_DEPTH.with(|d| d.set(d.get() - 1));
    result
}

/// The columns of a view and those of its rows that a statement names to change them.
pub(super) fn rows_of_view(
    wtx: &mut citadel_txn::write_txn::WriteTxn<'_>,
    schema: &SchemaManager,
    view: &str,
    aliases: &[String],
    where_clause: &Option<Expr>,
) -> Result<(Vec<String>, Vec<Vec<Value>>)> {
    let select = SelectStmt {
        columns: vec![SelectColumn::AllColumns],
        from: view.to_string(),
        from_alias: None,
        from_subquery: None,
        from_args: None,
        from_json_table: None,
        joins: vec![],
        distinct: false,
        where_clause: where_clause.clone(),
        order_by: vec![],
        limit: None,
        offset: None,
        group_by: vec![],
        having: None,
    };
    let query = SelectQuery {
        ctes: vec![],
        recursive: false,
        body: QueryBody::Select(Box::new(select)),
    };
    let ExecutionResult::Query(found) = super::exec_select_query_in_txn(wtx, schema, &query)?
    else {
        return Err(SqlError::InvalidValue(
            "view query did not return results".into(),
        ));
    };
    let columns = if aliases.is_empty() {
        found.columns
    } else {
        aliases.to_vec()
    };
    if found.rows.iter().any(|row| row.len() != columns.len()) {
        return Err(SqlError::Unsupported(
            "view source row width does not match column aliases".into(),
        ));
    }
    Ok((columns, found.rows))
}

/// A view's rows keep the collations of the columns its query selected, so reading a NOCASE
/// column through a view compares the way reading it directly does.
fn view_rows(schema: &SchemaManager, sq: &SelectQuery, qr: QueryResult) -> CteRows {
    let collations = super::dml::query_output_collations(
        schema,
        &super::CteContext::default(),
        sq,
        qr.columns.len(),
    );
    CteRows::new(qr, collations)
}

pub(super) fn apply_view_aliases(qr: &mut QueryResult, aliases: &[String]) {
    for (i, alias) in aliases.iter().enumerate() {
        if i < qr.columns.len() {
            qr.columns[i] = alias.clone();
        }
    }
}

/// Merge a simple view into the outer query, replacing FROM with the real table.
pub(super) fn try_fuse_view<'a>(
    outer: &SelectStmt,
    schema: &SchemaManager,
    view_def: &ViewDef,
    cte_names: impl IntoIterator<Item = &'a str>,
) -> Result<Option<SelectStmt>> {
    let stmt = crate::parser::parse_sql(&view_def.sql)?;
    let sq = match stmt {
        Statement::Select(sq) => sq,
        _ => return Ok(None),
    };

    // Column aliases require materialization
    if !view_def.column_aliases.is_empty() {
        return Ok(None);
    }

    // Must be a simple SELECT body (no CTEs, no compound)
    if !sq.ctes.is_empty() || sq.recursive {
        return Ok(None);
    }
    let inner = match &sq.body {
        QueryBody::Select(s) => s.as_ref(),
        _ => return Ok(None),
    };

    if !inner.joins.is_empty()
        || !inner.group_by.is_empty()
        || inner.distinct
        || inner.having.is_some()
        || inner.limit.is_some()
        || inner.offset.is_some()
        || !inner.order_by.is_empty()
        || super::stmt_has_subquery(inner)
        || super::has_any_window_function(inner)
    {
        return Ok(None);
    }

    // Outer query must not have JOINs on this view
    if !outer.joins.is_empty() {
        return Ok(None);
    }

    let real_table = inner.from.to_ascii_lowercase();
    let Some(table) = schema.get(&real_table) else {
        return Ok(None);
    };

    // View definitions resolve outside the caller's CTE namespace. A fused
    // scan keeps that namespace for the outer expressions, so materialize
    // when it would redirect the view's physical base table to a caller CTE.
    if cte_names
        .into_iter()
        .any(|name| name.eq_ignore_ascii_case(&real_table))
    {
        return Ok(None);
    }

    // Preserve the view name as alias so qualified refs (e.g., view_name.col) still resolve
    let alias = outer
        .from_alias
        .clone()
        .unwrap_or_else(|| outer.from.to_ascii_lowercase());

    // The columns of `SELECT *` are the table's own, so the query reads them as written.
    let mut query = outer.clone();
    if !matches!(inner.columns.as_slice(), [SelectColumn::AllColumns]) {
        let Some(shown) = ShownColumns::of(&inner.columns, &table.columns) else {
            return Ok(None);
        };
        if shown.rewrite(&mut query, &alias).is_err() {
            return Ok(None);
        }
    }

    let merged_where = match (&inner.where_clause, query.where_clause) {
        (Some(iw), Some(ow)) => Some(Expr::BinaryOp {
            left: Box::new(iw.clone()),
            op: BinOp::And,
            right: Box::new(ow),
        }),
        (Some(w), None) => Some(w.clone()),
        (None, ow) => ow,
    };

    Ok(Some(SelectStmt {
        columns: query.columns,
        from: inner.from.clone(),
        from_alias: Some(alias),
        from_subquery: inner.from_subquery.clone(),
        from_args: inner.from_args.clone(),
        from_json_table: inner.from_json_table.clone(),
        joins: vec![],
        distinct: query.distinct,
        where_clause: merged_where,
        order_by: query.order_by,
        limit: query.limit,
        offset: query.offset,
        group_by: query.group_by,
        having: query.having,
    }))
}

/// The columns a view shows of its table, in the view's order: the name it shows each
/// under, then the column.
struct ShownColumns<'a>(Vec<(&'a str, &'a str)>);

/// A query on a view names something the view's table cannot stand in for.
struct Unmergeable;

impl<'a> ShownColumns<'a> {
    /// `None` unless every item of the view's select list is `*` or a column of the table.
    fn of(items: &'a [SelectColumn], table: &'a [ColumnDef]) -> Option<Self> {
        let mut shown = Vec::new();
        for item in items {
            match item {
                SelectColumn::AllColumns => shown.extend(
                    table
                        .iter()
                        .map(|column| (column.name.as_str(), column.name.as_str())),
                ),
                SelectColumn::Expr {
                    expr: Expr::Column(name),
                    alias,
                } => {
                    let column = table
                        .iter()
                        .find(|column| column.name.eq_ignore_ascii_case(name))?;
                    shown.push((alias.as_deref().unwrap_or(name), column.name.as_str()));
                }
                _ => return None,
            }
        }
        Some(Self(shown))
    }

    /// The column behind a name the view shows. A name it shows twice, like one it does
    /// not show, has none.
    fn column(&self, shown: &str) -> std::result::Result<&'a str, Unmergeable> {
        let mut named = self
            .0
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case(shown));
        match (named.next(), named.next()) {
            (Some(&(_, column)), None) => Ok(column),
            _ => Err(Unmergeable),
        }
    }

    /// Makes `query`, which reads the view as `view`, a query on the view's table: every
    /// column it names becomes the table's, under the name the query gave it.
    fn rewrite(&self, query: &mut SelectStmt, view: &str) -> std::result::Result<(), Unmergeable> {
        let mut columns = Vec::with_capacity(query.columns.len());
        for item in std::mem::take(&mut query.columns) {
            match item {
                SelectColumn::AllColumns => {
                    columns.extend(self.0.iter().map(|&(shown, column)| SelectColumn::Expr {
                        expr: Expr::Column(column.to_owned()),
                        alias: (shown != column).then(|| shown.to_owned()),
                    }))
                }
                SelectColumn::Expr { mut expr, alias } => {
                    let written = alias.is_none().then(|| expr_display_name(&expr));
                    self.replace(&mut expr, view)?;
                    let alias =
                        alias.or(written.filter(|written| *written != expr_display_name(&expr)));
                    columns.push(SelectColumn::Expr { expr, alias });
                }
                SelectColumn::AllFromOld | SelectColumn::AllFromNew => return Err(Unmergeable),
            }
        }
        query.columns = columns;
        query
            .where_clause
            .iter_mut()
            .chain(&mut query.group_by)
            .chain(&mut query.having)
            .chain(query.order_by.iter_mut().map(|item| &mut item.expr))
            .chain(&mut query.limit)
            .chain(&mut query.offset)
            .try_for_each(|expr| self.replace(expr, view))
    }

    /// Makes every column `expr` names a column of the table.
    fn replace(&self, expr: &mut Expr, view: &str) -> std::result::Result<(), Unmergeable> {
        match expr {
            Expr::Column(name) => *name = self.column(name)?.to_owned(),
            Expr::QualifiedColumn { table, column } => {
                if !table.eq_ignore_ascii_case(view) {
                    return Err(Unmergeable);
                }
                *column = self.column(column)?.to_owned();
            }
            _ => {
                return expr.try_for_each_part_mut(&mut |part| match part {
                    Part::Expr(expr) => self.replace(expr, view),
                    Part::Subquery(_) => Err(Unmergeable),
                })
            }
        }
        Ok(())
    }
}

pub(super) fn build_view_schema(name: &str, view: &CteRows) -> Result<TableSchema> {
    super::build_cte_schema(name, view)
}

#[cfg(test)]
#[path = "view_tests.rs"]
mod tests;
