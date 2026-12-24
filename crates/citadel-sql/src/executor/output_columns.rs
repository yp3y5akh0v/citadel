//! The output columns of a query, worked out without running it: their names, and the collation
//! that each one has from the column it shows.

use crate::eval::ColumnMap;
use crate::parser::{DerivedTable, QueryBody, SelectColumn, SelectQuery, SelectStmt};
use crate::schema::SchemaManager;
use crate::types::{Collation, ColumnDef, TableSchema, ViewDef};

use super::cte::build_cte_schema;
use super::helpers::{expr_collation, expr_display_name, projected_column};
use super::join::extend_qualified_columns;
use super::select::made_columns;
use super::view::ViewScope;
use super::{virtual_name, CteContext, CteRows};

/// The collation of each output column of a query body, so a set operation compares its rows
/// the way `=` would. SQL takes a compound's collation from its leftmost branch.
/// `width` is the row width the caller will compare.
pub(super) fn body_output_collations(
    schema: &SchemaManager,
    ctes: &CteContext,
    body: &QueryBody,
    width: usize,
) -> Vec<Collation> {
    collations(body_output_columns(schema, ctes, body), width)
}

/// The collations of a whole query's output, for a caller holding a `SelectQuery` rather
/// than a bare body - a view, or a derived table.
pub(super) fn query_output_collations(
    schema: &SchemaManager,
    ctes: &CteContext,
    query: &SelectQuery,
    width: usize,
) -> Vec<Collation> {
    collations(query_output_columns(schema, ctes, query), width)
}

/// Columns that do not match the row they describe are discarded rather than misapplied.
fn collations(columns: Option<Vec<ColumnDef>>, width: usize) -> Vec<Collation> {
    match columns {
        Some(columns) if columns.len() == width => {
            columns.iter().map(|column| column.collation).collect()
        }
        _ => vec![Collation::Binary; width],
    }
}

/// The columns a whole query produces, resolving its own WITH definitions first so a body
/// reading from one of them knows what its columns collate as. Nothing is executed here:
/// only the shape of each relation is needed.
fn query_output_columns(
    schema: &SchemaManager,
    outer: &CteContext,
    query: &SelectQuery,
) -> Option<Vec<ColumnDef>> {
    if query.ctes.is_empty() {
        return body_output_columns(schema, outer, &query.body);
    }
    let mut ctx = outer.clone();
    for cte in &query.ctes {
        // A recursive CTE takes its shape from its anchor, which is the leftmost branch
        // `body_output_columns` already reads.
        let Some(columns) = body_output_columns(schema, &ctx, &cte.body) else {
            continue;
        };
        let names = if cte.column_aliases.is_empty() {
            columns.iter().map(|col| col.name.clone()).collect()
        } else {
            cte.column_aliases.clone()
        };
        let collations = columns.iter().map(|col| col.collation).collect();
        ctx.insert(cte.name.clone(), CteRows::shape(names, collations).shared());
    }
    body_output_columns(schema, &ctx, &query.body)
}

/// The columns a query body produces: their names, and the collation each one inherits from
/// the column it was projected from.
fn body_output_columns(
    schema: &SchemaManager,
    ctes: &CteContext,
    body: &QueryBody,
) -> Option<Vec<ColumnDef>> {
    let changed = |name: &str| relation_columns(schema, &CteContext::default(), None, name);
    let (projection, source) = match body {
        QueryBody::Select(stmt) => (&stmt.columns, source_columns(schema, ctes, stmt)?),
        QueryBody::Compound(compound) => return body_output_columns(schema, ctes, &compound.left),
        QueryBody::Insert(stmt) => (stmt.returning.as_ref()?, changed(&stmt.table)?),
        QueryBody::Update(stmt) => (stmt.returning.as_ref()?, changed(&stmt.table)?),
        QueryBody::Delete(stmt) => (stmt.returning.as_ref()?, changed(&stmt.table)?),
    };
    let col_map = ColumnMap::new(&source);
    // `*` stands for every source column, so it contributes one output column each. Naming
    // it as a single placeholder the way `build_output_columns` does would make the widths
    // disagree, and a resolution that does not match the row it describes is discarded.
    let mut out = Vec::with_capacity(projection.len());
    for col in projection {
        match col {
            SelectColumn::AllColumns | SelectColumn::AllFromOld | SelectColumn::AllFromNew => {
                TableSchema::validate_column_count(out.len().checked_add(source.len())?).ok()?;
                out.extend(source.iter().cloned());
            }
            SelectColumn::Expr { expr, alias } => {
                let name = alias.clone().unwrap_or_else(|| expr_display_name(expr));
                TableSchema::validate_column_count(out.len().checked_add(1)?).ok()?;
                let collation = expr_collation(expr, &col_map);
                out.push(projected_column(name, out.len(), collation));
            }
        }
    }
    for (position, col) in out.iter_mut().enumerate() {
        col.position = position as u16;
    }
    Some(out)
}

/// The columns a select projects FROM: its own relation, then each joined one in order,
/// named the way the join executor names them so a qualified reference still resolves.
fn source_columns(
    schema: &SchemaManager,
    ctes: &CteContext,
    stmt: &SelectStmt,
) -> Option<Vec<ColumnDef>> {
    let mut out = Vec::new();
    if stmt.from.is_empty() {
        return Some(out);
    }
    let first = match made_columns(schema, stmt, None).ok()? {
        Some(names) => uncollated_columns(names),
        None => relation_columns(schema, ctes, stmt.from_subquery.as_deref(), &stmt.from)?,
    };
    extend_qualified_columns(&mut out, stmt.source_name(), &first);
    for join in &stmt.joins {
        let joined = relation_columns(schema, ctes, join.subquery.as_deref(), &join.table.name)?;
        TableSchema::validate_column_count(out.len().checked_add(joined.len())?).ok()?;
        let alias = join.table.alias.as_deref().unwrap_or(&join.table.name);
        extend_qualified_columns(&mut out, alias, &joined);
    }
    Some(out)
}

/// The columns of one relation of a FROM or a JOIN: of a derived table, or of what `name`
/// stands for.
pub(super) fn relation_columns(
    schema: &SchemaManager,
    ctes: &CteContext,
    derived: Option<&DerivedTable>,
    name: &str,
) -> Option<Vec<ColumnDef>> {
    if let Some(derived) = derived {
        return query_output_columns(schema, ctes, &derived.query);
    }
    let name = name.to_ascii_lowercase();
    if let Some(cte) = ctes.get(&name) {
        return Some(build_cte_schema(&name, cte).ok()?.columns);
    }
    if let Some(view) = schema.get_view(&name) {
        return view_columns(schema, view);
    }
    if let Some(table) = schema.get(&name) {
        return Some(table.columns.clone());
    }
    let names = schema.virtual_columns(virtual_name(&name))?;
    Some(uncollated_columns(names.iter().map(ToString::to_string)))
}

fn view_columns(schema: &SchemaManager, view: &ViewDef) -> Option<Vec<ColumnDef>> {
    let _scope = ViewScope::enter(view).ok()?;
    let query = schema.view_query(view).ok()?;
    let mut columns = query_output_columns(schema, &CteContext::default(), &query)?;
    for (column, alias) in columns.iter_mut().zip(&view.column_aliases) {
        column.name.clone_from(alias);
    }
    Some(columns)
}

/// Columns that no table stores.
fn uncollated_columns(names: impl IntoIterator<Item = String>) -> Vec<ColumnDef> {
    let names = names.into_iter().enumerate();
    names
        .map(|(position, name)| projected_column(name, position, Collation::Binary))
        .collect()
}
