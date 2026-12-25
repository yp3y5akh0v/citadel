//! The form in which a statement runs. A source that only shows columns of one table, be it a
//! view, a derived table or a CTE, gives way to the table, so that the query can use the keys
//! and indexes of the table. Then the qualifiers go that tell no columns apart: `v.amount` in
//! `FROM t v` is the column `amount` of `t`, and the ways to run a statement look for the plain
//! name.

mod ctes;
mod shown;

use std::convert::Infallible;

use crate::error::Result;
use crate::parser::*;
use crate::planner::conjunction;
use crate::schema::SchemaManager;
use crate::types::TableSchema;

use super::helpers::reads_qualified_column;
use super::output_columns::Shapes;
use super::view::ViewScope;
use ctes::inline_ctes;
use shown::{Reader, Shown};

/// Parses a statement that a caller submits, see [`normalize_submitted`].
pub(crate) fn parse_normalized(schema: &SchemaManager, sql: &str) -> Result<Statement> {
    let mut stmt = parse_unresolved(sql)?;
    normalize_submitted(schema, &mut stmt)?;
    Ok(stmt)
}

/// [`normalize`] for a statement that a caller submits, whose columns must exist.
pub(crate) fn normalize_submitted(schema: &SchemaManager, stmt: &mut Statement) -> Result<()> {
    resolve_columns(stmt, Shapes::of(schema))?;
    normalize(schema, stmt);
    Ok(())
}

/// The form of a statement depends on the definitions of its views and tables: it is good for
/// the generation of `schema` that it was made with.
pub(super) fn normalize(schema: &SchemaManager, stmt: &mut Statement) {
    Normalizer::new(schema).statement(stmt);
}

pub(crate) fn normalize_query(schema: &SchemaManager, query: &mut SelectQuery) {
    Normalizer::new(schema).query(query);
}

pub(super) fn normalize_select(schema: &SchemaManager, select: &mut SelectStmt) {
    Normalizer::new(schema).select(select);
}

struct Normalizer<'a> {
    schema: &'a SchemaManager,
    /// The CTEs in scope, which can stand in the place of a table of their name.
    ctes: Vec<String>,
    /// The sources around the query, whose rows it can read.
    around: Vec<String>,
}

impl<'a> Normalizer<'a> {
    fn new(schema: &'a SchemaManager) -> Self {
        Self {
            schema,
            ctes: Vec::new(),
            around: Vec::new(),
        }
    }

    fn statement(&mut self, stmt: &mut Statement) {
        match stmt {
            Statement::Select(query) => self.query(query),
            Statement::Insert(insert) => self.insert(insert),
            Statement::Update(update) => self.update(update),
            Statement::Delete(delete) => self.delete(delete),
            Statement::Explain { inner, .. } => self.statement(inner),
            _ => {}
        }
    }

    fn query(&mut self, query: &mut SelectQuery) {
        inline_ctes(query);
        let outer = self.ctes.len();
        for cte in &mut query.ctes {
            // A CTE sees itself only in WITH RECURSIVE.
            if !query.recursive {
                self.body(&mut cte.body);
            }
            self.ctes.push(cte.name.clone());
            if query.recursive {
                self.body(&mut cte.body);
            }
        }
        self.body(&mut query.body);
        self.ctes.truncate(outer);
    }

    fn body(&mut self, body: &mut QueryBody) {
        match body {
            QueryBody::Select(select) => self.select(select),
            QueryBody::Compound(compound) => {
                self.body(&mut compound.left);
                self.body(&mut compound.right);
            }
            QueryBody::Insert(insert) => self.insert(insert),
            QueryBody::Update(update) => self.update(update),
            QueryBody::Delete(delete) => self.delete(delete),
        }
    }

    fn select(&mut self, select: &mut SelectStmt) {
        let sources: Vec<String> = select.source_names().map(str::to_owned).collect();
        let joined = select.joins.iter_mut().flat_map(|join| &mut join.subquery);
        for derived in select.from_subquery.iter_mut().chain(joined) {
            let beside: &[String] = if derived.lateral { &sources } else { &[] };
            self.inside(beside, |inside| inside.query(&mut derived.query));
        }
        for column in &mut select.columns {
            column.rewrite(|expr| self.subqueries(expr, &sources));
        }
        for expr in select.clauses_mut() {
            self.subqueries(expr, &sources);
        }
        if let Some(merged) = self.merged(select) {
            *select = merged;
        }
        if self.around.is_empty() {
            self.drop_qualifiers(select);
        }
    }

    /// Runs `normalize` for a query that can read the rows of `sources`.
    fn inside(&mut self, sources: &[String], normalize: impl FnOnce(&mut Self)) {
        let outer = self.around.len();
        self.around.extend_from_slice(sources);
        normalize(self);
        self.around.truncate(outer);
    }

    fn subqueries(&mut self, expr: &mut Expr, sources: &[String]) {
        let Ok(()) = expr.try_for_each_part_mut(&mut |part| {
            match part {
                PartMut::Expr(part) => self.subqueries(part, sources),
                PartMut::Subquery(subquery) => {
                    self.inside(sources, |inside| inside.select(subquery));
                }
            }
            Ok::<_, Infallible>(())
        });
    }

    fn insert(&mut self, insert: &mut InsertStmt) {
        match &mut insert.source {
            InsertSource::Values(rows) => {
                for expr in rows.iter_mut().flatten() {
                    self.subqueries(expr, &[]);
                }
            }
            InsertSource::Select(query) => self.query(query),
        }
        if let Some(OnConflictClause {
            action:
                OnConflictAction::DoUpdate {
                    assignments,
                    where_clause,
                },
            ..
        }) = &mut insert.on_conflict
        {
            self.change(&insert.table, assignments, where_clause);
        }
    }

    fn update(&mut self, update: &mut UpdateStmt) {
        let condition = &mut update.where_clause;
        self.change(&update.table, &mut update.assignments, condition);
    }

    fn delete(&mut self, delete: &mut DeleteStmt) {
        self.change(&delete.table, &mut [], &mut delete.where_clause);
    }

    /// A plain name in a change of a table's rows is a column of the row that is changed.
    fn change(
        &mut self,
        name: &str,
        assignments: &mut [(String, Expr)],
        condition: &mut Option<Expr>,
    ) {
        let table = self.schema.get(name);
        let changed = [name.to_owned()];
        let assigned = assignments.iter_mut().map(|(_, expr)| expr);
        for expr in assigned.chain(condition) {
            self.subqueries(expr, &changed);
            if let Some(table) = table {
                drop_qualifier(expr, name, table);
            }
        }
    }

    /// `query` as a query on the relation behind its only source, if this source just shows
    /// all that the relation has or some columns of a table.
    fn merged(&self, query: &SelectStmt) -> Option<SelectStmt> {
        let stored;
        let (source, aliases): (&SelectQuery, &[String]) = match &query.from_subquery {
            Some(derived) if query.joins.is_empty() => (&derived.query, &[]),
            Some(_) => return None,
            None => {
                let view = self.schema.get_view(self.only_stored(query)?)?;
                let _scope = ViewScope::enter(view).ok()?;
                stored = self.schema.view_query(view).ok()?;
                (&stored, &view.column_aliases)
            }
        };
        let source = plain_read(source)?;
        let relation = self.only_stored(source)?;
        let name = query.source_name();
        let mut merged = query.clone();
        // On all columns under their own names a query stays as it is, with its subqueries.
        let shows_all = matches!(source.columns.as_slice(), [SelectColumn::AllColumns]);
        if !shows_all || !aliases.is_empty() {
            let shown = Shown::of(source, aliases, self.schema.get(relation)?)?;
            let reader = Reader {
                name,
                around: &self.around,
            };
            shown.rename(&mut merged, &reader).ok()?;
        }
        let condition = source.where_clause.iter().cloned();
        merged.where_clause = conjunction(condition.chain(merged.where_clause));
        merged.from = source.from.clone();
        merged.from_alias = Some(name.to_owned());
        merged.from_subquery = None;
        Some(merged)
    }

    /// Drops the qualifiers of a query that reads one table.
    fn drop_qualifiers(&self, select: &mut SelectStmt) {
        let stored = self.only_stored(select);
        let Some(table) = stored.and_then(|name| self.schema.get(name)) else {
            return;
        };
        let name = select.source_name().to_owned();
        for column in &mut select.columns {
            column.rewrite(|expr| drop_qualifier(expr, &name, table));
        }
        for expr in select.clauses_mut() {
            drop_qualifier(expr, &name, table);
        }
    }

    /// The table or view that `query` reads, if it has no other source.
    fn only_stored<'q>(&self, query: &'q SelectStmt) -> Option<&'q str> {
        let relation = query.only_relation();
        relation.filter(|name| !has_name(&self.ctes, name))
    }
}

fn has_name(names: &[String], name: &str) -> bool {
    names.iter().any(|known| known.eq_ignore_ascii_case(name))
}

/// Drops the qualifier `name` from the columns that `table` has. A subquery keeps it, since its
/// own source can have a column of the plain name.
fn drop_qualifier(expr: &mut Expr, name: &str, table: &TableSchema) {
    expr.replace(&mut |expr| match expr {
        Expr::QualifiedColumn {
            table: qualifier,
            column,
        } if qualifier.eq_ignore_ascii_case(name) && table.column_index(column).is_some() => {
            Some(Expr::Column(column.clone()))
        }
        _ => None,
    });
}

/// The select of `query` if it gives one row for each row of its source, or for each one that
/// fulfils a condition.
fn plain_read(query: &SelectQuery) -> Option<&SelectStmt> {
    let QueryBody::Select(select) = &query.body else {
        return None;
    };
    let keeps_rows = !select.distinct
        && select.group_by.is_empty()
        && select.having.is_none()
        && select.order_by.is_empty()
        && select.limit.is_none()
        && select.offset.is_none();
    // The query that takes over the condition reads the table by another name, which a
    // qualified column or a subquery would have to know.
    let condition_moves = select
        .where_clause
        .as_ref()
        .is_none_or(|condition| !has_subquery(condition) && !reads_qualified_column(condition));
    (query.ctes.is_empty() && keeps_rows && condition_moves).then_some(select)
}

#[cfg(test)]
#[path = "normalize_tests.rs"]
mod tests;
