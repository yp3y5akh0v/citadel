//! The names in a statement. A qualified column reference names a source of its query or of a
//! query around it. Execution matches a source by the name it gives the source, and resolves a
//! column by its name alone once the qualifier matches nothing, so resolution rewrites every
//! other spelling to that name, and SQL a caller submits must not carry a qualifier that names
//! no source. Where the columns of the sources are known, it must not name a column that none
//! of them has either.

use std::borrow::Cow;
use std::rc::Rc;

use super::*;
use crate::eval::ColumnMap;

/// What resolution does with a qualifier that names no source in scope, or
/// more than one.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Unresolved {
    /// SQL a caller submits: the reference is an error.
    Reject,
    /// Stored views and trigger bodies are resolved again on every use; keeping
    /// the reference lets a definition saved before the check keep working. It
    /// may also name a table that has an alias by its own name.
    Keep,
}

/// What a column of a row the statement supplies reads: the row's name, then the column's.
pub(super) type RowValues<'a> = &'a dyn Fn(&str, &str) -> Result<Expr>;

/// The columns of the relations that a statement reads. The parser knows none, so that a
/// statement is resolved once more where there is a schema.
pub(crate) trait Relations<'s> {
    /// Of the first source in the FROM of `select`.
    fn of_from(&self, select: &SelectStmt) -> Option<Cow<'s, ColumnMap>>;
    /// Of the source that `join` adds.
    fn of_join(&self, join: &JoinClause) -> Option<Cow<'s, ColumnMap>>;
    /// Of the table or view that a statement changes.
    fn of_target(&self, name: &str) -> Option<Cow<'s, ColumnMap>>;
    /// Of the rows that a query gives.
    fn of_output(&self, body: &QueryBody) -> Option<Cow<'s, ColumnMap>>;
    /// These relations and the one that `cte` defines, or `None` if its columns are not known.
    fn with_cte(&self, cte: &CteDefinition) -> Option<Rc<dyn Relations<'s> + 's>>;
}

pub(super) fn resolve_names(stmt: &mut Statement, unresolved: Unresolved) -> Result<()> {
    Resolver::new(unresolved, None).statement(stmt)
}

/// Resolves a statement that a caller submits: each column that it names must be one of
/// `relations`. What reads a relation that is not among them fails when it runs.
pub(crate) fn resolve_columns<'s>(
    stmt: &mut Statement,
    relations: Rc<dyn Relations<'s> + 's>,
) -> Result<()> {
    Resolver::new(Unresolved::Reject, Some(relations)).statement(stmt)
}

/// Resolves a statement of a row trigger's stored body for one firing. Each column it reads
/// from OLD or NEW becomes the expression `values` gives, so that nothing later can take the
/// reference for a column of a table the statement reads.
pub(super) fn resolve_trigger_body(stmt: &mut Statement, values: RowValues<'_>) -> Result<()> {
    let mut resolver = Resolver::new(Unresolved::Keep, None);
    resolver.changed = Some(ChangedRow {
        columns: None,
        values: Some(values),
    });
    resolver.statement(stmt)
}

/// The names that stand for the changed row.
const CHANGED: [&str; 2] = ["old", "new"];

/// The row that OLD and NEW stand for in a trigger body or a RETURNING clause.
struct ChangedRow<'a> {
    columns: Option<Rc<Cow<'a, ColumnMap>>>,
    /// What its columns read, when it is that of a trigger's firing.
    values: Option<RowValues<'a>>,
}

#[derive(Clone)]
struct Source<'a> {
    /// The names a qualifier may use: the alias, or the name when there is
    /// none. A dotted name is also visible by its last part.
    names: Vec<String>,
    /// The name execution gives the source.
    canonical: String,
    /// Its own name, which an alias hides.
    own: String,
    /// `None` when they are not known.
    columns: Option<Rc<Cow<'a, ColumnMap>>>,
    /// Whether a column needs a qualifier, as those of EXCLUDED do.
    qualified_only: bool,
}

impl<'a> Source<'a> {
    fn new(name: &str, alias: Option<&str>, columns: Option<Cow<'a, ColumnMap>>) -> Self {
        let canonical = alias.unwrap_or(name).to_ascii_lowercase();
        let mut names = vec![canonical.clone()];
        if let Some((_, last)) = canonical.rsplit_once('.') {
            names.push(last.to_owned());
        }
        Self {
            names,
            canonical,
            own: name.to_ascii_lowercase(),
            columns: columns.map(Rc::new),
            qualified_only: false,
        }
    }

    /// Checks that it has the columns of these names, if its columns are known.
    fn check_columns<'c>(&self, names: impl IntoIterator<Item = &'c String>) -> Result<()> {
        let Some(columns) = &self.columns else {
            return Ok(());
        };
        let mut names = names.into_iter();
        let unknown = names.find(|name| columns.count(&name.to_ascii_lowercase()) == 0);
        unknown.map_or(Ok(()), |name| Err(SqlError::ColumnNotFound(name.clone())))
    }
}

/// What the expressions of a query can name.
struct Scope<'a> {
    sources: Vec<Source<'a>>,
    /// The names of its output columns, in the clauses that see them.
    outputs: Vec<String>,
}

enum Resolution<'a> {
    Source(&'a Source<'a>),
    Changed(&'a ChangedRow<'a>),
    Ambiguous,
    Unknown,
}

struct Resolver<'a> {
    /// `None` without a schema, or beside a CTE whose columns are not known.
    relations: Option<Rc<dyn Relations<'a> + 'a>>,
    /// Of each enclosing query, innermost last.
    scopes: Vec<Scope<'a>>,
    /// The row that OLD and NEW stand for. A source of the same name wins.
    changed: Option<ChangedRow<'a>>,
    unresolved: Unresolved,
}

impl<'a> Resolver<'a> {
    fn new(unresolved: Unresolved, relations: Option<Rc<dyn Relations<'a> + 'a>>) -> Self {
        Self {
            relations,
            scopes: Vec::new(),
            changed: None,
            unresolved,
        }
    }

    fn in_scope<T>(
        &mut self,
        sources: Vec<Source<'a>>,
        resolve: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        self.scopes.push(Scope {
            sources,
            outputs: Vec::new(),
        });
        let result = resolve(self);
        self.scopes.pop();
        result
    }

    /// The innermost query with a source of this name decides; two sources
    /// of one query that share it are ambiguous.
    fn resolve(&self, qualifier: &str) -> Resolution<'_> {
        let qualifier = qualifier.to_ascii_lowercase();
        for scope in self.scopes.iter().rev() {
            let mut named = scope
                .sources
                .iter()
                .filter(|source| source.names.contains(&qualifier));
            if let Some(source) = named.next() {
                return match named.next() {
                    Some(_) => Resolution::Ambiguous,
                    None => Resolution::Source(source),
                };
            }
        }
        if let Some(row) = &self.changed {
            if CHANGED.contains(&qualifier.as_str()) {
                return Resolution::Changed(row);
            }
        }
        let hidden = match self.unresolved {
            Unresolved::Reject => None,
            Unresolved::Keep => self.hidden(&qualifier),
        };
        hidden.map_or(Resolution::Unknown, Resolution::Source)
    }

    /// The source of this name whose alias hides it: that of the outermost
    /// query, which is what such a reference read before the check.
    fn hidden(&self, name: &str) -> Option<&Source<'a>> {
        self.scopes.iter().find_map(|scope| {
            let mut named = scope.sources.iter().filter(|source| source.own == name);
            let source = named.next()?;
            named.next().is_none().then_some(source)
        })
    }

    /// Checks a column that is named without a source. The innermost query that has one of this
    /// name decides.
    fn plain(&self, name: &str) -> Result<()> {
        if self.relations.is_none() {
            return Ok(());
        }
        for scope in self.scopes.iter().rev() {
            let mut outputs = scope.outputs.iter();
            if outputs.any(|output| output.eq_ignore_ascii_case(name)) {
                return Ok(());
            }
            let sources = scope.sources.iter().filter(|source| !source.qualified_only);
            let found: Option<usize> = sources
                .map(|source| Some(source.columns.as_ref()?.count(name)))
                .sum();
            match found {
                Some(0) => {}
                None | Some(1) => return Ok(()),
                Some(_) => return Err(SqlError::AmbiguousColumn(name.to_owned())),
            }
        }
        Err(SqlError::ColumnNotFound(name.to_owned()))
    }

    fn columns(
        &self,
        of: impl FnOnce(&(dyn Relations<'a> + 'a)) -> Option<Cow<'a, ColumnMap>>,
    ) -> Option<Cow<'a, ColumnMap>> {
        self.relations.as_deref().and_then(of)
    }

    /// The table or view that a statement changes.
    fn target(&self, name: &str) -> Source<'a> {
        Source::new(name, None, self.columns(|known| known.of_target(name)))
    }

    fn statement(&mut self, stmt: &mut Statement) -> Result<()> {
        match stmt {
            Statement::Select(query) => self.query(query),
            Statement::Insert(insert) => self.insert(insert),
            Statement::Update(update) => self.update(update),
            Statement::Delete(delete) => self.delete(delete),
            Statement::Explain { inner, .. } => self.statement(inner),
            // The body is stored as text and resolved each time it is parsed.
            Statement::CreateView(view) if self.unresolved == Unresolved::Reject => {
                self.statement(&mut parse_unresolved(&view.sql)?)
            }
            Statement::CreateMaterializedView(view) => self.query(&mut view.select_parsed),
            Statement::CreateTrigger(trigger) => self.trigger(trigger),
            _ => Ok(()),
        }
    }

    fn trigger(&mut self, trigger: &mut CreateTriggerStmt) -> Result<()> {
        let mut fired = Vec::new();
        // Only a row trigger has the row that fired it. Its condition also reads the columns of
        // that row by their plain names.
        if trigger.granularity == TriggerGranularity::ForEachRow {
            let target = self.target(&trigger.target);
            self.changed = Some(ChangedRow {
                columns: target.columns.clone(),
                values: None,
            });
            fired.push(Source {
                names: Vec::new(),
                ..target
            });
        }
        if let Some(when) = &mut trigger.when_expr {
            self.in_scope(fired, |r| r.expr(when))?;
        }
        trigger
            .body
            .iter_mut()
            .try_for_each(|stmt| self.statement(stmt))
    }

    fn query(&mut self, query: &mut SelectQuery) -> Result<()> {
        let around = self.relations.clone();
        for cte in &mut query.ctes {
            // A CTE sees itself only in WITH RECURSIVE.
            if !query.recursive {
                self.body(&mut cte.body)?;
            }
            self.relations = self.relations.take().and_then(|known| known.with_cte(cte));
            if query.recursive {
                self.body(&mut cte.body)?;
            }
        }
        self.body(&mut query.body)?;
        self.relations = around;
        Ok(())
    }

    fn body(&mut self, body: &mut QueryBody) -> Result<()> {
        match body {
            QueryBody::Select(select) => self.select(select),
            QueryBody::Compound(compound) => {
                self.body(&mut compound.left)?;
                self.body(&mut compound.right)?;
                self.compound_order(compound)
            }
            QueryBody::Insert(insert) => self.insert(insert),
            QueryBody::Update(update) => self.update(update),
            QueryBody::Delete(delete) => self.delete(delete),
        }
    }

    /// A compound's ORDER BY names its output columns.
    fn compound_order(&self, compound: &CompoundSelect) -> Result<()> {
        if compound.order_by.is_empty() {
            return Ok(());
        }
        let Some(outputs) = self.columns(|known| known.of_output(&compound.left)) else {
            return Ok(());
        };
        let mut unknown = None;
        let mut items = compound.order_by.iter();
        items.any(|item| {
            item.expr.any(&mut |expr| {
                unknown = match expr {
                    Expr::Column(name) => outputs.resolve(name).err(),
                    Expr::QualifiedColumn { table, column } => {
                        outputs.resolve_qualified(table, column).err()
                    }
                    _ => None,
                };
                unknown.is_some()
            })
        });
        unknown.map_or(Ok(()), Err)
    }

    fn select(&mut self, select: &mut SelectStmt) -> Result<()> {
        // A derived table sees the queries around this one, and a LATERAL one
        // also the sources before it; a table function's arguments likewise.
        let mut sources = Vec::new();
        if let Some(derived) = &mut select.from_subquery {
            self.query(&mut derived.query)?;
        }
        for arg in select.from_args.iter_mut().flatten() {
            self.expr(arg)?;
        }
        if let Some(json_table) = &mut select.from_json_table {
            self.expr(&mut json_table.source)?;
        }
        if !select.from.is_empty() {
            let columns = self.columns(|known| known.of_from(select));
            let alias = select.from_alias.as_deref();
            sources.push(Source::new(&select.from, alias, columns));
        }
        for join in &mut select.joins {
            match &mut join.subquery {
                Some(derived) if derived.lateral => {
                    self.in_scope(sources.clone(), |r| r.query(&mut derived.query))?
                }
                Some(derived) => self.query(&mut derived.query)?,
                None => {
                    for arg in join.table.args.iter_mut().flatten() {
                        self.in_scope(sources.clone(), |r| r.expr(arg))?;
                    }
                }
            }
            let columns = self.columns(|known| known.of_join(join));
            let alias = join.table.alias.as_deref();
            sources.push(Source::new(&join.table.name, alias, columns));
        }
        // A join's condition sees its own source and the ones before it, never a later one.
        let before_joins = sources.len() - select.joins.len();
        for (join, visible) in select.joins.iter_mut().zip(before_joins + 1..) {
            if let Some(on) = &mut join.on_clause {
                self.in_scope(sources[..visible].to_vec(), |r| r.expr(on))?;
            }
        }
        self.in_scope(sources, |r| {
            r.projections(&mut select.columns)?;
            if !select.joins.is_empty() {
                for item in &mut select.order_by {
                    if let Some(column) = output_column(item, &select.columns) {
                        item.expr = column;
                    }
                }
            }
            if let Some(condition) = &mut select.where_clause {
                r.expr(condition)?;
            }
            r.show_outputs(&select.columns);
            for expr in select
                .group_by
                .iter_mut()
                .chain(&mut select.having)
                .chain(select.order_by.iter_mut().map(|item| &mut item.expr))
                .chain(&mut select.limit)
                .chain(&mut select.offset)
            {
                r.expr(expr)?;
            }
            Ok(())
        })
    }

    /// Lets the clauses that follow name the output columns of the innermost query.
    fn show_outputs(&mut self, columns: &[SelectColumn]) {
        if self.relations.is_none() {
            return;
        }
        let Some(scope) = self.scopes.last_mut() else {
            return;
        };
        let names = columns.iter().filter_map(|column| match column {
            SelectColumn::Expr { expr, alias } => {
                Some(alias.clone().unwrap_or_else(|| expr_display_name(expr)))
            }
            SelectColumn::AllColumns | SelectColumn::AllFromOld | SelectColumn::AllFromNew => None,
        });
        scope.outputs = names.collect();
    }

    fn insert(&mut self, insert: &mut InsertStmt) -> Result<()> {
        match &mut insert.source {
            InsertSource::Values(rows) => {
                for expr in rows.iter_mut().flatten() {
                    self.expr(expr)?;
                }
            }
            InsertSource::Select(query) => self.query(query)?,
        }
        let target = self.target(&insert.table);
        target.check_columns(&insert.columns)?;
        if let Some(conflict) = &mut insert.on_conflict {
            self.on_conflict(&target, conflict)?;
        }
        self.returning(target, insert.returning.as_deref_mut())
    }

    fn on_conflict(&mut self, target: &Source<'a>, conflict: &mut OnConflictClause) -> Result<()> {
        if let Some(ConflictTarget::Columns(columns)) = &conflict.target {
            target.check_columns(columns)?;
        }
        let OnConflictAction::DoUpdate {
            assignments,
            where_clause,
        } = &mut conflict.action
        else {
            return Ok(());
        };
        target.check_columns(assignments.iter().map(|(column, _)| column))?;
        let excluded = Source {
            columns: target.columns.clone(),
            qualified_only: true,
            ..Source::new("excluded", None, None)
        };
        self.in_scope(vec![target.clone(), excluded], |r| {
            for (_, expr) in assignments.iter_mut() {
                r.expr(expr)?;
            }
            where_clause.iter_mut().try_for_each(|expr| r.expr(expr))
        })
    }

    fn update(&mut self, update: &mut UpdateStmt) -> Result<()> {
        let target = self.target(&update.table);
        target.check_columns(update.assignments.iter().map(|(column, _)| column))?;
        self.in_scope(vec![target.clone()], |r| {
            for (_, expr) in &mut update.assignments {
                r.expr(expr)?;
            }
            update
                .where_clause
                .iter_mut()
                .try_for_each(|expr| r.expr(expr))
        })?;
        self.returning(target, update.returning.as_deref_mut())
    }

    fn delete(&mut self, delete: &mut DeleteStmt) -> Result<()> {
        let target = self.target(&delete.table);
        if let Some(condition) = &mut delete.where_clause {
            self.in_scope(vec![target.clone()], |r| r.expr(condition))?;
        }
        self.returning(target, delete.returning.as_deref_mut())
    }

    /// RETURNING may also read the row before and after the change as OLD and
    /// NEW: the statement's own rows, also inside a trigger's body.
    fn returning(
        &mut self,
        target: Source<'a>,
        columns: Option<&mut [SelectColumn]>,
    ) -> Result<()> {
        let Some(columns) = columns else {
            return Ok(());
        };
        let around = self.changed.replace(ChangedRow {
            columns: target.columns.clone(),
            values: None,
        });
        self.in_scope(vec![target], |r| r.projections(columns))?;
        self.changed = around;
        Ok(())
    }

    fn projections(&mut self, columns: &mut [SelectColumn]) -> Result<()> {
        columns
            .iter_mut()
            .try_for_each(|column| column.try_rewrite(|expr| self.expr(expr)))
    }

    fn expr(&mut self, expr: &mut Expr) -> Result<()> {
        let (table, column) = match expr {
            Expr::Column(name) => return self.plain(name),
            Expr::QualifiedColumn { table, column } => (table, column),
            _ => {
                return expr.try_for_each_part_mut(&mut |part| match part {
                    PartMut::Expr(expr) => self.expr(expr),
                    PartMut::Subquery(subquery) => self.select(subquery),
                })
            }
        };
        match self.resolve(table) {
            Resolution::Source(source) => {
                check_column(source.columns.as_ref(), table, column)?;
                if *table != source.canonical {
                    table.clone_from(&source.canonical);
                }
            }
            Resolution::Changed(row) => {
                check_column(row.columns.as_ref(), table, column)?;
                if let Some(values) = row.values {
                    *expr = values(table, column)?;
                }
            }
            Resolution::Ambiguous if self.unresolved == Unresolved::Reject => {
                return Err(SqlError::AmbiguousColumn(format!("{table}.{column}")));
            }
            Resolution::Unknown if self.unresolved == Unresolved::Reject => {
                return Err(SqlError::ColumnNotFound(format!("{table}.{column}")));
            }
            Resolution::Ambiguous | Resolution::Unknown => {}
        }
        Ok(())
    }
}

/// Checks that a source has one column of this name, if its columns are known.
fn check_column(
    columns: Option<&Rc<Cow<'_, ColumnMap>>>,
    qualifier: &str,
    column: &str,
) -> Result<()> {
    let name = || format!("{qualifier}.{column}");
    match columns.map_or(1, |columns| columns.count(column)) {
        0 => Err(SqlError::ColumnNotFound(name())),
        1 => Ok(()),
        _ => Err(SqlError::AmbiguousColumn(name())),
    }
}

/// The column `ORDER BY <name>` reads in a join, where two tables can share the name: the
/// output column of that name, which the select list names through a qualified column.
/// `None` for any other item, and when no single such column has the name.
fn output_column(item: &OrderByItem, columns: &[SelectColumn]) -> Option<Expr> {
    let Expr::Column(name) = &item.expr else {
        return None;
    };
    let mut tables = columns.iter().filter_map(|column| match column {
        SelectColumn::Expr {
            expr: Expr::QualifiedColumn { table, column },
            alias: None,
        } if column == name => Some(table),
        _ => None,
    });
    let table = tables.next()?;
    tables
        .all(|other| other == table)
        .then(|| Expr::QualifiedColumn {
            table: table.clone(),
            column: name.clone(),
        })
}
