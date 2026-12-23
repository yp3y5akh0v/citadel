//! A qualified column reference names a source of its query or of a query
//! around it. Execution matches a source by the name it gives the source, and
//! resolves a column by its name alone once the qualifier matches nothing, so
//! resolution rewrites every other spelling to that name, and SQL a caller
//! submits must not carry a qualifier that names no source.

use super::*;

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

pub(super) fn resolve_qualifiers(stmt: &mut Statement, unresolved: Unresolved) -> Result<()> {
    Resolver {
        scopes: Vec::new(),
        rows: Vec::new(),
        values: None,
        unresolved,
    }
    .statement(stmt)
}

/// Resolves a statement of a row trigger's stored body for one firing. Each column it reads
/// from OLD or NEW becomes the expression `values` gives, so that nothing later can take the
/// reference for a column of a table the statement reads.
pub(super) fn resolve_trigger_body(stmt: &mut Statement, values: RowValues<'_>) -> Result<()> {
    Resolver {
        scopes: Vec::new(),
        rows: vec!["old", "new"],
        values: Some(values),
        unresolved: Unresolved::Keep,
    }
    .statement(stmt)
}

#[derive(Clone)]
struct Source {
    /// The names a qualifier may use: the alias, or the name when there is
    /// none. A dotted name is also visible by its last part.
    names: Vec<String>,
    /// The name execution gives the source.
    canonical: String,
    /// Its own name, which an alias hides.
    own: String,
}

impl Source {
    fn new(name: &str, alias: Option<&str>) -> Self {
        let canonical = alias.unwrap_or(name).to_ascii_lowercase();
        let mut names = vec![canonical.clone()];
        if let Some((_, last)) = canonical.rsplit_once('.') {
            names.push(last.to_owned());
        }
        Self {
            names,
            canonical,
            own: name.to_ascii_lowercase(),
        }
    }
}

enum Resolution<'a> {
    Source(&'a str),
    Row,
    Ambiguous,
    Unknown,
}

struct Resolver<'a> {
    /// The sources of each enclosing query, innermost last.
    scopes: Vec<Vec<Source>>,
    /// Rows the statement supplies without a source: OLD and NEW in a trigger
    /// body or a RETURNING clause. A source of the same name wins.
    rows: Vec<&'static str>,
    /// What the columns of `rows` read, when the rows are those of a trigger's firing.
    values: Option<RowValues<'a>>,
    unresolved: Unresolved,
}

impl Resolver<'_> {
    fn in_scope<T>(
        &mut self,
        sources: Vec<Source>,
        resolve: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        self.scopes.push(sources);
        let result = resolve(self);
        self.scopes.pop();
        result
    }

    /// The innermost query with a source of this name decides; two sources
    /// of one query that share it are ambiguous.
    fn resolve(&self, qualifier: &str) -> Resolution<'_> {
        let qualifier = qualifier.to_ascii_lowercase();
        for sources in self.scopes.iter().rev() {
            let mut named = sources
                .iter()
                .filter(|source| source.names.contains(&qualifier));
            if let Some(source) = named.next() {
                return match named.next() {
                    Some(_) => Resolution::Ambiguous,
                    None => Resolution::Source(&source.canonical),
                };
            }
        }
        if self.rows.contains(&qualifier.as_str()) {
            return Resolution::Row;
        }
        let hidden = match self.unresolved {
            Unresolved::Reject => None,
            Unresolved::Keep => self.hidden(&qualifier),
        };
        hidden.map_or(Resolution::Unknown, Resolution::Source)
    }

    /// The source of this name whose alias hides it: that of the outermost
    /// query, which is what such a reference read before the check.
    fn hidden(&self, name: &str) -> Option<&str> {
        self.scopes.iter().find_map(|sources| {
            let mut named = sources.iter().filter(|source| source.own == name);
            let source = named.next()?;
            named.next().is_none().then_some(source.canonical.as_str())
        })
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
                parse_submitted(&view.sql).map(drop)
            }
            Statement::CreateMaterializedView(view) => self.query(&mut view.select_parsed),
            Statement::CreateTrigger(trigger) => {
                // Only a row trigger has the row that fired it.
                if trigger.granularity == TriggerGranularity::ForEachRow {
                    self.rows = vec!["old", "new"];
                }
                if let Some(when) = &mut trigger.when_expr {
                    self.expr(when)?;
                }
                trigger
                    .body
                    .iter_mut()
                    .try_for_each(|stmt| self.statement(stmt))
            }
            _ => Ok(()),
        }
    }

    fn query(&mut self, query: &mut SelectQuery) -> Result<()> {
        for cte in &mut query.ctes {
            self.body(&mut cte.body)?;
        }
        self.body(&mut query.body)
    }

    fn body(&mut self, body: &mut QueryBody) -> Result<()> {
        match body {
            QueryBody::Select(select) => self.select(select),
            // A compound's ORDER BY names its output columns.
            QueryBody::Compound(compound) => {
                self.body(&mut compound.left)?;
                self.body(&mut compound.right)
            }
            QueryBody::Insert(insert) => self.insert(insert),
            QueryBody::Update(update) => self.update(update),
            QueryBody::Delete(delete) => self.delete(delete),
        }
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
            sources.push(Source::new(&select.from, select.from_alias.as_deref()));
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
            sources.push(Source::new(&join.table.name, join.table.alias.as_deref()));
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
            for expr in select
                .where_clause
                .iter_mut()
                .chain(&mut select.group_by)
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

    fn insert(&mut self, insert: &mut InsertStmt) -> Result<()> {
        match &mut insert.source {
            InsertSource::Values(rows) => {
                for expr in rows.iter_mut().flatten() {
                    self.expr(expr)?;
                }
            }
            InsertSource::Select(query) => self.query(query)?,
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
            let conflict = vec![
                Source::new(&insert.table, None),
                Source::new("excluded", None),
            ];
            self.in_scope(conflict, |r| {
                for (_, expr) in assignments.iter_mut() {
                    r.expr(expr)?;
                }
                where_clause.iter_mut().try_for_each(|expr| r.expr(expr))
            })?;
        }
        let target = vec![Source::new(&insert.table, None)];
        self.in_scope(target, |r| r.returning(insert.returning.as_deref_mut()))
    }

    fn update(&mut self, update: &mut UpdateStmt) -> Result<()> {
        let target = vec![Source::new(&update.table, None)];
        self.in_scope(target, |r| {
            for (_, expr) in &mut update.assignments {
                r.expr(expr)?;
            }
            if let Some(expr) = &mut update.where_clause {
                r.expr(expr)?;
            }
            r.returning(update.returning.as_deref_mut())
        })
    }

    fn delete(&mut self, delete: &mut DeleteStmt) -> Result<()> {
        let target = vec![Source::new(&delete.table, None)];
        self.in_scope(target, |r| {
            if let Some(expr) = &mut delete.where_clause {
                r.expr(expr)?;
            }
            r.returning(delete.returning.as_deref_mut())
        })
    }

    /// RETURNING may also read the row before and after the change as OLD and
    /// NEW: the statement's own rows, also inside a trigger's body.
    fn returning(&mut self, columns: Option<&mut [SelectColumn]>) -> Result<()> {
        let rows = std::mem::replace(&mut self.rows, vec!["old", "new"]);
        let values = self.values.take();
        let result = columns.map_or(Ok(()), |columns| self.projections(columns));
        self.rows = rows;
        self.values = values;
        result
    }

    fn projections(&mut self, columns: &mut [SelectColumn]) -> Result<()> {
        columns
            .iter_mut()
            .try_for_each(|column| column.try_rewrite(|expr| self.expr(expr)))
    }

    fn expr(&mut self, expr: &mut Expr) -> Result<()> {
        let Expr::QualifiedColumn { table, column } = expr else {
            return expr.try_for_each_part_mut(&mut |part| match part {
                PartMut::Expr(expr) => self.expr(expr),
                PartMut::Subquery(subquery) => self.select(subquery),
            });
        };
        match self.resolve(table) {
            Resolution::Source(canonical) => {
                if table != canonical {
                    *table = canonical.to_owned();
                }
            }
            Resolution::Row => {
                if let Some(values) = self.values {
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
