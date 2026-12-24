//! A query over one table needs no qualifiers: `v.amount` in `FROM t v` is the column `amount`
//! of `t`. The plain name is what the ways to run a statement look for.

use super::*;

/// Drops the qualifiers where a statement reads one table and no row of a query around it.
/// `has_column` tells whether a table has a column.
pub(crate) fn drop_qualifiers(stmt: &mut Statement, has_column: &dyn Fn(&str, &str) -> bool) {
    PlainNames {
        has_column,
        ctes: Vec::new(),
    }
    .statement(stmt);
}

struct PlainNames<'a> {
    has_column: &'a dyn Fn(&str, &str) -> bool,
    /// The CTEs, which can stand in the place of a table of their name.
    ctes: Vec<String>,
}

impl PlainNames<'_> {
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
        let names = query.ctes.iter().map(|cte| cte.name.to_ascii_lowercase());
        self.ctes.extend(names);
        for cte in &mut query.ctes {
            self.body(&mut cte.body);
        }
        self.body(&mut query.body);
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
        let joined = select.joins.iter_mut().flat_map(|join| &mut join.subquery);
        for derived in select.from_subquery.iter_mut().chain(joined) {
            if !derived.lateral {
                self.query(&mut derived.query);
            }
        }
        let table = select.from.to_ascii_lowercase();
        let reads_one_table = select.joins.is_empty()
            && select.from_subquery.is_none()
            && select.from_args.is_none()
            && select.from_json_table.is_none()
            && !self.ctes.contains(&table);
        if !reads_one_table {
            return;
        }
        let name = select.source_name().to_owned();
        for column in &mut select.columns {
            column.rewrite(|expr| self.expr(expr, &name, &table));
        }
        let order_by = select.order_by.iter_mut().map(|item| &mut item.expr);
        for expr in order_by
            .chain(&mut select.where_clause)
            .chain(&mut select.group_by)
            .chain(&mut select.having)
        {
            self.expr(expr, &name, &table);
        }
    }

    fn insert(&mut self, insert: &mut InsertStmt) {
        if let InsertSource::Select(query) = &mut insert.source {
            self.query(query);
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
        self.change(
            &update.table,
            &mut update.assignments,
            &mut update.where_clause,
        );
    }

    fn delete(&mut self, delete: &mut DeleteStmt) {
        self.change(&delete.table, &mut [], &mut delete.where_clause);
    }

    /// A plain name in a change of a table's rows is a column of the row that is changed.
    fn change(
        &self,
        table: &str,
        assignments: &mut [(String, Expr)],
        condition: &mut Option<Expr>,
    ) {
        let assigned = assignments.iter_mut().map(|(_, expr)| expr);
        for expr in assigned.chain(condition) {
            self.expr(expr, table, table);
        }
    }

    /// Drops the qualifier `name` from the columns that `table` has. A subquery keeps it, since
    /// its own source can have a column of the plain name.
    fn expr(&self, expr: &mut Expr, name: &str, table: &str) {
        expr.replace(&mut |expr| match expr {
            Expr::QualifiedColumn {
                table: qualifier,
                column,
            } if qualifier.eq_ignore_ascii_case(name) && (self.has_column)(table, column) => {
                Some(Expr::Column(column.clone()))
            }
            _ => None,
        });
    }
}

#[cfg(test)]
#[path = "plain_names_tests.rs"]
mod tests;
