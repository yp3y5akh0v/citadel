//! Walks over expressions and over the statements that hold them.

use std::convert::Infallible;

use super::*;

/// What an expression holds directly: an expression or a subquery.
pub(crate) enum Part<'a> {
    Expr(&'a Expr),
    Subquery(&'a SelectStmt),
}

pub(crate) enum PartMut<'a> {
    Expr(&'a mut Expr),
    Subquery(&'a mut SelectStmt),
}

/// Calls `$visit` with each part of an expression, in the order they are written. This is the
/// one list of what every kind of expression holds, for shared and for mutable access.
macro_rules! try_for_each_part {
    ($expr:expr, $visit:ident, $part:ident, $iter:ident, $as_deref:ident, $offset:ident $(, $mutable:tt)?) => {
        match $expr {
            Expr::BinaryOp { left, right, .. } | Expr::IsDistinctFrom { left, right, .. } => {
                $visit($part::Expr(left))?;
                $visit($part::Expr(right))
            }
            Expr::UnaryOp { expr, .. }
            | Expr::IsNull(expr)
            | Expr::IsNotNull(expr)
            | Expr::Cast { expr, .. }
            | Expr::Collate { expr, .. }
            | Expr::InSet { expr, .. } => $visit($part::Expr(expr)),
            Expr::Function { args, filter, .. } => args
                .$iter()
                .chain(filter.$as_deref())
                .try_for_each(|expr| $visit($part::Expr(expr))),
            Expr::Coalesce(exprs) | Expr::ArrayLiteral(exprs) => exprs
                .$iter()
                .try_for_each(|expr| $visit($part::Expr(expr))),
            Expr::InList { expr, list, .. } => {
                $visit($part::Expr(expr))?;
                list.$iter()
                    .try_for_each(|expr| $visit($part::Expr(expr)))
            }
            Expr::InSubquery { expr, subquery, .. } => {
                $visit($part::Expr(expr))?;
                $visit($part::Subquery(subquery))
            }
            Expr::Exists { subquery, .. } | Expr::ScalarSubquery(subquery) => {
                $visit($part::Subquery(subquery))
            }
            Expr::Quantified { left, right, .. } => {
                $visit($part::Expr(left))?;
                match right {
                    QuantifiedRhs::Subquery(subquery) => $visit($part::Subquery(subquery)),
                    QuantifiedRhs::Array(array) => $visit($part::Expr(array)),
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => [expr, low, high]
                .into_iter()
                .try_for_each(|expr| $visit($part::Expr(expr))),
            Expr::Like {
                expr,
                pattern,
                escape,
                ..
            } => [expr, pattern]
                .into_iter()
                .chain(escape)
                .try_for_each(|expr| $visit($part::Expr(expr))),
            Expr::Case {
                operand,
                conditions,
                else_result,
            } => operand
                .$as_deref()
                .into_iter()
                .chain(
                    conditions
                        .$iter()
                        .flat_map(|(condition, result)| [condition, result]),
                )
                .chain(else_result.$as_deref())
                .try_for_each(|expr| $visit($part::Expr(expr))),
            Expr::WindowFunction { args, spec, .. } => {
                let bounds = spec
                    .frame
                    .$iter()
                    .flat_map(|frame| [&$($mutable)? frame.start, &$($mutable)? frame.end]);
                args.$iter()
                    .chain(spec.partition_by.$iter())
                    .chain(spec.order_by.$iter().map(|item| &$($mutable)? item.expr))
                    .chain(bounds.filter_map(WindowFrameBound::$offset))
                    .try_for_each(|expr| $visit($part::Expr(expr)))
            }
            Expr::Literal(_)
            | Expr::BoundColumn { .. }
            | Expr::InputRef { .. }
            | Expr::Column(_)
            | Expr::QualifiedColumn { .. }
            | Expr::CountStar
            | Expr::Parameter(_)
            | Expr::TypedNullRecord(_) => Ok(()),
        }
    };
}

/// The final identifier of a column reference in a single-table expression.
pub(crate) fn resolve_column_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Column(name) | Expr::QualifiedColumn { column: name, .. } => Some(name),
        _ => None,
    }
}

impl Expr {
    pub(crate) fn references_column(&self, name: &str) -> bool {
        self.any(&mut |part| {
            resolve_column_name(part).is_some_and(|column| column.eq_ignore_ascii_case(name))
        })
    }

    /// The subquery this expression holds directly.
    pub(crate) fn subquery(&self) -> Option<&SelectStmt> {
        match self {
            Expr::InSubquery { subquery, .. }
            | Expr::Exists { subquery, .. }
            | Expr::ScalarSubquery(subquery)
            | Expr::Quantified {
                right: QuantifiedRhs::Subquery(subquery),
                ..
            } => Some(subquery),
            _ => None,
        }
    }

    /// Calls `visit` on each part this expression holds directly, in the order they are
    /// written, and stops at the first error.
    pub(crate) fn try_for_each_part<'e, E>(
        &'e self,
        visit: &mut impl FnMut(Part<'e>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        try_for_each_part!(self, visit, Part, iter, as_deref, offset)
    }

    /// `try_for_each_part` for a visit that changes the parts.
    pub(crate) fn try_for_each_part_mut<E>(
        &mut self,
        visit: &mut impl FnMut(PartMut<'_>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        try_for_each_part!(
            self,
            visit,
            PartMut,
            iter_mut,
            as_deref_mut,
            offset_mut,
            mut
        )
    }

    /// Whether `test` holds for each part this expression holds directly.
    pub(crate) fn all_parts<'e>(&'e self, mut test: impl FnMut(Part<'e>) -> bool) -> bool {
        self.try_for_each_part(&mut |part| if test(part) { Ok(()) } else { Err(()) })
            .is_ok()
    }

    /// Whether `test` holds for this expression or for one inside it. Subqueries are left out.
    pub(crate) fn any<'e>(&'e self, test: &mut impl FnMut(&'e Expr) -> bool) -> bool {
        test(self)
            || !self.all_parts(|part| match part {
                Part::Expr(part) => !part.any(test),
                Part::Subquery(_) => true,
            })
    }

    /// Calls `visit` on this expression and then on those inside it. Subqueries are left out.
    pub(crate) fn for_each<'e>(&'e self, visit: &mut impl FnMut(&'e Expr)) {
        self.any(&mut |expr| {
            visit(expr);
            false
        });
    }

    /// Puts what `replacement` gives for this expression in its place. Where it gives nothing,
    /// the expressions inside are tried. Subqueries are left as they are.
    pub(crate) fn try_replace<E>(
        &mut self,
        replacement: &mut impl FnMut(&Expr) -> std::result::Result<Option<Expr>, E>,
    ) -> std::result::Result<(), E> {
        if let Some(expr) = replacement(self)? {
            *self = expr;
            return Ok(());
        }
        self.try_for_each_part_mut(&mut |part| match part {
            PartMut::Expr(part) => part.try_replace(replacement),
            PartMut::Subquery(_) => Ok(()),
        })
    }

    /// `try_replace` with a replacement that cannot fail.
    pub(crate) fn replace(&mut self, replacement: &mut impl FnMut(&Expr) -> Option<Expr>) {
        let Ok(()) = self.try_replace(&mut |expr| Ok::<_, Infallible>(replacement(expr)));
    }
}

impl WindowFrameBound {
    /// The offset of `n PRECEDING` or `n FOLLOWING`; the other bounds have none.
    pub(crate) fn offset(&self) -> Option<&Expr> {
        match self {
            Self::Preceding(offset) | Self::Following(offset) => Some(offset),
            Self::UnboundedPreceding | Self::CurrentRow | Self::UnboundedFollowing => None,
        }
    }

    fn offset_mut(&mut self) -> Option<&mut Expr> {
        match self {
            Self::Preceding(offset) | Self::Following(offset) => Some(offset),
            Self::UnboundedPreceding | Self::CurrentRow | Self::UnboundedFollowing => None,
        }
    }
}

impl SelectStmt {
    /// The expressions of the query itself, without those of its sources.
    pub(crate) fn exprs(&self) -> impl Iterator<Item = &Expr> {
        let columns = self.columns.iter().filter_map(|column| match column {
            SelectColumn::Expr { expr, .. } => Some(expr),
            SelectColumn::AllColumns | SelectColumn::AllFromOld | SelectColumn::AllFromNew => None,
        });
        columns
            .chain(self.joins.iter().filter_map(|join| join.on_clause.as_ref()))
            .chain(&self.where_clause)
            .chain(&self.group_by)
            .chain(&self.having)
            .chain(self.order_by.iter().map(|item| &item.expr))
            .chain(&self.limit)
            .chain(&self.offset)
    }

    /// The expressions of the query itself besides its select list.
    pub(crate) fn clauses_mut(&mut self) -> impl Iterator<Item = &mut Expr> {
        let joins = self.joins.iter_mut();
        joins
            .filter_map(|join| join.on_clause.as_mut())
            .chain(&mut self.where_clause)
            .chain(&mut self.group_by)
            .chain(&mut self.having)
            .chain(self.order_by.iter_mut().map(|item| &mut item.expr))
            .chain(&mut self.limit)
            .chain(&mut self.offset)
    }
}

impl CompoundSelect {
    /// The expressions of the query itself, without those of its arms.
    pub(crate) fn exprs(&self) -> impl Iterator<Item = &Expr> {
        let order_by = self.order_by.iter().map(|item| &item.expr);
        order_by.chain(&self.limit).chain(&self.offset)
    }
}

/// What a walk through a statement comes by.
pub(crate) enum Node<'a> {
    Expr(&'a Expr),
    Select(&'a SelectStmt),
}

/// Calls `visitor` on `expr` and then on the expressions inside it, those of subqueries too.
pub(crate) fn visit_expr(expr: &Expr, visitor: &mut impl FnMut(&Expr)) {
    walk_expr(expr, &mut only_exprs(visitor));
}

/// `visit_expr` for every expression of a statement.
pub(super) fn visit_statement(stmt: &Statement, visitor: &mut impl FnMut(&Expr)) {
    walk_statement(stmt, &mut only_exprs(visitor));
}

fn only_exprs<'v>(visitor: &'v mut impl FnMut(&Expr)) -> impl FnMut(Node<'_>) + 'v {
    move |node| {
        if let Node::Expr(expr) = node {
            visitor(expr);
        }
    }
}

fn walk_expr(expr: &Expr, visitor: &mut impl FnMut(Node<'_>)) {
    visitor(Node::Expr(expr));
    let Ok(()) = expr.try_for_each_part(&mut |part| {
        match part {
            Part::Expr(part) => walk_expr(part, visitor),
            Part::Subquery(subquery) => walk_select(subquery, visitor),
        }
        Ok::<(), Infallible>(())
    });
}

fn walk_statement(stmt: &Statement, visitor: &mut impl FnMut(Node<'_>)) {
    match stmt {
        Statement::Select(query) => walk_query(query, visitor),
        Statement::Insert(insert) => walk_insert(insert, visitor),
        Statement::Update(update) => walk_update(update, visitor),
        Statement::Delete(delete) => walk_delete(delete, visitor),
        Statement::Explain { inner, .. } => walk_statement(inner, visitor),
        _ => {}
    }
}

fn walk_insert(insert: &InsertStmt, visitor: &mut impl FnMut(Node<'_>)) {
    walk_returning(&insert.returning, visitor);
    match &insert.source {
        InsertSource::Values(rows) => {
            for expr in rows.iter().flatten() {
                walk_expr(expr, visitor);
            }
        }
        InsertSource::Select(query) => walk_query(query, visitor),
    }
    if let Some(OnConflictClause {
        action:
            OnConflictAction::DoUpdate {
                assignments,
                where_clause,
            },
        ..
    }) = &insert.on_conflict
    {
        let assigned = assignments.iter().map(|(_, expr)| expr);
        for expr in assigned.chain(where_clause) {
            walk_expr(expr, visitor);
        }
    }
}

fn walk_update(update: &UpdateStmt, visitor: &mut impl FnMut(Node<'_>)) {
    walk_returning(&update.returning, visitor);
    let assigned = update.assignments.iter().map(|(_, expr)| expr);
    for expr in assigned.chain(&update.where_clause) {
        walk_expr(expr, visitor);
    }
}

fn walk_delete(delete: &DeleteStmt, visitor: &mut impl FnMut(Node<'_>)) {
    walk_returning(&delete.returning, visitor);
    if let Some(predicate) = &delete.where_clause {
        walk_expr(predicate, visitor);
    }
}

fn walk_returning(columns: &Option<Vec<SelectColumn>>, visitor: &mut impl FnMut(Node<'_>)) {
    for column in columns.iter().flatten() {
        if let SelectColumn::Expr { expr, .. } = column {
            walk_expr(expr, visitor);
        }
    }
}

fn walk_query(query: &SelectQuery, visitor: &mut impl FnMut(Node<'_>)) {
    for cte in &query.ctes {
        walk_body(&cte.body, visitor);
    }
    walk_body(&query.body, visitor);
}

pub(crate) fn walk_body(body: &QueryBody, visitor: &mut impl FnMut(Node<'_>)) {
    match body {
        QueryBody::Select(select) => walk_select(select, visitor),
        QueryBody::Compound(compound) => {
            walk_body(&compound.left, visitor);
            walk_body(&compound.right, visitor);
            for expr in compound.exprs() {
                walk_expr(expr, visitor);
            }
        }
        QueryBody::Insert(insert) => walk_insert(insert, visitor),
        QueryBody::Update(update) => walk_update(update, visitor),
        QueryBody::Delete(delete) => walk_delete(delete, visitor),
    }
}

fn walk_select(select: &SelectStmt, visitor: &mut impl FnMut(Node<'_>)) {
    visitor(Node::Select(select));
    let joins = select.joins.iter();
    let joined = joins.clone().filter_map(|join| join.subquery.as_ref());
    for derived in select.from_subquery.iter().chain(joined) {
        walk_query(&derived.query, visitor);
    }
    let joined = joins.filter_map(|join| join.table.args.as_ref());
    let args = select.from_args.iter().chain(joined).flatten();
    let json_table = select.from_json_table.iter().map(|table| &table.source);
    for expr in args.chain(json_table).chain(select.exprs()) {
        walk_expr(expr, visitor);
    }
}

#[cfg(test)]
#[path = "walk_tests.rs"]
mod tests;
