//! CTEs that a query reads once, moved to the place where it reads them. There they can merge
//! into the query.

use std::collections::VecDeque;

use crate::parser::*;

pub(super) fn inline_ctes(query: &mut SelectQuery) {
    let bodies = query.ctes.iter().map(|cte| &cte.body);
    // What a statement changes depends on the order in which its parts run.
    let changes_rows = bodies
        .chain([&query.body])
        .any(|body| !matches!(body, QueryBody::Select(_) | QueryBody::Compound(_)));
    if query.recursive || changes_rows {
        return;
    }
    let mut kept = Vec::new();
    let mut later = VecDeque::from(std::mem::take(&mut query.ctes));
    while let Some(cte) = later.pop_front() {
        match only_place(&cte, later.make_contiguous(), &mut query.body) {
            Some(place) => place.read(cte),
            None => kept.push(cte),
        }
    }
    query.ctes = kept;
}

/// The place that reads `cte`, unless there are others, it is read more than once, or the names
/// in the CTE mean something else there. `later` are the CTEs that can read this one.
fn only_place<'q>(
    cte: &CteDefinition,
    later: &'q mut [CteDefinition],
    body: &'q mut QueryBody,
) -> Option<Place<'q>> {
    let is_later = |name: &str| {
        let mut later = later.iter();
        later.any(|cte| cte.name.eq_ignore_ascii_case(name))
    };
    if !can_alias_columns(cte) || reads(&cte.body, is_later) > 0 {
        return None;
    }
    let bodies = later.iter().map(|cte| &cte.body).chain([&*body]);
    let is_cte = |name: &str| name.eq_ignore_ascii_case(&cte.name);
    let count: usize = bodies.map(|body| reads(body, is_cte)).sum();
    if count != 1 {
        return None;
    }
    let mut bodies = later.iter_mut().map(|cte| &mut cte.body).chain([body]);
    bodies.find_map(|body| find_place(body, &cte.name))
}

/// Whether the names that a CTE gives its columns, if any, can become aliases in its query.
fn can_alias_columns(cte: &CteDefinition) -> bool {
    if cte.column_aliases.is_empty() {
        return true;
    }
    let QueryBody::Select(select) = &cte.body else {
        return false;
    };
    // These clauses can name an output column.
    let names_no_output =
        select.group_by.is_empty() && select.having.is_none() && select.order_by.is_empty();
    let is_expr = |column: &SelectColumn| matches!(column, SelectColumn::Expr { .. });
    names_no_output
        && select.columns.len() == cte.column_aliases.len()
        && select.columns.iter().all(is_expr)
}

/// How often `body` reads a relation whose name passes `test`, wherever it reads it.
fn reads(body: &QueryBody, test: impl Fn(&str) -> bool) -> usize {
    let mut count = 0;
    walk_body(body, &mut |node| {
        if let Node::Select(select) = node {
            count += select.relations().filter(|name| test(name)).count();
        }
    });
    count
}

/// An item of a FROM clause.
struct Place<'q> {
    name: &'q mut String,
    alias: &'q mut Option<String>,
    derived: &'q mut Option<Box<DerivedTable>>,
}

impl Place<'_> {
    /// Makes the item, which reads `cte` by its name, a derived table with the query of the CTE.
    fn read(self, mut cte: CteDefinition) {
        if let QueryBody::Select(select) = &mut cte.body {
            for (column, name) in select.columns.iter_mut().zip(cte.column_aliases) {
                if let SelectColumn::Expr { alias, .. } = column {
                    *alias = Some(name);
                }
            }
        }
        if let Some(alias) = self.alias.take() {
            *self.name = alias;
        }
        let query = SelectQuery {
            ctes: Vec::new(),
            recursive: false,
            body: cte.body,
        };
        *self.derived = Some(Box::new(DerivedTable {
            query: Box::new(query),
            lateral: false,
            alias: self.name.clone(),
        }));
    }
}

/// The first item of the FROM clauses in `body` that reads `name` and is read once.
fn find_place<'q>(body: &'q mut QueryBody, name: &str) -> Option<Place<'q>> {
    match body {
        QueryBody::Select(select) => {
            // A function that is called is no relation, even one with the name of the CTE.
            let is_call = select.from_args.is_some() || select.from_json_table.is_some();
            let first = (!is_call).then_some(Place {
                name: &mut select.from,
                alias: &mut select.from_alias,
                derived: &mut select.from_subquery,
            });
            let joins = select.joins.iter_mut();
            let joined = joins
                .filter(|join| join.table.args.is_none())
                .map(|join| Place {
                    name: &mut join.table.name,
                    alias: &mut join.table.alias,
                    derived: &mut join.subquery,
                });
            let mut places = first.into_iter().chain(joined);
            places.find_map(|place| match place.derived {
                None => place.name.eq_ignore_ascii_case(name).then_some(place),
                // A LATERAL query runs once for each row, and CTEs of its own can hide names.
                Some(derived) if derived.lateral || !derived.query.ctes.is_empty() => None,
                Some(derived) => find_place(&mut derived.query.body, name),
            })
        }
        QueryBody::Compound(compound) => {
            find_place(&mut compound.left, name).or_else(|| find_place(&mut compound.right, name))
        }
        QueryBody::Insert(_) | QueryBody::Update(_) | QueryBody::Delete(_) => None,
    }
}
