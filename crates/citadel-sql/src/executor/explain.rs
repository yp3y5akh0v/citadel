use crate::error::{Result, SqlError};
use crate::parser::*;
use crate::planner::{self, ScanPlan};
use crate::schema::SchemaManager;
use crate::types::*;

use super::aggregate::is_grouped;
use super::dml::stmt_has_subquery;
use super::helpers::*;
use super::join::{
    build_joined_columns, compute_equi_join_meta, extend_joined_columns, from_table_filter,
    join_tables, key_fetch_is_cheaper, key_fetch_pair, validate_join_sources,
};
use super::scan::{page_is_covered, predicate_scan, IndexEntries, ReadOrder};
use super::select::{choose_strategy, select_would_cover, table_function_args, Strategy};
use super::triggers::FireEvent;
use super::view::{rows_to_change, ViewScope};
use super::virtual_table;
use super::window::has_any_window_function;

/// How EXPLAIN learns a table's size. `Ok(None)` for a table with no catalog
/// descriptor to read. The result stays fallible so cancellation cannot be
/// mistaken for an unknown estimate.
pub(super) type RowCountFn<'a> = &'a mut dyn FnMut(&str) -> Result<Option<u64>>;

/// What an ANALYZE run observed. Flat rather than a tree mirroring the plan: a
/// fused strategy does the scan, filter, sort and limit in one pass, so there is
/// one duration to report and per-line times would be fabrication.
#[derive(Debug, Default, Clone)]
pub(super) struct Measured {
    pub elapsed: std::time::Duration,
    /// Rows the result actually returned.
    pub emitted: u64,
    /// Rows read from storage, when the strategy counts them. `None` when the
    /// lane that ran keeps no such counter, which is stated rather than guessed.
    pub scanned: Option<u64>,
}

impl Measured {
    /// The one constructor, so `emitted` always comes from the result the
    /// statement produced. `scanned` counts storage entries examined, including
    /// rows a filter discarded - which is why it sits next to `emitted`.
    pub(super) fn observed(
        elapsed: std::time::Duration,
        result: &ExecutionResult,
        scanned: u64,
    ) -> Self {
        let emitted = match result {
            ExecutionResult::Query(qr) => qr.rows.len() as u64,
            ExecutionResult::RowsAffected(n) => *n,
            ExecutionResult::Ok => 0,
        };
        Self {
            elapsed,
            emitted,
            // Zero is ambiguous: an empty counted scan and a lane such as a
            // point lookup that has no scan counter both produce it. Omitting
            // the field is honest; reporting `scanned=0 emitted=1` is not.
            scanned: (scanned > 0).then_some(scanned),
        }
    }

    /// The `(actual time=.. emitted=.. scanned=..)` suffix for a plan line.
    fn suffix(&self) -> String {
        let ms = self.elapsed.as_secs_f64() * 1000.0;
        match self.scanned {
            Some(n) => format!(
                " (actual time={ms:.3}ms scanned={n} emitted={})",
                self.emitted
            ),
            None => format!(" (actual time={ms:.3}ms emitted={})", self.emitted),
        }
    }
}

/// What every explain function needs.
pub(super) struct ExplainCtx<'a> {
    pub schema: &'a SchemaManager,
    pub rows: RowCountFn<'a>,
}

impl ExplainCtx<'_> {
    /// The exact entry count of `table`, or `None` when it has no descriptor.
    fn row_count(&mut self, table: &TableSchema) -> Result<Option<u64>> {
        (self.rows)(&table.name)
    }
}

/// Attach one completed execution's measurements to its already-built plan.
/// Building first both validates the plan before side effects and preserves
/// pre-mutation row counts for ANALYZE of UPDATE or DELETE.
pub(super) fn attach_measurement(result: &mut ExecutionResult, measured: &Measured) {
    let ExecutionResult::Query(query) = result else {
        debug_assert!(false, "EXPLAIN returned a non-query result");
        return;
    };
    let Some(Value::Text(line)) = query.rows.first_mut().and_then(|row| row.first_mut()) else {
        debug_assert!(false, "EXPLAIN returned no root plan line");
        return;
    };
    line.push_str(&measured.suffix());
}

pub(super) fn explain(ctx: &mut ExplainCtx<'_>, stmt: &Statement) -> Result<ExecutionResult> {
    let lines = match stmt {
        Statement::Select(query) => explain_query(ctx, query, &[])?,
        Statement::Insert(insert) => explain_insert(ctx, insert, &[])?,
        Statement::Update(update) => explain_update(ctx, update)?,
        Statement::Delete(delete) => explain_delete(ctx, delete)?,
        Statement::AlterTable(at) => {
            let desc = match &at.op {
                AlterTableOp::AddColumn { column, .. } => {
                    format!("ALTER TABLE {} ADD COLUMN {}", at.table, column.name)
                }
                AlterTableOp::DropColumn { name, .. } => {
                    format!("ALTER TABLE {} DROP COLUMN {}", at.table, name)
                }
                AlterTableOp::RenameColumn {
                    old_name, new_name, ..
                } => {
                    format!(
                        "ALTER TABLE {} RENAME COLUMN {} TO {}",
                        at.table, old_name, new_name
                    )
                }
                AlterTableOp::RenameTable { new_name } => {
                    format!("ALTER TABLE {} RENAME TO {}", at.table, new_name)
                }
                AlterTableOp::DisableTrigger { name } => {
                    format!("ALTER TABLE {} DISABLE TRIGGER {}", at.table, name)
                }
                AlterTableOp::EnableTrigger { name } => {
                    format!("ALTER TABLE {} ENABLE TRIGGER {}", at.table, name)
                }
                AlterTableOp::DisableAllTriggers => {
                    format!("ALTER TABLE {} DISABLE TRIGGER ALL", at.table)
                }
                AlterTableOp::EnableAllTriggers => {
                    format!("ALTER TABLE {} ENABLE TRIGGER ALL", at.table)
                }
            };
            vec![desc]
        }
        Statement::CreateView(cv) => {
            vec![format!("CREATE VIEW {}", cv.name.to_ascii_lowercase())]
        }
        Statement::DropView(dv) => {
            vec![format!("DROP VIEW {}", dv.name.to_ascii_lowercase())]
        }
        Statement::Explain { .. } => {
            return Err(SqlError::Unsupported("EXPLAIN EXPLAIN".into()));
        }
        _ => {
            return Err(SqlError::Unsupported(
                "EXPLAIN for this statement type".into(),
            ));
        }
    };

    let rows = lines
        .into_iter()
        .map(|line| vec![Value::Text(line.into())])
        .collect();
    Ok(ExecutionResult::Query(QueryResult {
        columns: vec!["plan".into()],
        rows,
    }))
}

fn explain_insert(
    ctx: &mut ExplainCtx<'_>,
    insert: &InsertStmt,
    ctes: &[&str],
) -> Result<Vec<String>> {
    // An INSERT that cannot run has no plan.
    relation_to_change(ctx.schema, &insert.table, FireEvent::Insert)?;
    let target = insert.table.to_ascii_lowercase();
    match &insert.source {
        InsertSource::Values(rows) => {
            let mut lines = vec![format!("INSERT INTO {target} ({} rows)", rows.len())];
            explain_subqueries(rows.iter().flatten(), &mut lines);
            Ok(lines)
        }
        InsertSource::Select(query) => {
            let mut lines = vec![format!("INSERT INTO {target} ... SELECT")];
            lines.extend(explain_query(ctx, query, ctes)?);
            Ok(lines)
        }
    }
}

fn explain_update(ctx: &mut ExplainCtx<'_>, update: &UpdateStmt) -> Result<Vec<String>> {
    let event = FireEvent::Update {
        changed_columns: &update.assigned_columns(),
    };
    let mut lines = explain_change(ctx, "UPDATE", &update.table, event, &update.where_clause)?;
    let values = update.assignments.iter().map(|(_, value)| value);
    explain_subqueries(values, &mut lines);
    Ok(lines)
}

fn explain_delete(ctx: &mut ExplainCtx<'_>, delete: &DeleteStmt) -> Result<Vec<String>> {
    explain_change(
        ctx,
        "DELETE FROM",
        &delete.table,
        FireEvent::Delete,
        &delete.where_clause,
    )
}

/// How a statement finds the rows that it changes.
fn explain_change(
    ctx: &mut ExplainCtx<'_>,
    verb: &str,
    target: &str,
    event: FireEvent<'_>,
    where_clause: &Option<Expr>,
) -> Result<Vec<String>> {
    let mut lines = match relation_to_change(ctx.schema, target, event)? {
        Relation::Table(table) => {
            let plan = planner::plan_select(table, where_clause);
            let rows = ctx.row_count(table)?;
            let mut lines = vec![format_scan_line(target, &None, &plan, table, rows)];
            explain_subqueries(where_clause, &mut lines);
            lines
        }
        Relation::View(view) => {
            let query = rows_to_change(ctx.schema, view, where_clause);
            explain_select(ctx, &query, &[])?
        }
    };
    lines[0] = format!("{verb} {}", lines[0]);
    Ok(lines)
}

/// The CTEs that a query defines, then the query. `ctes` are the names of those around it.
fn explain_query(
    ctx: &mut ExplainCtx<'_>,
    query: &SelectQuery,
    ctes: &[&str],
) -> Result<Vec<String>> {
    let own: Vec<&str> = query.ctes.iter().map(|cte| cte.name.as_str()).collect();
    let mut lines = Vec::new();
    for (position, cte) in query.ctes.iter().enumerate() {
        // A CTE sees those before it, and itself only in WITH RECURSIVE.
        let seen = &own[..position + usize::from(query.recursive)];
        lines.push(format!("WITH {} AS", cte.name));
        lines.extend(indented(explain_body(
            ctx,
            &cte.body,
            &[ctes, seen].concat(),
        )?));
    }
    lines.extend(explain_body(ctx, &query.body, &[ctes, &own].concat())?);
    Ok(lines)
}

fn indented(lines: Vec<String>) -> impl Iterator<Item = String> {
    lines.into_iter().map(|line| format!("  {line}"))
}

fn explain_body(ctx: &mut ExplainCtx<'_>, body: &QueryBody, ctes: &[&str]) -> Result<Vec<String>> {
    match body {
        QueryBody::Select(select) => explain_select(ctx, select, ctes),
        QueryBody::Compound(compound) => explain_compound(ctx, compound, ctes),
        QueryBody::Insert(insert) => explain_insert(ctx, insert, ctes),
        QueryBody::Update(update) => explain_update(ctx, update),
        QueryBody::Delete(delete) => explain_delete(ctx, delete),
    }
}

fn explain_compound(
    ctx: &mut ExplainCtx<'_>,
    compound: &CompoundSelect,
    ctes: &[&str],
) -> Result<Vec<String>> {
    let operation = match (&compound.op, compound.all) {
        (SetOp::Union, true) => "UNION ALL",
        (SetOp::Union, false) => "UNION",
        (SetOp::Intersect, true) => "INTERSECT ALL",
        (SetOp::Intersect, false) => "INTERSECT",
        (SetOp::Except, true) => "EXCEPT ALL",
        (SetOp::Except, false) => "EXCEPT",
    };
    let mut lines = vec![operation.to_string()];
    for arm in [&compound.left, &compound.right] {
        lines.extend(indented(explain_body(ctx, arm, ctes)?));
    }
    explain_page(
        &compound.order_by,
        &compound.offset,
        &compound.limit,
        &mut lines,
    );
    Ok(lines)
}

fn explain_select(
    ctx: &mut ExplainCtx<'_>,
    stmt: &SelectStmt,
    ctes: &[&str],
) -> Result<Vec<String>> {
    validate_join_sources(stmt)?;
    let mut lines = match explain_from(ctx, stmt, ctes)? {
        Start::Whole(lines) => return Ok(lines),
        Start::Read(lines) => lines,
    };
    explain_subqueries(stmt.exprs(), &mut lines);
    if !stmt.group_by.is_empty() {
        lines.push("GROUP BY".into());
    } else if is_grouped(stmt) {
        lines.push("AGGREGATE".into());
    }
    if has_any_window_function(stmt) {
        lines.push("WINDOW".into());
    }
    if stmt.distinct {
        lines.push("DISTINCT".into());
    }
    explain_page(&stmt.order_by, &stmt.offset, &stmt.limit, &mut lines);
    Ok(lines)
}

/// The steps that a query ends with.
fn explain_page(
    order_by: &[OrderByItem],
    offset: &Option<Expr>,
    limit: &Option<Expr>,
    lines: &mut Vec<String>,
) {
    if !order_by.is_empty() {
        lines.push("SORT".into());
    }
    for (step, count) in [("OFFSET", offset), ("LIMIT", limit)] {
        if let Some(count) = count {
            lines.push(match eval_const_int(count) {
                Ok(n) => format!("{step} {n}"),
                Err(_) => step.into(),
            });
        }
    }
}

/// How a query begins.
enum Start {
    /// With a plan that does all of it.
    Whole(Vec<String>),
    /// With a read, for the steps that follow.
    Read(Vec<String>),
}

fn explain_from(ctx: &mut ExplainCtx<'_>, stmt: &SelectStmt, ctes: &[&str]) -> Result<Start> {
    if !stmt.joins.is_empty() {
        return explain_join(ctx, stmt, ctes).map(Start::Read);
    }
    let mut lines = if stmt.from.is_empty() {
        vec!["CONSTANT ROW".into()]
    } else {
        let item = FromItem::first(ctx.schema, stmt, ctes)?;
        if let Source::Table(table) = item.source {
            return explain_table(ctx, stmt, table);
        }
        explain_item(ctx, &item, ctes)?
    };
    lines.extend(stmt.where_clause.as_ref().map(|_| "FILTER".into()));
    Ok(Start::Read(lines))
}

struct FromItem<'a> {
    name: &'a str,
    alias: &'a Option<String>,
    source: Source<'a>,
}

/// What an item of FROM reads.
enum Source<'a> {
    Table(&'a TableSchema),
    View(&'a ViewDef),
    Derived(&'a DerivedTable),
    /// Rows without a plan of their own, by what gives them.
    Rows(&'static str),
}

impl<'a> FromItem<'a> {
    fn first(schema: &'a SchemaManager, stmt: &'a SelectStmt, ctes: &[&str]) -> Result<Self> {
        let source = if let Some(derived) = &stmt.from_subquery {
            Source::Derived(derived)
        } else if table_function_args(stmt)?.is_some() {
            Source::Rows("FUNCTION")
        } else if stmt.from_json_table.is_some() {
            Source::Rows("JSON_TABLE")
        } else {
            Source::named(schema, &stmt.from, ctes)?
        };
        Ok(Self {
            name: &stmt.from,
            alias: &stmt.from_alias,
            source,
        })
    }

    fn joined(schema: &'a SchemaManager, join: &'a JoinClause, ctes: &[&str]) -> Result<Self> {
        let source = match &join.subquery {
            Some(derived) => Source::Derived(derived),
            None => Source::named(schema, &join.table.name, ctes)?,
        };
        Ok(Self {
            name: &join.table.name,
            alias: &join.table.alias,
            source,
        })
    }
}

impl<'a> Source<'a> {
    /// What `name` stands for. A CTE hides a table or view of its name, and these hide a
    /// system table.
    fn named(schema: &'a SchemaManager, name: &str, ctes: &[&str]) -> Result<Self> {
        if ctes.iter().any(|cte| cte.eq_ignore_ascii_case(name)) {
            return Ok(Self::Rows("CTE"));
        }
        if let Some(view) = schema.get_view(name) {
            return Ok(Self::View(view));
        }
        if let Some(table) = schema.get(name) {
            return Ok(Self::Table(table));
        }
        virtual_table(&name.to_ascii_lowercase(), schema)
            .map(|_| Self::Rows("SYSTEM TABLE"))
            .ok_or_else(|| SqlError::TableNotFound(name.to_owned()))
    }
}

/// An item that is read as a whole, then the plan of the query that gives its rows.
fn explain_item(
    ctx: &mut ExplainCtx<'_>,
    item: &FromItem<'_>,
    ctes: &[&str],
) -> Result<Vec<String>> {
    let (kind, inside) = match item.source {
        Source::Table(table) => {
            let rows = ctx.row_count(table)?;
            return Ok(vec![format_read_line(item.name, item.alias, "", rows)]);
        }
        Source::View(view) => {
            let _scope = ViewScope::enter(view)?;
            let query = ctx.schema.view_query(view)?;
            ("VIEW", explain_query(ctx, &query, &[])?)
        }
        // It runs once per row of the items before it, with a plan for each of them.
        Source::Derived(derived) if derived.lateral => ("LATERAL SUBQUERY", Vec::new()),
        Source::Derived(derived) => ("SUBQUERY", explain_query(ctx, &derived.query, ctes)?),
        Source::Rows(kind) => (kind, Vec::new()),
    };
    let mut lines = vec![format!("SCAN {kind} {}", shown_name(item.name, item.alias))];
    lines.extend(indented(inside));
    Ok(lines)
}

fn explain_table(
    ctx: &mut ExplainCtx<'_>,
    stmt: &SelectStmt,
    table: &TableSchema,
) -> Result<Start> {
    let mut lines = Vec::new();
    // The same decision the executor acts on. Without this, a query that
    // runs a fused streaming aggregate was described here as an ordinary
    // scan plus an aggregate step - a plan that never runs.
    let n = ctx.row_count(table)?;
    let strategy = choose_strategy(stmt, table, || Ok(n.unwrap_or_default()))?;
    if let Strategy::TopKScan(topk) = &strategy {
        if let Some(probe) = topk.order_probe(table, || Ok(n.unwrap_or_default()))? {
            lines.push(format!(
                "TRY FIRST {} ENTRIES {}, ELSE",
                probe.entries,
                planner::describe_plan(&probe.plan, table)
            ));
        }
    }
    if let Strategy::StreamAgg(aggregates) = &strategy {
        if let Some(reads) = aggregates.end_reads(table, &stmt.where_clause) {
            lines.extend(reads.iter().map(|read| {
                let row = match read.order {
                    ReadOrder::Forward => "FIRST ROW",
                    ReadOrder::Backward => "LAST ROW",
                };
                let line = format_scan_line(&stmt.from, &stmt.from_alias, &read.plan, table, n);
                format!("{row} of {line}")
            }));
            lines.extend(stmt.limit.as_ref().map(|_| "LIMIT".into()));
            return Ok(Start::Whole(lines));
        }
    }
    let planned;
    let plan = match &strategy {
        Strategy::Scan {
            order: Some(scan), ..
        } => scan.as_ref(),
        Strategy::Scan { limit, .. } => {
            planned = predicate_scan(table, stmt, limit.as_ref());
            &planned
        }
        _ => {
            planned = planner::plan_select(table, &stmt.where_clause);
            &planned
        }
    };
    let mut line = format_scan_line(&stmt.from, &stmt.from_alias, plan, table, n);
    if reads_index_alone(ctx.schema, table, stmt, &strategy, plan) {
        line.push_str(" COVERING");
    }
    // A fused strategy is one node: it does the scan and everything
    // above it in a single pass, so it is reported as one line rather
    // than as a scan with separate steps stacked on top.
    if let Some(label) = strategy.label() {
        lines.push(format!("{label} over {line}"));
        lines.extend(stmt.limit.as_ref().map(|_| "LIMIT".into()));
        return Ok(Start::Whole(lines));
    }
    lines.push(line);
    if stmt.where_clause.is_some() {
        let plan = planner::plan_select_inverted(table, &stmt.where_clause);
        lines.extend(matches!(plan, ScanPlan::SeqScan).then(|| "FILTER".into()));
    }
    Ok(Start::Read(lines))
}

fn explain_join(ctx: &mut ExplainCtx<'_>, stmt: &SelectStmt, ctes: &[&str]) -> Result<Vec<String>> {
    let schema = ctx.schema;
    let joined = stmt.joins.iter();
    let items = std::iter::once(FromItem::first(schema, stmt, ctes))
        .chain(joined.map(|join| FromItem::joined(schema, join, ctes)))
        .collect::<Result<Vec<_>>>()?;
    let is_table = |item: &FromItem<'_>| matches!(item.source, Source::Table(_));
    let mut lines = if items.iter().all(is_table) {
        explain_table_join(ctx, stmt)?
    } else {
        let plans = items.iter().map(|item| explain_item(ctx, item, ctes));
        plans.collect::<Result<Vec<_>>>()?.concat()
    };
    let join_type_str = match stmt.joins.last().map(|j| j.join_type) {
        Some(JoinType::Left) => "LEFT JOIN",
        Some(JoinType::Right) => "RIGHT JOIN",
        Some(JoinType::Cross) => "CROSS JOIN",
        Some(JoinType::FullOuter) => "FULL OUTER JOIN",
        _ => "NESTED LOOP",
    };
    lines.push(join_type_str.into());
    Ok(lines)
}

/// What the executor decides for a join of base tables: the filter it reads the first
/// table through, and the tables a small enough left side fetches by key.
fn explain_table_join(ctx: &mut ExplainCtx<'_>, stmt: &SelectStmt) -> Result<Vec<String>> {
    let tables = join_tables(ctx.schema, stmt)?;
    let (_, from) = tables[0];
    let from_plan = planner::plan_select(from, &from_table_filter(stmt, &tables));
    let n = ctx.row_count(from)?;
    let mut lines = vec![format_scan_line(
        &stmt.from,
        &stmt.from_alias,
        &from_plan,
        from,
        n,
    )];
    // The most rows the left side can hold, for as long as key reads keep that known.
    let mut left_rows = match &from_plan {
        ScanPlan::PkLookup { .. } => Some(1),
        ScanPlan::PkInList { keys, .. } => Some(keys.len()),
        _ => None,
    };
    let mut combined = build_joined_columns(&tables[..1]);
    for (join, table) in stmt.joins.iter().zip(&tables[1..]) {
        let (_, inner) = table;
        let n = ctx.row_count(inner)?;
        let outer_col_count = combined.len();
        extend_joined_columns(&mut combined, table);
        let fetched_by = left_rows.zip(n).and_then(|(left, entries)| {
            let equi = compute_equi_join_meta(join, &combined, outer_col_count);
            key_fetch_pair(join, &equi, inner).filter(|_| key_fetch_is_cheaper(left, entries))
        });
        let desc = match fetched_by {
            Some(pair) => {
                let (key, value) = (&inner.columns[pair.inner], &combined[pair.outer]);
                format!("USING PRIMARY KEY ({} = {})", key.name, value.name)
            }
            None => {
                left_rows = None;
                String::new()
            }
        };
        lines.push(format_read_line(
            &join.table.name,
            &join.table.alias,
            &desc,
            n,
        ));
    }
    Ok(lines)
}

/// Whether `stmt` builds its rows from the entries of an index and reads none of the
/// table's. No statement with a subquery is said to: how it reads is settled only once the
/// subquery is resolved.
fn reads_index_alone(
    schema: &SchemaManager,
    table: &TableSchema,
    stmt: &SelectStmt,
    strategy: &Strategy<'_>,
    plan: &ScanPlan,
) -> bool {
    if stmt_has_subquery(stmt) {
        return false;
    }
    let limit = match strategy {
        Strategy::StreamAgg(agg) if agg.counts_rows() => {
            return IndexEntries::for_count(table, plan, stmt.where_clause.as_ref()).is_some();
        }
        Strategy::Scan { limit, .. } => limit.as_ref(),
        _ => None,
    };
    page_is_covered(table, stmt, limit, plan) || select_would_cover(schema, stmt)
}

/// One line for each subquery in `exprs`. Those inside a subquery are its own.
fn explain_subqueries<'e>(exprs: impl IntoIterator<Item = &'e Expr>, lines: &mut Vec<String>) {
    for expr in exprs {
        expr.for_each(&mut |expr| {
            if expr.subquery().is_some() {
                lines.push("SUBQUERY".into());
            }
        });
    }
}

fn format_scan_line(
    name: &str,
    alias: &Option<String>,
    plan: &ScanPlan,
    table_schema: &TableSchema,
    rows: Option<u64>,
) -> String {
    let desc = planner::describe_plan(plan, table_schema);
    format_read_line(name, alias, &desc, rows)
}

/// A table's line under `desc`, the words for how it is read: none for a full scan.
fn format_read_line(name: &str, alias: &Option<String>, desc: &str, rows: Option<u64>) -> String {
    let table = shown_name(name, alias);

    // The count is the table's exact size from the catalog, never an estimate
    // of what the line returns. On a full scan those are the same number, so it
    // reads as `rows=N`; on a search they are not, so it says what N is instead
    // of implying the search returns that many.
    match (desc.is_empty(), rows) {
        (true, Some(n)) => format!("SCAN TABLE {table} rows={n}"),
        (true, None) => format!("SCAN TABLE {table}"),
        (false, Some(n)) => format!("SEARCH TABLE {table} {desc} of {n} rows"),
        (false, None) => format!("SEARCH TABLE {table} {desc}"),
    }
}

/// An item of FROM by its name and by the alias that the query gives it.
fn shown_name(name: &str, alias: &Option<String>) -> String {
    let name = name.to_ascii_lowercase();
    match alias {
        Some(alias) if !alias.eq_ignore_ascii_case(&name) => {
            format!("{name} AS {}", alias.to_ascii_lowercase())
        }
        _ => name,
    }
}

#[cfg(test)]
#[path = "explain_tests.rs"]
mod tests;
