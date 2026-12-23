use std::borrow::Cow;
use std::collections::BTreeMap;

use crate::error::{Result, SqlError};
use crate::eval::{
    eval_expr_with_resolver, is_truthy, operand_collation, ColumnMap, EvalCtx, InputResolver,
};
use crate::parser::*;
use crate::types::*;

use super::helpers::*;
use super::window::has_window_function;
use super::SelectCtx;

/// Takes the same `(rows, ctx)` shape as `process_select`: it is the other
/// post-scan entry point, over the same columns, statement and token.
pub(super) fn exec_aggregate(rows: &[Vec<Value>], ctx: SelectCtx<'_>) -> Result<ExecutionResult> {
    let SelectCtx {
        columns,
        stmt,
        cancel,
        ..
    } = ctx;
    check_cancel(cancel)?;
    let grouping = Grouping::new(ctx)?;
    let col_map = &grouping.col_map;

    let output_cols = build_output_columns(&stmt.columns, columns);
    let output_map = ColumnMap::new(&output_cols);
    let order_output_positions = stmt
        .order_by
        .iter()
        .map(|item| order_by_output_position(item, &output_map))
        .collect::<Result<Vec<_>>>()?;
    let order_collations: Vec<Collation> = stmt
        .order_by
        .iter()
        .zip(&order_output_positions)
        .map(|(item, output_position)| {
            output_position.map_or_else(
                || expr_collation(&item.expr, col_map),
                |position| output_map.collation_at(position),
            )
        })
        .collect();

    let mut result_rows = Vec::new();
    let mut result_sort_keys = Vec::new();
    grouping.for_each_group(rows, |group| {
        let row = grouping
            .outputs
            .iter()
            .map(|output| group.value(output))
            .collect::<Result<Vec<_>>>()?;
        if !stmt.order_by.is_empty() {
            let mut key = Vec::with_capacity(stmt.order_by.len());
            for (item, output_position) in stmt.order_by.iter().zip(&order_output_positions) {
                key.push(match output_position {
                    Some(position) => row[*position].clone(),
                    None => group.value(&item.expr)?,
                });
            }
            result_sort_keys.push(key);
        }
        result_rows.push(row);
        Ok(())
    })?;

    if stmt.distinct {
        let out_colls = output_collations(&stmt.columns, col_map);
        let mut seen: rustc_hash::FxHashSet<Vec<Value>> = rustc_hash::FxHashSet::default();
        if !stmt.order_by.is_empty() {
            let original_rows = std::mem::take(&mut result_rows);
            let original_keys = std::mem::take(&mut result_sort_keys);
            result_rows.reserve(original_rows.len());
            result_sort_keys.reserve(original_keys.len());
            for (row_idx, (row, key)) in original_rows.into_iter().zip(original_keys).enumerate() {
                check_cancel_at(cancel, row_idx)?;
                if seen.insert(fold_key(&row, &out_colls)) {
                    result_rows.push(row);
                    result_sort_keys.push(key);
                }
            }
            check_cancel(cancel)?;
        } else if cancel.is_none() {
            result_rows.retain(|row| seen.insert(fold_key(row, &out_colls)));
        } else {
            let original = std::mem::take(&mut result_rows);
            result_rows.reserve(original.len());
            for (row_idx, row) in original.into_iter().enumerate() {
                check_cancel_at(cancel, row_idx)?;
                if seen.insert(fold_key(&row, &out_colls)) {
                    result_rows.push(row);
                }
            }
            check_cancel(cancel)?;
        }
    }

    if !stmt.order_by.is_empty() {
        sort_rows_by_keys(
            &mut result_rows,
            &result_sort_keys,
            &stmt.order_by,
            &order_collations,
            cancel,
        )?;
    }

    check_cancel(cancel)?;

    if let Some(ref offset_expr) = stmt.offset {
        let offset = eval_row_count(offset_expr)?;
        if offset < result_rows.len() {
            result_rows = result_rows.split_off(offset);
        } else {
            result_rows.clear();
        }
    }
    if let Some(ref limit_expr) = stmt.limit {
        let limit = eval_row_count(limit_expr)?;
        result_rows.truncate(limit);
    }

    check_cancel(cancel)?;
    Ok(ExecutionResult::Query(QueryResult {
        columns: output_cols.into_iter().map(|column| column.name).collect(),
        rows: result_rows,
    }))
}

/// Whether a query aggregates its rows into groups: it has GROUP BY or
/// HAVING, or its select list or ORDER BY calls an aggregate. Without GROUP
/// BY, all its rows are one group.
pub(super) fn is_grouped(stmt: &SelectStmt) -> bool {
    !stmt.group_by.is_empty()
        || stmt.having.is_some()
        || stmt.columns.iter().any(
            |column| matches!(column, SelectColumn::Expr { expr, .. } if is_aggregate_expr(expr)),
        )
        || stmt
            .order_by
            .iter()
            .any(|item| is_aggregate_expr(&item.expr))
}

/// What a grouped query's window functions run over. They run after GROUP BY
/// and HAVING, so each row is a group HAVING keeps: the group's first row, or
/// NULLs for the one group of an ungrouped query over no rows, followed by the
/// output columns that HAVING reads and by the value of each aggregate call.
pub(super) struct GroupedWindowInput {
    pub(super) row_width: usize,
    pub(super) rows: Vec<Vec<Value>>,
    /// Reads those values from their columns. WHERE, GROUP BY and HAVING are
    /// gone: the rows already reflect them.
    pub(super) stmt: SelectStmt,
}

/// Groups the rows of a grouped query for its window functions.
pub(super) fn group_for_windows(
    rows: &[Vec<Value>],
    ctx: SelectCtx<'_>,
) -> Result<GroupedWindowInput> {
    check_cancel(ctx.cancel)?;
    let grouping = Grouping::new(ctx)?;
    let collation = |expr: &Expr| expr_collation(expr, &grouping.col_map);
    let first_call = ctx.row_width + grouping.read_by_having.len();
    let mut select = ctx.stmt.clone();
    let mut calls = Vec::new();
    for (column, output) in select.columns.iter_mut().zip(&grouping.outputs) {
        if let SelectColumn::Expr { expr, alias } = column {
            let written = std::mem::replace(expr, output.clone().into_owned());
            lift_aggregates(expr, &mut calls, first_call, &collation);
            *alias = written_alias(alias, &written, expr);
        }
    }
    for item in &mut select.order_by {
        lift_aggregates(&mut item.expr, &mut calls, first_call, &collation);
    }
    select.where_clause = None;
    select.group_by.clear();
    select.having = None;

    let mut grouped = Vec::new();
    grouping.for_each_group(rows, |group| {
        let values = calls
            .iter()
            .map(|call| group.value(call))
            .collect::<Result<Vec<_>>>()?;
        let mut row = group.row.into_owned();
        row.extend(values);
        grouped.push(row);
        Ok(())
    })?;
    Ok(GroupedWindowInput {
        row_width: first_call + calls.len(),
        rows: grouped,
        stmt: select,
    })
}

/// How a query groups its rows.
struct Grouping<'a> {
    ctx: SelectCtx<'a>,
    col_map: ColumnMap,
    keys: Vec<&'a Expr>,
    having: Option<Expr>,
    /// The output columns that HAVING reads. They are computed first, once for
    /// each group, and stand behind the columns of the group's row.
    read_by_having: Vec<&'a Expr>,
    /// The select list, which reads those from the row.
    outputs: Vec<Cow<'a, Expr>>,
}

impl<'a> Grouping<'a> {
    fn new(ctx: SelectCtx<'a>) -> Result<Self> {
        let stmt = ctx.stmt;
        let col_map = ColumnMap::new(ctx.columns);
        let keys = resolve_group_by_exprs(&stmt.group_by, &stmt.columns, &col_map)?;
        if keys.iter().any(|key| has_window_function(key)) {
            return Err(SqlError::Unsupported("window functions in GROUP BY".into()));
        }
        let outputs = stmt
            .columns
            .iter()
            .map(|column| match column {
                SelectColumn::Expr { expr, .. } => Ok(Cow::Borrowed(expr)),
                _ => Err(SqlError::Unsupported("SELECT * with GROUP BY".into())),
            })
            .collect::<Result<_>>()?;
        let mut grouping = Self {
            ctx,
            col_map,
            keys,
            having: None,
            read_by_having: Vec::new(),
            outputs,
        };
        if let Some(condition) = &stmt.having {
            let mut condition = condition.clone();
            grouping.read_outputs(&mut condition, false)?;
            grouping.having = Some(condition);
        }
        Ok(grouping)
    }

    /// Follows the names in HAVING that lead to an output column. A subquery
    /// binds the columns of the query around it, never an output column.
    fn read_outputs(&mut self, expr: &mut Expr, in_aggregate: bool) -> Result<()> {
        if let Expr::Column(name) = expr {
            if let Some((position, output)) = self.output_named(name)? {
                // An aggregate computes the output column for each row.
                *expr = if in_aggregate {
                    output.clone()
                } else {
                    self.place_in_row(position, output)
                };
            }
            return Ok(());
        }
        let in_aggregate = in_aggregate || is_aggregate_call(expr);
        expr.try_for_each_part_mut(&mut |part| match part {
            Part::Expr(part) => self.read_outputs(part, in_aggregate),
            Part::Subquery(_) => Ok(()),
        })
    }

    /// The output column of this name, if no column of the query has the name.
    /// A window function has no value yet, since windows run after HAVING.
    fn output_named(&self, name: &str) -> Result<Option<(usize, &'a Expr)>> {
        if !matches!(self.col_map.resolve(name), Err(SqlError::ColumnNotFound(_))) {
            return Ok(None);
        }
        let mut output = None;
        for (position, column) in self.ctx.stmt.columns.iter().enumerate() {
            let SelectColumn::Expr { expr, alias } = column else {
                continue;
            };
            let written = alias.clone().unwrap_or_else(|| expr_display_name(expr));
            if !written.eq_ignore_ascii_case(name) || has_window_function(expr) {
                continue;
            }
            if output.replace((position, expr)).is_some() {
                return Err(SqlError::AmbiguousColumn(name.to_owned()));
            }
        }
        Ok(output)
    }

    /// The place of an output column in the row of a group, for HAVING and for
    /// the select list.
    fn place_in_row(&mut self, position: usize, output: &'a Expr) -> Expr {
        if let Cow::Borrowed(_) = self.outputs[position] {
            self.outputs[position] = Cow::Owned(Expr::InputRef {
                index: self.ctx.row_width + self.read_by_having.len(),
                collation: Some(expr_collation(output, &self.col_map)),
            });
            self.read_by_having.push(output);
        }
        self.outputs[position].clone().into_owned()
    }

    /// Calls `visit` with each group that HAVING keeps, in group key order.
    fn for_each_group(
        &self,
        rows: &[Vec<Value>],
        mut visit: impl FnMut(Group<'_>) -> Result<()>,
    ) -> Result<()> {
        let SelectCtx {
            row_width,
            cancel,
            resolver,
            ..
        } = self.ctx;
        let groups = group_rows(rows, &self.keys, &self.col_map, cancel, resolver)?;
        for (group_idx, rows) in groups.iter().enumerate() {
            check_cancel_at(cancel, group_idx)?;
            let mut group = Group::new(rows, row_width, &self.col_map, cancel, resolver);
            for output in &self.read_by_having {
                let value = group.value(output)?;
                group.row.to_mut().push(value);
            }
            let is_kept = match &self.having {
                Some(condition) => is_truthy(&group.value(condition)?),
                None => true,
            };
            if is_kept {
                visit(group)?;
            }
        }
        Ok(())
    }
}

fn is_aggregate_call(expr: &Expr) -> bool {
    match expr {
        Expr::CountStar => true,
        Expr::Function { name, args, .. } => is_aggregate_function(name, args.len()),
        _ => false,
    }
}

/// Replaces each aggregate call in `expr`, including those a window function
/// reads, with the column holding its value, and appends the call to `calls`.
/// A subquery's calls aggregate the subquery's rows and stay.
fn lift_aggregates(
    expr: &mut Expr,
    calls: &mut Vec<Expr>,
    first: usize,
    collation: &impl Fn(&Expr) -> Collation,
) {
    if is_aggregate_call(expr) {
        let column = Expr::InputRef {
            index: first + calls.len(),
            collation: Some(collation(expr)),
        };
        calls.push(std::mem::replace(expr, column));
        return;
    }
    let mut lift = |expr: &mut Expr| lift_aggregates(expr, calls, first, collation);
    match expr {
        Expr::Function { args, .. } | Expr::Coalesce(args) | Expr::ArrayLiteral(args) => {
            args.iter_mut().for_each(&mut lift);
        }
        Expr::WindowFunction { args, spec, .. } => {
            args.iter_mut().for_each(&mut lift);
            spec.partition_by.iter_mut().for_each(&mut lift);
            spec.order_by
                .iter_mut()
                .for_each(|item| lift(&mut item.expr));
        }
        Expr::BinaryOp { left, right, .. } | Expr::IsDistinctFrom { left, right, .. } => {
            lift(left);
            lift(right);
        }
        Expr::UnaryOp { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::InSet { expr, .. }
        | Expr::InSubquery { expr, .. } => lift(expr),
        Expr::InList { expr, list, .. } => {
            lift(expr);
            list.iter_mut().for_each(&mut lift);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            lift(expr);
            lift(low);
            lift(high);
        }
        Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            lift(expr);
            lift(pattern);
            if let Some(escape) = escape {
                lift(escape);
            }
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
        } => {
            if let Some(operand) = operand {
                lift(operand);
            }
            for (condition, result) in conditions {
                lift(condition);
                lift(result);
            }
            if let Some(else_result) = else_result {
                lift(else_result);
            }
        }
        Expr::Quantified { left, right, .. } => {
            lift(left);
            if let QuantifiedRhs::Array(array) = right {
                lift(array);
            }
        }
        Expr::CountStar
        | Expr::Exists { .. }
        | Expr::ScalarSubquery(_)
        | Expr::Literal(_)
        | Expr::InputRef { .. }
        | Expr::BoundColumn { .. }
        | Expr::Column(_)
        | Expr::QualifiedColumn { .. }
        | Expr::Parameter(_)
        | Expr::TypedNullRecord(_) => {}
    }
}

/// Each group's rows, in group key order. Without GROUP BY every row is in
/// one group, which exists even when there are no rows.
fn group_rows<'r>(
    rows: &'r [Vec<Value>],
    group_exprs: &[&Expr],
    col_map: &ColumnMap,
    cancel: Option<&citadel::CancelToken>,
    resolver: Option<&dyn InputResolver>,
) -> Result<Vec<Vec<&'r Vec<Value>>>> {
    if group_exprs.is_empty() {
        if cancel.is_none() {
            return Ok(vec![rows.iter().collect()]);
        }
        let mut group = Vec::with_capacity(rows.len());
        for (row_idx, row) in rows.iter().enumerate() {
            check_cancel_at(cancel, row_idx)?;
            group.push(row);
        }
        check_cancel(cancel)?;
        return Ok(vec![group]);
    }
    // Keyed, so a column whose collation calls two spellings equal groups them, as
    // do intervals of one length. The key decides equality by comparing, not by an
    // operator, so both have to be baked into it.
    let group_colls: Vec<Collation> = group_exprs
        .iter()
        .map(|expr| expr_collation(expr, col_map))
        .collect();
    let mut groups: BTreeMap<Vec<Value>, Vec<&Vec<Value>>> = BTreeMap::new();
    for (row_idx, row) in rows.iter().enumerate() {
        check_cancel_at(cancel, row_idx)?;
        let ctx = EvalCtx::new(col_map, row).with_cancel(cancel);
        let group_key: Vec<Value> = group_exprs
            .iter()
            .zip(&group_colls)
            .map(|(expr, coll)| {
                eval_expr_with_resolver(expr, &ctx, resolver).map(|v| coll.group_key(v))
            })
            .collect::<Result<_>>()?;
        groups.entry(group_key).or_default().push(row);
    }
    Ok(groups.into_values().collect())
}

/// Resolves GROUP BY ordinals (1-based) and output aliases to their expressions.
fn resolve_group_by_exprs<'a>(
    group_by: &'a [Expr],
    select_cols: &'a [SelectColumn],
    col_map: &ColumnMap,
) -> Result<Vec<&'a Expr>> {
    group_by
        .iter()
        .map(|expr| match expr {
            Expr::Literal(Value::Integer(n)) => {
                let idx = usize::try_from(*n)
                    .ok()
                    .and_then(|n| n.checked_sub(1))
                    .filter(|&i| i < select_cols.len())
                    .ok_or_else(|| {
                        SqlError::InvalidValue(format!("GROUP BY position {n} out of range"))
                    })?;
                match &select_cols[idx] {
                    SelectColumn::Expr { expr, .. } => Ok(expr),
                    _ => Err(SqlError::Unsupported(
                        "GROUP BY position references SELECT *".into(),
                    )),
                }
            }
            // Bare identifier: a base column wins (PG precedence); an alias serves only when
            // no base column has the name, never to settle one that two of them share.
            Expr::Column(name)
                if matches!(col_map.resolve(name), Err(SqlError::ColumnNotFound(_))) =>
            {
                let aliased = select_cols.iter().find_map(|sc| match sc {
                    SelectColumn::Expr {
                        expr,
                        alias: Some(a),
                    } if a.eq_ignore_ascii_case(name) => Some(expr),
                    _ => None,
                });
                Ok(aliased.unwrap_or(expr))
            }
            _ => Ok(expr),
        })
        .collect()
}

#[cfg(test)]
pub(super) fn eval_aggregate_expr(
    expr: &Expr,
    col_map: &ColumnMap,
    group_rows: &[&Vec<Value>],
    cancel: Option<&citadel::CancelToken>,
) -> Result<Value> {
    Group::new(group_rows, col_map.len(), col_map, cancel, None).value(expr)
}

fn first_non_null_is_interval(
    values: &[Value],
    cancel: Option<&citadel::CancelToken>,
) -> Result<bool> {
    for (value_idx, value) in values.iter().enumerate() {
        check_cancel_at(cancel, value_idx)?;
        if !value.is_null() {
            return Ok(matches!(value, Value::Interval { .. }));
        }
    }
    Ok(false)
}

/// A group of rows, and what computing an expression over it takes.
struct Group<'a> {
    rows: &'a [&'a Vec<Value>],
    /// The row that is read outside aggregates: the first one, or NULLs if the
    /// group has none.
    row: Cow<'a, [Value]>,
    col_map: &'a ColumnMap,
    cancel: Option<&'a citadel::CancelToken>,
    resolver: Option<&'a dyn InputResolver>,
}

impl<'a> Group<'a> {
    fn new(
        rows: &'a [&'a Vec<Value>],
        row_width: usize,
        col_map: &'a ColumnMap,
        cancel: Option<&'a citadel::CancelToken>,
        resolver: Option<&'a dyn InputResolver>,
    ) -> Self {
        let row = match rows.first() {
            Some(row) => Cow::Borrowed(row.as_slice()),
            None => Cow::Owned(vec![Value::Null; row_width]),
        };
        Self {
            rows,
            row,
            col_map,
            cancel,
            resolver,
        }
    }

    /// The group's value of `expr`. Each aggregate call reduces the group's rows,
    /// and the expression around the calls reads the group's row, so columns keep
    /// their collations and every expression form evaluates as it does per row.
    fn value(&self, expr: &Expr) -> Result<Value> {
        check_cancel(self.cancel)?;
        if let Some(value) = self.aggregate(expr)? {
            return Ok(value);
        }
        let mut expr = Cow::Borrowed(expr);
        if is_aggregate_expr(&expr) {
            self.reduce(expr.to_mut())?;
        }
        eval_expr_with_resolver(
            &expr,
            &EvalCtx::new(self.col_map, &self.row).with_cancel(self.cancel),
            self.resolver,
        )
    }

    /// Puts its value in the place of each aggregate call. A subquery aggregates
    /// its own rows.
    fn reduce(&self, expr: &mut Expr) -> Result<()> {
        if let Some(value) = self.aggregate(expr)? {
            *expr = Expr::Literal(value);
            return Ok(());
        }
        expr.try_for_each_part_mut(&mut |part| match part {
            Part::Expr(part) => self.reduce(part),
            Part::Subquery(_) => Ok(()),
        })
    }

    /// The value of `expr` if it is an aggregate call.
    fn aggregate(&self, expr: &Expr) -> Result<Option<Value>> {
        match expr {
            Expr::CountStar => Ok(Some(Value::Integer(self.rows.len() as i64))),
            Expr::Function {
                name,
                args,
                distinct,
                filter,
            } if is_aggregate_function(name, args.len()) => {
                aggregate_value(self, name, args, *distinct, filter.as_deref()).map(Some)
            }
            _ => Ok(None),
        }
    }

    /// The group's rows a FILTER condition holds for; NULL counts as false.
    fn filtered(&self, filter: &Expr) -> Result<Vec<&'a Vec<Value>>> {
        let mut passing = Vec::with_capacity(self.rows.len());
        for (row_idx, row) in self.rows.iter().enumerate() {
            check_cancel_at(self.cancel, row_idx)?;
            let ctx = EvalCtx::new(self.col_map, row).with_cancel(self.cancel);
            if is_truthy(&eval_expr_with_resolver(filter, &ctx, self.resolver)?) {
                passing.push(*row);
            }
        }
        Ok(passing)
    }
}

/// The value of aggregate `name` over the group's rows, or over those its
/// FILTER holds for.
fn aggregate_value(
    group: &Group<'_>,
    name: &str,
    args: &[Expr],
    distinct: bool,
    filter: Option<&Expr>,
) -> Result<Value> {
    let Group {
        col_map,
        cancel,
        resolver,
        ..
    } = *group;
    let passing;
    let group_rows = match filter {
        Some(filter) => {
            passing = group.filtered(filter)?;
            passing.as_slice()
        }
        None => group.rows,
    };
    let func = name.to_ascii_uppercase();
    if func == "COUNT" && args.is_empty() {
        return Ok(Value::Integer(group_rows.len() as i64));
    }
    if matches!(func.as_str(), "JSON_OBJECT_AGG" | "JSONB_OBJECT_AGG") {
        if args.len() != 2 {
            return Err(SqlError::Unsupported(format!(
                "{func} requires 2 arguments"
            )));
        }
        if distinct {
            return Err(SqlError::Unsupported(format!(
                "DISTINCT not supported with {func}"
            )));
        }
        // Like every aggregate but COUNT, NULL over no rows.
        if group_rows.is_empty() {
            return Ok(Value::Null);
        }
        let mut pairs: Vec<(Value, Value)> = Vec::with_capacity(group_rows.len());
        for (row_idx, row) in group_rows.iter().enumerate() {
            check_cancel_at(cancel, row_idx)?;
            let ctx = EvalCtx::new(col_map, row).with_cancel(cancel);
            let k = eval_expr_with_resolver(&args[0], &ctx, resolver)?;
            let v = eval_expr_with_resolver(&args[1], &ctx, resolver)?;
            pairs.push((k, v));
        }
        let target = if func == "JSONB_OBJECT_AGG" {
            crate::types::DataType::Jsonb
        } else {
            crate::types::DataType::Json
        };
        let result = crate::json::agg_object_with_cancel(&pairs, target, cancel)?;
        check_cancel(cancel)?;
        return Ok(result);
    }
    if args.len() != 1 {
        return Err(SqlError::Unsupported(format!(
            "{func} with {} args",
            args.len()
        )));
    }
    let arg = &args[0];
    let mut values: Vec<Value> = Vec::with_capacity(group_rows.len());
    for (row_idx, row) in group_rows.iter().enumerate() {
        check_cancel_at(cancel, row_idx)?;
        values.push(eval_expr_with_resolver(
            arg,
            &EvalCtx::new(col_map, row).with_cancel(cancel),
            resolver,
        )?);
    }
    if distinct {
        // `COUNT(DISTINCT s)` counts the values `s = s` calls equal, so the key is the
        // argument's group key, as for GROUP BY. NULL stays once: the other aggregates
        // skip it, and JSON_AGG keeps it as a value.
        let coll = expr_collation(arg, col_map);
        let mut seen: rustc_hash::FxHashSet<Value> = rustc_hash::FxHashSet::default();
        let mut distinct_values = Vec::with_capacity(values.len());
        for (value_idx, value) in values.into_iter().enumerate() {
            check_cancel_at(cancel, value_idx)?;
            if seen.insert(coll.group_key(value.clone())) {
                distinct_values.push(value);
            }
        }
        values = distinct_values;
    }

    match func.as_str() {
        "COUNT" => {
            let mut count = 0;
            for (value_idx, value) in values.iter().enumerate() {
                check_cancel_at(cancel, value_idx)?;
                count += usize::from(!value.is_null());
            }
            Ok(Value::Integer(count as i64))
        }
        "SUM" => {
            // INTERVAL sum: field by field, an overflow an error (PG semantic).
            let is_interval = first_non_null_is_interval(&values, cancel)?;
            if is_interval {
                let mut months: i32 = 0;
                let mut days: i32 = 0;
                let mut micros: i64 = 0;
                let mut all_null = true;
                for (value_idx, v) in values.iter().enumerate() {
                    check_cancel_at(cancel, value_idx)?;
                    match v {
                        Value::Null => {}
                        Value::Interval {
                            months: m,
                            days: d,
                            micros: u,
                        } => {
                            (months, days, micros) = crate::datetime::add_intervals(
                                (months, days, micros),
                                (*m, *d, *u),
                            )?;
                            all_null = false;
                        }
                        _ => {
                            return Err(SqlError::TypeMismatch {
                                expected: "INTERVAL".into(),
                                got: v.data_type().to_string(),
                            })
                        }
                    }
                }
                return if all_null {
                    Ok(Value::Null)
                } else {
                    Ok(Value::Interval {
                        months,
                        days,
                        micros,
                    })
                };
            }
            // Exact, so only a total outside i64 overflows, whatever the order.
            let mut int_sum: i128 = 0;
            let mut real_sum: f64 = 0.0;
            let mut has_real = false;
            let mut all_null = true;
            for (value_idx, v) in values.iter().enumerate() {
                check_cancel_at(cancel, value_idx)?;
                match v {
                    Value::Integer(i) => {
                        int_sum += i128::from(*i);
                        all_null = false;
                    }
                    Value::Real(r) => {
                        real_sum += r;
                        has_real = true;
                        all_null = false;
                    }
                    Value::Null => {}
                    _ => {
                        return Err(SqlError::TypeMismatch {
                            expected: "numeric".into(),
                            got: v.data_type().to_string(),
                        })
                    }
                }
            }
            if all_null {
                return Ok(Value::Null);
            }
            if has_real {
                Ok(Value::Real(real_sum + int_sum as f64))
            } else {
                i64::try_from(int_sum)
                    .map(Value::Integer)
                    .map_err(|_| SqlError::IntegerOverflow)
            }
        }
        "AVG" => {
            // INTERVAL avg: the sum divided by the count, as interval division.
            let is_interval = first_non_null_is_interval(&values, cancel)?;
            if is_interval {
                let mut months: i64 = 0;
                let mut days: i64 = 0;
                let mut micros: i128 = 0;
                let mut count: i64 = 0;
                for (value_idx, v) in values.iter().enumerate() {
                    check_cancel_at(cancel, value_idx)?;
                    match v {
                        Value::Null => {}
                        Value::Interval {
                            months: m,
                            days: d,
                            micros: u,
                        } => {
                            months += *m as i64;
                            days += *d as i64;
                            micros += *u as i128;
                            count += 1;
                        }
                        _ => {
                            return Err(SqlError::TypeMismatch {
                                expected: "INTERVAL".into(),
                                got: v.data_type().to_string(),
                            })
                        }
                    }
                }
                if count == 0 {
                    return Ok(Value::Null);
                }
                let (months, days, micros) =
                    crate::datetime::average_interval(months, days, micros, count)?;
                return Ok(Value::Interval {
                    months,
                    days,
                    micros,
                });
            }
            let mut sum: f64 = 0.0;
            let mut count: i64 = 0;
            for (value_idx, v) in values.iter().enumerate() {
                check_cancel_at(cancel, value_idx)?;
                match v {
                    Value::Integer(i) => {
                        sum += *i as f64;
                        count += 1;
                    }
                    Value::Real(r) => {
                        sum += r;
                        count += 1;
                    }
                    Value::Null => {}
                    _ => {
                        return Err(SqlError::TypeMismatch {
                            expected: "numeric".into(),
                            got: v.data_type().to_string(),
                        })
                    }
                }
            }
            if count == 0 {
                Ok(Value::Null)
            } else {
                Ok(Value::Real(sum / count as f64))
            }
        }
        "MIN" => {
            let collation = operand_collation(arg, col_map).unwrap_or_default();
            let mut min: Option<&Value> = None;
            for (value_idx, v) in values.iter().enumerate() {
                check_cancel_at(cancel, value_idx)?;
                if v.is_null() {
                    continue;
                }
                min = Some(match min {
                    None => v,
                    Some(m) => {
                        if collation.cmp_value(v, m).is_lt() {
                            v
                        } else {
                            m
                        }
                    }
                });
            }
            Ok(min.cloned().unwrap_or(Value::Null))
        }
        "MAX" => {
            let collation = operand_collation(arg, col_map).unwrap_or_default();
            let mut max: Option<&Value> = None;
            for (value_idx, v) in values.iter().enumerate() {
                check_cancel_at(cancel, value_idx)?;
                if v.is_null() {
                    continue;
                }
                max = Some(match max {
                    None => v,
                    Some(m) => {
                        if collation.cmp_value(v, m).is_gt() {
                            v
                        } else {
                            m
                        }
                    }
                });
            }
            Ok(max.cloned().unwrap_or(Value::Null))
        }
        "JSON_AGG" | "JSONB_AGG" => {
            if values.is_empty() {
                return Ok(Value::Null);
            }
            let target = if func.eq_ignore_ascii_case("JSONB_AGG") {
                crate::types::DataType::Jsonb
            } else {
                crate::types::DataType::Json
            };
            let result = crate::json::agg_array_with_cancel(&values, target, cancel)?;
            check_cancel(cancel)?;
            Ok(result)
        }
        _ => Err(SqlError::Unsupported(format!("aggregate function: {func}"))),
    }
}

#[cfg(test)]
#[path = "aggregate_tests.rs"]
mod tests;
