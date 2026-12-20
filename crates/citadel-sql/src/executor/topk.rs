use citadel::CancelToken;

use crate::encoding::{
    decode_composite_key, decode_pk_integer, decode_stored_column_raw, keys_sort_in_sql_order,
    RawColumn,
};
use crate::error::Result;
use crate::eval::ColumnMap;
use crate::parser::*;
use crate::types::*;

use super::helpers::*;
use super::scan::{FastPredicate, OrderProbe, ReadOrder, TableRead};
use super::select::resolve_simple_col;
use super::window::has_any_window_function;

enum SortTarget {
    Primary(usize),
    Column(usize),
}

#[derive(Clone, Copy)]
struct SortOrder {
    descending: bool,
    nulls_first: bool,
    collation: Collation,
}

impl SortOrder {
    fn compare_by(
        self,
        left_null: bool,
        right_null: bool,
        non_null: impl FnOnce() -> std::cmp::Ordering,
    ) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        match (left_null, right_null) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if self.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if self.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let order = non_null();
                if self.descending {
                    order.reverse()
                } else {
                    order
                }
            }
        }
    }

    fn compare(self, left: &Value, right: &Value) -> std::cmp::Ordering {
        self.compare_by(left.is_null(), right.is_null(), || {
            self.collation.cmp_value(left, right)
        })
    }

    fn compare_raw(self, left: RawColumn<'_>, right: &Value) -> Result<std::cmp::Ordering> {
        if matches!(left, RawColumn::Array(_) | RawColumn::Vector(_)) {
            return Ok(self.compare(&left.to_value()?, right));
        }
        let left_null = matches!(left, RawColumn::Null);
        if left_null || right.is_null() {
            return Ok(self.compare_by(left_null, right.is_null(), || {
                unreachable!("NULL comparison does not compare payloads")
            }));
        }
        let ordering = match (left, right) {
            (RawColumn::Text(left), Value::Text(right)) => self.collation.cmp_text(left, right),
            _ => match left.cmp_value(right)? {
                Some(ordering) => ordering,
                None => self.collation.cmp_value(&left.to_value()?, right),
            },
        };
        Ok(if self.descending {
            ordering.reverse()
        } else {
            ordering
        })
    }
}

enum SortKey<'a> {
    Borrowed(RawColumn<'a>),
    Owned(Value),
}

impl SortKey<'_> {
    fn compare(&self, right: &Value, order: SortOrder) -> Result<std::cmp::Ordering> {
        match self {
            Self::Borrowed(raw) => order.compare_raw(*raw, right),
            Self::Owned(value) => Ok(order.compare(value, right)),
        }
    }

    fn into_owned(self) -> Result<Value> {
        match self {
            Self::Borrowed(raw) => raw.to_value(),
            Self::Owned(value) => Ok(value),
        }
    }
}

struct Candidate {
    sort_key: Value,
    raw_key: Vec<u8>,
    raw_value: Vec<u8>,
    order: SortOrder,
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}
impl Eq for Candidate {}
impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        #[cfg(test)]
        tick_topk_sort_cancel();
        self.order.compare(&self.sort_key, &other.sort_key)
    }
}

pub(super) struct TopKScanPlan {
    sort_target: SortTarget,
    sort_column: usize,
    fast_pred: Option<FastPredicate>,
    num_pk_cols: usize,
    pk_is_int: bool,
    descending: bool,
    nulls_first: bool,
    keep: usize,
    collation: Collation,
}

fn topk_simple_sort_column(expr: &Expr, col_map: &ColumnMap) -> Option<(usize, Option<Collation>)> {
    let (expr, explicit_collation) = match expr {
        Expr::Collate { expr, collation } => (expr.as_ref(), Some(*collation)),
        other => (other, None),
    };
    resolve_simple_col(expr, col_map).map(|index| (index, explicit_collation))
}

fn topk_ordinal_sort_column(
    columns: &[SelectColumn],
    mut position: usize,
    schema: &TableSchema,
    col_map: &ColumnMap,
) -> Option<(usize, Option<Collation>)> {
    for column in columns {
        match column {
            SelectColumn::AllColumns | SelectColumn::AllFromOld | SelectColumn::AllFromNew => {
                if position < schema.columns.len() {
                    return Some((position, None));
                }
                position -= schema.columns.len();
            }
            SelectColumn::Expr { expr, .. } => {
                if position == 0 {
                    return topk_simple_sort_column(expr, col_map);
                }
                position -= 1;
            }
        }
    }
    None
}

#[cfg(test)]
thread_local! {
    static TOPK_SORT_CANCEL_HOOK: std::cell::RefCell<Option<(CancelToken, usize, usize)>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn arm_topk_sort_cancel(token: CancelToken, after_comparisons: usize) {
    TOPK_SORT_CANCEL_HOOK.with(|hook| {
        *hook.borrow_mut() = Some((token, after_comparisons, 0));
    });
}

#[cfg(test)]
fn tick_topk_sort_cancel() {
    TOPK_SORT_CANCEL_HOOK.with(|hook| {
        let mut hook = hook.borrow_mut();
        if let Some((token, cancel_after, comparisons)) = hook.as_mut() {
            *comparisons += 1;
            if *comparisons == *cancel_after {
                token.cancel();
            }
        }
    });
}

#[cfg(test)]
pub(super) fn take_topk_sort_comparisons() -> usize {
    TOPK_SORT_CANCEL_HOOK.with(|hook| {
        hook.borrow_mut()
            .take()
            .map_or(0, |(_, _, comparisons)| comparisons)
    })
}

impl TopKScanPlan {
    pub(super) fn try_new(stmt: &SelectStmt, schema: &TableSchema) -> Result<Option<Self>> {
        if stmt.order_by.len() != 1
            || stmt.limit.is_none()
            || !stmt.group_by.is_empty()
            || stmt.having.is_some()
            || !stmt.joins.is_empty()
            || stmt.distinct
        {
            return Ok(None);
        }

        if has_any_window_function(stmt) {
            return Ok(None);
        }

        let has_aggregates = stmt.columns.iter().any(|c| match c {
            SelectColumn::Expr { expr, .. } => is_aggregate_expr(expr),
            _ => false,
        });
        if has_aggregates {
            return Ok(None);
        }

        let fast_pred = match &stmt.where_clause {
            None => None,
            Some(expr) => {
                let Some(predicate) = FastPredicate::try_new(expr, schema) else {
                    return Ok(None);
                };
                if !matches!(
                    crate::planner::plan_select_inverted(schema, &stmt.where_clause),
                    crate::planner::ScanPlan::SeqScan
                ) {
                    return Ok(None);
                }
                Some(predicate)
            }
        };
        let ob = &stmt.order_by[0];
        let col_map = schema.column_map();
        let resolved = if let Some(position) = ob.output_ordinal {
            topk_ordinal_sort_column(&stmt.columns, position, schema, col_map)
        } else {
            topk_simple_sort_column(&ob.expr, col_map)
        };
        let (col_idx, explicit_coll) = match resolved {
            Some(resolved) => resolved,
            None => return Ok(None),
        };
        // Virtual generated columns are stored as NULL placeholders; the
        // raw-bytes scan cannot compute them.
        if matches!(
            schema.columns[col_idx].generated_kind,
            Some(crate::parser::GeneratedKind::Virtual)
        ) || schema.columns[col_idx]
            .default_expr
            .as_ref()
            .is_some_and(|expr| crate::parser::volatile_function_in_expr(expr).is_some())
        {
            return Ok(None);
        }
        let collation = explicit_coll.unwrap_or_else(|| schema.columns[col_idx].collation);

        let non_pk = schema.non_pk_indices();
        let enc_pos_arr = schema.encoding_positions();
        let sort_target = if let Some(pk_pos) = schema
            .primary_key_columns
            .iter()
            .position(|&i| i as usize == col_idx)
        {
            SortTarget::Primary(pk_pos)
        } else {
            let nonpk_order = non_pk.iter().position(|&i| i == col_idx).unwrap();
            SortTarget::Column(enc_pos_arr[nonpk_order] as usize)
        };

        let limit = eval_row_count(stmt.limit.as_ref().unwrap())?;
        let offset = stmt
            .offset
            .as_ref()
            .map(eval_row_count)
            .transpose()?
            .unwrap_or(0);
        let keep = if limit == 0 {
            0
        } else {
            limit.saturating_add(offset)
        };

        Ok(Some(Self {
            sort_target,
            sort_column: col_idx,
            fast_pred,
            num_pk_cols: schema.primary_key_columns.len(),
            pk_is_int: schema.primary_key_columns.len() == 1
                && schema.columns[schema.primary_key_columns[0] as usize].data_type
                    == DataType::Integer,
            descending: ob.descending,
            nulls_first: ob.nulls_first.unwrap_or(!ob.descending),
            keep,
            collation,
        }))
    }

    /// The order to read the table in for its rows to come in the output's order: there is
    /// one when the sort column is the key's first, whose order the tree keeps.
    fn tree_order(&self, schema: &TableSchema) -> Option<ReadOrder> {
        let kept = matches!(self.sort_target, SortTarget::Primary(0))
            && keys_sort_in_sql_order(schema.columns[self.sort_column].data_type, self.collation);
        kept.then_some(self.read_order())
    }

    fn read_order(&self) -> ReadOrder {
        if self.descending {
            ReadOrder::Backward
        } else {
            ReadOrder::Forward
        }
    }

    /// Only attempt a plain filter without a usable lookup plan. The index
    /// must place NULLs and non-NULLs in the requested order.
    pub(super) fn order_probe(
        &self,
        schema: &TableSchema,
        table_rows: impl FnOnce() -> Result<u64>,
    ) -> Result<Option<OrderProbe>> {
        let column = &schema.columns[self.sort_column];
        if !self
            .fast_pred
            .as_ref()
            .is_some_and(FastPredicate::can_stop_early)
            || self.tree_order(schema).is_some()
            || !keys_sort_in_sql_order(column.data_type, self.collation)
            || (column.nullable && self.nulls_first == self.descending)
        {
            return Ok(None);
        }
        OrderProbe::for_column(schema, self.sort_column as u16, self.keep, table_rows)
    }

    pub(super) fn execute(
        &self,
        txn: &mut impl TableRead,
        schema: &TableSchema,
        stmt: &SelectStmt,
        cancel: Option<&CancelToken>,
    ) -> Result<ExecutionResult> {
        check_cancel(cancel)?;
        let table = schema.name.as_bytes();
        if !txn.has_read_budget() {
            if let Some(probe) = self.order_probe(schema, || txn.row_count(table))? {
                if let Some(rows) = self.probe_page(txn, schema, stmt, cancel, probe)? {
                    return finish_topk(schema, stmt, rows, cancel);
                }
            }
        }
        self.execute_scan(schema, stmt, cancel, |order, visit| match order {
            ReadOrder::Forward => txn.scan(table, visit),
            ReadOrder::Backward => txn.scan_back(table, b"", None, visit),
        })
    }

    /// Defer decoding and projection until the whole prefix (including the
    /// offset) is known. A short prefix contributes nothing to the fallback.
    fn probe_page(
        &self,
        txn: &mut impl TableRead,
        schema: &TableSchema,
        stmt: &SelectStmt,
        cancel: Option<&CancelToken>,
        probe: OrderProbe,
    ) -> Result<Option<Vec<Vec<Value>>>> {
        let Some(predicate) = &self.fast_pred else {
            return Ok(None);
        };
        let mut hits = Vec::with_capacity(self.keep);
        for key in probe.keys(txn, schema, self.read_order())? {
            check_cancel(cancel)?;
            let Some(value) = txn.stored_value(schema.name.as_bytes(), &key)? else {
                continue;
            };
            if predicate.matches_raw(&key, &value)? {
                hits.push((key, value));
                if hits.len() == self.keep {
                    break;
                }
            }
        }
        if hits.len() < self.keep {
            return Ok(None);
        }
        let decoder = SelectRowDecoder::new(schema, stmt, cancel)?;
        let mut rows = Vec::with_capacity(self.keep);
        for (key, value) in hits {
            check_cancel(cancel)?;
            rows.push(decoder.decode(&key, &value, cancel)?);
        }
        Ok(Some(rows))
    }

    /// Runs the plan over the table, which `scan` reads in the order it is asked for.
    pub(super) fn execute_scan(
        &self,
        schema: &TableSchema,
        stmt: &SelectStmt,
        cancel: Option<&CancelToken>,
        scan: impl FnOnce(ReadOrder, &mut dyn FnMut(&[u8], &[u8]) -> Result<bool>) -> Result<()>,
    ) -> Result<ExecutionResult> {
        check_cancel(cancel)?;
        let order = SortOrder {
            descending: self.descending,
            nulls_first: self.nulls_first,
            collation: self.collation,
        };
        let mut visited = 0;
        let mut accepts = |key: &[u8], value: &[u8]| -> Result<bool> {
            check_cancel_at(cancel, visited)?;
            visited += 1;
            self.fast_pred
                .as_ref()
                .map_or(Ok(true), |predicate| predicate.matches_raw(key, value))
        };
        let k = self.keep;
        if k == 0 {
            return finish_topk(schema, stmt, Vec::new(), cancel);
        }
        let decoder = SelectRowDecoder::new(schema, stmt, cancel)?;
        // Primary-tree order, from either end, == output order: keep the first k, skip the
        // heap.
        if let Some(tree_order) = self.tree_order(schema) {
            let mut firsts = Vec::new();
            scan(tree_order, &mut |key, value| {
                if accepts(key, value)? {
                    firsts.push((key.to_vec(), value.to_vec()));
                }
                Ok(firsts.len() < k)
            })?;
            let mut rows: Vec<Vec<Value>> = Vec::with_capacity(firsts.len());
            for (row_idx, (key, value)) in firsts.iter().enumerate() {
                check_cancel_at(cancel, row_idx)?;
                rows.push(decoder.decode(key, value, cancel)?);
            }
            return finish_topk(schema, stmt, rows, cancel);
        }
        let mut heap = std::collections::BinaryHeap::<Candidate>::new();

        let mut visit = |key: &[u8], value: &[u8]| -> Result<bool> {
            if !accepts(key, value)? {
                return Ok(true);
            }
            let sort_key = self.read_sort_key(schema, key, value, cancel)?;
            if heap.len() >= k {
                if let Some(top) = heap.peek() {
                    if sort_key.compare(&top.sort_key, order)? != std::cmp::Ordering::Less {
                        return Ok(true);
                    }
                }
            }
            let candidate = Candidate {
                sort_key: sort_key.into_owned()?,
                raw_key: key.to_vec(),
                raw_value: value.to_vec(),
                order,
            };
            if heap.len() < k {
                heap.push(candidate);
            } else if let Some(mut top) = heap.peek_mut() {
                *top = candidate;
            }
            Ok(true)
        };
        scan(ReadOrder::Forward, &mut visit)?;

        let winners = sort_vec_by(heap.into_vec(), cancel, |a, b| a.cmp(b))?;

        let mut rows: Vec<Vec<Value>> = Vec::with_capacity(winners.len());
        for (winner_idx, w) in winners.iter().enumerate() {
            check_cancel_at(cancel, winner_idx)?;
            rows.push(decoder.decode(&w.raw_key, &w.raw_value, cancel)?);
        }

        finish_topk(schema, stmt, rows, cancel)
    }

    fn read_sort_key<'a>(
        &self,
        schema: &TableSchema,
        key: &'a [u8],
        value: &'a [u8],
        cancel: Option<&CancelToken>,
    ) -> Result<SortKey<'a>> {
        Ok(match self.sort_target {
            SortTarget::Primary(index) if self.pk_is_int && index == 0 => {
                SortKey::Owned(Value::Integer(decode_pk_integer(key)?))
            }
            SortTarget::Primary(index) => {
                let mut values = decode_composite_key(key, self.num_pk_cols)?;
                SortKey::Owned(std::mem::take(&mut values[index]))
            }
            SortTarget::Column(index) => match decode_stored_column_raw(value, index)? {
                Some(raw) => SortKey::Borrowed(raw),
                None => SortKey::Owned(
                    eval_column_default_with_cancel(
                        &schema.columns[self.sort_column],
                        schema.is_strict(),
                        cancel,
                    )?
                    .unwrap_or(Value::Null),
                ),
            },
        })
    }
}

fn finish_topk(
    schema: &TableSchema,
    stmt: &SelectStmt,
    mut rows: Vec<Vec<Value>>,
    cancel: Option<&CancelToken>,
) -> Result<ExecutionResult> {
    if let Some(ref offset_expr) = stmt.offset {
        let offset = eval_row_count(offset_expr)?;
        if offset < rows.len() {
            rows = rows.split_off(offset);
        } else {
            rows.clear();
        }
    }
    if let Some(ref limit_expr) = stmt.limit {
        let limit = eval_row_count(limit_expr)?;
        rows.truncate(limit);
    }

    let (col_names, projected) =
        project_rows_with_cancel(&schema.columns, &stmt.columns, rows, cancel)?;
    Ok(ExecutionResult::Query(QueryResult {
        columns: col_names,
        rows: projected,
    }))
}

#[cfg(test)]
#[path = "topk_tests.rs"]
mod tests;
