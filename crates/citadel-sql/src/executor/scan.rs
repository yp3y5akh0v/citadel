use citadel::CancelToken;
use citadel_core::Result as StorageResult;
use citadel_txn::read_txn::ReadView;
use citadel_txn::write_txn::WriteTxn;

use crate::encoding::{
    components_end, decode_composite_key, decode_key_value, decode_stored_column_raw,
    encode_composite_key, encode_key_value, skip_key_value, RawColumn, TAG_NULL,
};
use crate::error::{Result, SqlError};
use crate::eval::{
    eval_binary_op_public, eval_expr, is_truthy, referenced_columns, ColumnMap, CompiledExpr,
    EvalCtx,
};
use crate::parser::*;
use crate::planner::{self, ScanPlan};
use crate::types::*;

use super::helpers::*;

/// The tables of a database, a row's or an index's, as a read view and a write transaction
/// both read them. A scan passes each entry's key and value to `visit` in key order, a
/// backward one from the last key down, and ends when `visit` answers `false` or fails; its
/// failure is the scan's.
pub(super) trait TableRead {
    /// How many rows `table` holds.
    fn row_count(&mut self, table: &[u8]) -> Result<u64>;

    /// A read charged for materialized bytes must never spend them on a speculative pass.
    fn has_read_budget(&self) -> bool;

    /// The value `table` stores under `key`.
    fn stored_value(&mut self, table: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>>;

    /// Visit only the named rows, in the order their keys were supplied.
    fn visit_keys<'k>(
        &mut self,
        table: &[u8],
        keys: impl IntoIterator<Item = &'k [u8]>,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()>;

    /// Every entry of `table`.
    fn scan(&mut self, table: &[u8], visit: impl FnMut(&[u8], &[u8]) -> Result<bool>)
        -> Result<()>;

    /// The entries of `table` whose keys lie in `start..end`; with no `end`, to the table's
    /// last entry.
    fn scan_range(
        &mut self,
        table: &[u8],
        start: &[u8],
        end: Option<&[u8]>,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()>;

    /// The entries of `table` whose keys lie in `floor..end`, backward; with no `end`, from
    /// the table's last entry.
    fn scan_back(
        &mut self,
        table: &[u8],
        floor: &[u8],
        end: Option<&[u8]>,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()>;

    /// The entries of `index` from the key `start` on. An index entry is small, so a read
    /// view looks for a cancellation between leaves, not between entries.
    fn scan_index_from(
        &mut self,
        index: &[u8],
        start: &[u8],
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()>;

    /// The token that cancels the operation, cloned so a read can poll it between scans.
    fn operation_token(&self) -> Option<CancelToken>;
}

/// A visitor that can fail, for a storage scan, whose visitor cannot: it ends the scan at
/// its first failure and keeps it.
struct ScanVisitor<V> {
    inner: V,
    failure: Option<SqlError>,
}

impl<V: FnMut(&[u8], &[u8]) -> Result<bool>> ScanVisitor<V> {
    fn new(inner: V) -> Self {
        Self {
            inner,
            failure: None,
        }
    }

    /// Visits an entry; whether the scan goes on.
    fn visit(&mut self, key: &[u8], value: &[u8]) -> bool {
        match (self.inner)(key, value) {
            Ok(more) => more,
            Err(failure) => {
                self.failure = Some(failure);
                false
            }
        }
    }

    /// The scan's result: the storage's failure, else the visitor's.
    fn finish(self, scanned: StorageResult<()>) -> Result<()> {
        scanned.map_err(SqlError::Storage)?;
        self.failure.map_or(Ok(()), Err)
    }
}

impl TableRead for ReadView<'_, '_> {
    fn has_read_budget(&self) -> bool {
        self.read_budget().is_some()
    }

    fn row_count(&mut self, table: &[u8]) -> Result<u64> {
        self.table_entry_count(table).map_err(SqlError::Storage)
    }

    fn stored_value(&mut self, table: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.table_get(table, key).map_err(SqlError::Storage)
    }

    fn visit_keys<'k>(
        &mut self,
        table: &[u8],
        keys: impl IntoIterator<Item = &'k [u8]>,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let mut visitor = ScanVisitor::new(visit);
        let fetched =
            self.table_visit_keys(table, keys, |key, value| Ok(visitor.visit(key, value)));
        visitor.finish(fetched)
    }

    fn scan(
        &mut self,
        table: &[u8],
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let mut visitor = ScanVisitor::new(visit);
        let scanned = self.table_scan_raw(table, |key, value| visitor.visit(key, value));
        visitor.finish(scanned)
    }

    fn scan_range(
        &mut self,
        table: &[u8],
        start: &[u8],
        end: Option<&[u8]>,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let mut visitor = ScanVisitor::new(visit);
        let scanned =
            self.table_scan_range(
                table,
                start,
                end,
                |key, value| Ok(visitor.visit(key, value)),
            );
        visitor.finish(scanned)
    }

    fn scan_back(
        &mut self,
        table: &[u8],
        floor: &[u8],
        end: Option<&[u8]>,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let mut visitor = ScanVisitor::new(visit);
        let scanned =
            self.table_scan_back_from(
                table,
                floor,
                end,
                |key, value| Ok(visitor.visit(key, value)),
            );
        visitor.finish(scanned)
    }

    fn scan_index_from(
        &mut self,
        index: &[u8],
        start: &[u8],
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let mut visitor = ScanVisitor::new(visit);
        let scanned =
            self.table_scan_from_fast(index, start, |key, value| Ok(visitor.visit(key, value)));
        visitor.finish(scanned)
    }

    fn operation_token(&self) -> Option<CancelToken> {
        self.cancel_token().cloned()
    }
}

impl TableRead for WriteTxn<'_> {
    fn has_read_budget(&self) -> bool {
        self.read_budget().is_some()
    }

    fn row_count(&mut self, table: &[u8]) -> Result<u64> {
        self.table_entry_count(table).map_err(SqlError::Storage)
    }

    fn stored_value(&mut self, table: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.table_get(table, key).map_err(SqlError::Storage)
    }

    fn visit_keys<'k>(
        &mut self,
        table: &[u8],
        keys: impl IntoIterator<Item = &'k [u8]>,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let mut visitor = ScanVisitor::new(visit);
        let fetched =
            self.table_visit_keys(table, keys, |key, value| Ok(visitor.visit(key, value)));
        visitor.finish(fetched)
    }

    fn scan(
        &mut self,
        table: &[u8],
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        self.scan_range(table, b"", None, visit)
    }

    fn scan_range(
        &mut self,
        table: &[u8],
        start: &[u8],
        end: Option<&[u8]>,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let mut visitor = ScanVisitor::new(visit);
        let scanned =
            self.table_scan_range(
                table,
                start,
                end,
                |key, value| Ok(visitor.visit(key, value)),
            );
        visitor.finish(scanned)
    }

    fn scan_back(
        &mut self,
        table: &[u8],
        floor: &[u8],
        end: Option<&[u8]>,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let mut visitor = ScanVisitor::new(visit);
        let scanned =
            self.table_scan_back_from(
                table,
                floor,
                end,
                |key, value| Ok(visitor.visit(key, value)),
            );
        visitor.finish(scanned)
    }

    fn scan_index_from(
        &mut self,
        index: &[u8],
        start: &[u8],
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        self.scan_range(index, start, None, visit)
    }

    fn operation_token(&self) -> Option<CancelToken> {
        self.cancel_token().cloned()
    }
}

/// The order a read takes a plan's rows in: the plan's own, or from its last row down.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReadOrder {
    Forward,
    Backward,
}

// Amortize seeks after a filter rejected a whole batch.
const INDEX_KEY_MIN_BATCH_SIZE: usize = 32;
const INDEX_KEY_BATCH_SIZE: usize = 256;

/// Start with exactly the outstanding page. Only a residual predicate
/// can make it worthwhile to prefetch more keys than that. Use the last
/// batch's yield, doubling after a miss rather than seeking for every row.
fn next_index_batch(left: usize, visited: usize, matched: usize) -> usize {
    if matched == 0 {
        return (2 * visited).clamp(INDEX_KEY_MIN_BATCH_SIZE, INDEX_KEY_BATCH_SIZE);
    }
    // Both factors fit in a batch, even for a LIMIT near usize::MAX.
    (left.min(INDEX_KEY_BATCH_SIZE) * visited)
        .div_ceil(matched)
        .min(INDEX_KEY_BATCH_SIZE)
}

/// Keep variable-width keys together. A row key is often just a few bytes.
struct IndexKeyBatch {
    bytes: Vec<u8>,
    ends: Vec<usize>,
    resume: Option<Vec<u8>>,
}

impl IndexKeyBatch {
    fn keys(&self) -> impl ExactSizeIterator<Item = &[u8]> {
        let mut start = 0;
        self.ends.iter().map(move |&end| {
            let key = &self.bytes[start..end];
            start = end;
            key
        })
    }

    /// Takes the row key of the entry under `index_key`; whether the batch takes more.
    fn take(&mut self, row_key: &[u8], index_key: &[u8], order: ReadOrder, limit: usize) -> bool {
        self.bytes.extend_from_slice(row_key);
        self.ends.push(self.bytes.len());
        let full = self.ends.len() >= limit;
        if full {
            // A forward seek includes its start. Appending a zero gives the
            // least byte string strictly after this complete entry key.
            let mut next = index_key.to_vec();
            if order == ReadOrder::Forward {
                next.push(0);
            }
            self.resume = Some(next);
        }
        !full
    }
}

/// How many components an entry of an index holds before its row key: one for each key of
/// the index. An expression key is one too, though a plan lists no column for it.
fn index_key_components(schema: &TableSchema, index_name: &str, index_columns: &[u16]) -> usize {
    schema
        .index_by_name(index_name)
        .map_or(index_columns.len(), |index| index.keys.len())
}

/// Collect a bounded group of row keys without borrowing the transaction while
/// their base rows are filtered. Resume in the same snapshot without reading
/// or charging for the last entry a second time.
fn index_key_batch(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    plan: &ScanPlan,
    order: ReadOrder,
    resume: Option<&[u8]>,
    limit: usize,
) -> Result<IndexKeyBatch> {
    let ScanPlan::IndexScan {
        index_name,
        idx_table,
        prefix,
        range_conds,
        is_unique,
        index_columns,
        ..
    } = plan
    else {
        unreachable!("index-key collection requires an index scan")
    };
    let num_index_cols = index_key_components(schema, index_name, index_columns);
    let range = KeyRange::for_index(prefix, range_conds);
    let mut batch = IndexKeyBatch {
        bytes: Vec::new(),
        ends: Vec::with_capacity(limit.min(INDEX_KEY_MIN_BATCH_SIZE)),
        resume: None,
    };
    range.scan_index(txn, idx_table, order, resume, |key, value| {
        let row = row_key(key, value, *is_unique, num_index_cols)?;
        Ok(batch.take(row, key, order, limit))
    })?;
    Ok(batch)
}

/// Column index -> key-component position when the index covers every need.
pub(super) fn covered_index_components(
    table_schema: &TableSchema,
    plan: &ScanPlan,
    needed: &[usize],
) -> Option<rustc_hash::FxHashMap<usize, usize>> {
    let ScanPlan::IndexScan { index_name, .. } = plan else {
        return None;
    };
    let idx = table_schema
        .indices
        .iter()
        .find(|i| &i.name == index_name)?;
    if idx.predicate_expr.is_some() || idx.kind != IndexKind::BTree {
        return None;
    }
    let mut comp_of: rustc_hash::FxHashMap<usize, usize> = Default::default();
    for (pos, key) in idx.keys.iter().enumerate() {
        if let IndexKey::Column {
            idx: ci,
            collate: Collation::Binary,
        } = key
        {
            comp_of.insert(*ci as usize, pos);
        }
    }
    let pk_cols = &table_schema.primary_key_columns;
    for &n in needed {
        if !pk_cols.iter().any(|&c| c as usize == n) && !comp_of.contains_key(&n) {
            return None;
        }
    }
    Some(comp_of)
}

/// Index-only row service; only Binary components and pk columns reconstruct. A `limit` is
/// one that fits the plan.
pub(super) fn covered_index_rows(
    txn: &mut impl TableRead,
    table_schema: &TableSchema,
    plan: &ScanPlan,
    where_clause: &Option<Expr>,
    needed: &[usize],
    limit: Option<&ScanLimit>,
    emit_direct: Option<&[usize]>,
) -> Result<Option<Vec<Vec<Value>>>> {
    let cancel = txn.operation_token();
    let cancel = cancel.as_ref();
    let read_order = limit.map_or(ReadOrder::Forward, |limit| limit.order);
    let limit = limit.map(|limit| limit.rows);
    let Some(comp_of) = covered_index_components(table_schema, plan, needed) else {
        return Ok(None);
    };
    if limit == Some(0) {
        return Ok(Some(Vec::new()));
    }
    let ScanPlan::IndexScan {
        index_name,
        idx_table,
        prefix,
        range_conds,
        is_unique,
        index_columns,
        ..
    } = plan
    else {
        return Ok(None);
    };
    let pk_cols = &table_schema.primary_key_columns;
    // Direct emission has no full-width row for a residual re-eval.
    let emit_direct = if where_clause.is_none() {
        emit_direct
    } else {
        None
    };

    let num_index_cols = index_key_components(table_schema, index_name, index_columns);
    let num_pk_cols = pk_cols.len();
    let ncols = table_schema.columns.len();
    let col_map = table_schema.column_map();
    let range = KeyRange::for_index(prefix, range_conds);
    // Output slots per stream position: index components then pk columns.
    let stream_slots: Option<Vec<Vec<usize>>> = emit_direct.map(|order| {
        let mut slots = vec![Vec::new(); num_index_cols + num_pk_cols];
        for (out_i, ci) in order.iter().enumerate() {
            match pk_cols.iter().position(|&pc| pc as usize == *ci) {
                Some(p) => slots[num_index_cols + p].push(out_i),
                None => slots[comp_of[ci]].push(out_i),
            }
        }
        slots
    });
    let mut rows: Vec<Vec<Value>> = Vec::new();
    let mut scan_err: Option<SqlError> = None;
    range.scan_index(txn, idx_table, read_order, None, |key, value| {
        let built = (|| -> Result<Vec<Value>> {
            if let (Some(slots), Some(order)) = (&stream_slots, emit_direct) {
                // One pass over the key/value bytes straight into the output.
                let mut out = vec![Value::Null; order.len()];
                let mut pos = 0;
                for slot in &slots[..num_index_cols] {
                    if slot.is_empty() {
                        pos += skip_key_value(&key[pos..])?;
                    } else {
                        let (v, n) = decode_key_value(&key[pos..])?;
                        pos += n;
                        match slot.as_slice() {
                            [oi] => out[*oi] = v,
                            many => {
                                for &oi in many {
                                    out[oi] = v.clone();
                                }
                            }
                        }
                    }
                }
                let (pk_stream, mut ppos) = if *is_unique && !value.is_empty() {
                    (value, 0)
                } else {
                    (key, pos)
                };
                for slot in &slots[num_index_cols..] {
                    if slot.is_empty() {
                        ppos += skip_key_value(&pk_stream[ppos..])?;
                    } else {
                        let (v, n) = decode_key_value(&pk_stream[ppos..])?;
                        ppos += n;
                        match slot.as_slice() {
                            [oi] => out[*oi] = v,
                            many => {
                                for &oi in many {
                                    out[oi] = v.clone();
                                }
                            }
                        }
                    }
                }
                return Ok(out);
            }
            let (mut comps, pk_vals) = if *is_unique && !value.is_empty() {
                (
                    decode_composite_key(key, num_index_cols)?,
                    decode_composite_key(value, num_pk_cols)?,
                )
            } else {
                let mut all = decode_composite_key(key, num_index_cols + num_pk_cols)?;
                let pk_vals = all.split_off(num_index_cols);
                (all, pk_vals)
            };
            let mut row = vec![Value::Null; ncols];
            for (&ci, &pos) in &comp_of {
                row[ci] = std::mem::replace(&mut comps[pos], Value::Null);
            }
            for (i, &pc) in pk_cols.iter().enumerate() {
                row[pc as usize] = pk_vals[i].clone();
            }
            Ok(row)
        })();
        let row = match built {
            Ok(r) => r,
            Err(e) => {
                scan_err = Some(e);
                return Ok(false);
            }
        };
        if let Some(expr) = where_clause {
            match eval_expr(expr, &EvalCtx::new(col_map, &row).with_cancel(cancel)) {
                Ok(v) if is_truthy(&v) => {}
                Ok(_) => return Ok(true),
                Err(e) => {
                    scan_err = Some(e);
                    return Ok(false);
                }
            }
        }
        rows.push(row);
        Ok(limit.is_none_or(|n| rows.len() < n))
    })?;
    if let Some(e) = scan_err {
        return Err(e);
    }
    Ok(Some(rows))
}

/// Entry count in bounds; caller proves full cover, NULL components skip.
pub(super) fn covered_index_count(
    txn: &mut impl TableRead,
    table_schema: &TableSchema,
    plan: &ScanPlan,
) -> Result<Option<i64>> {
    let ScanPlan::IndexScan {
        index_name,
        idx_table,
        prefix,
        range_conds,
        ..
    } = plan
    else {
        return Ok(None);
    };
    let Some(idx) = table_schema.indices.iter().find(|i| &i.name == index_name) else {
        return Ok(None);
    };
    if idx.kind != IndexKind::BTree {
        return Ok(None);
    }
    let range = KeyRange::for_index(prefix, range_conds);
    let mut count = 0;
    range.scan_index(txn, idx_table, ReadOrder::Forward, None, |_key, _value| {
        count += 1;
        Ok(true)
    })?;
    Ok(Some(count))
}

/// The key of the row an index entry names: the entry's value where a unique index keeps
/// it, else what follows the index columns in the entry's key.
fn row_key<'a>(
    idx_key: &'a [u8],
    idx_value: &'a [u8],
    is_unique: bool,
    num_index_cols: usize,
) -> Result<&'a [u8]> {
    if is_unique && !idx_value.is_empty() {
        return Ok(idx_value);
    }
    let mut rest = idx_key;
    for _ in 0..num_index_cols {
        rest = &rest[skip_key_value(rest)?..];
    }
    Ok(rest)
}

/// Owned expression/decode metadata, reusable for a compiled schema generation.
pub(super) struct SelectScanDecodePlan {
    output: PartialDecodeCtx,
    predicate: Option<PredicateDecode>,
}

pub(super) struct SelectScanDecoder<'a> {
    plan: &'a SelectScanDecodePlan,
    where_clause: Option<&'a Expr>,
    col_map: &'a ColumnMap,
}

struct PredicateDecode {
    input: PartialDecodeCtx,
    remaining: PartialDecodeCtx,
}

impl SelectScanDecodePlan {
    pub(super) fn new(
        schema: &TableSchema,
        stmt: &SelectStmt,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<Self>> {
        if !schema.has_virtual_columns()
            && !schema
                .columns
                .iter()
                .any(|column| column.default_expr.is_some())
        {
            return Ok(None);
        }
        let output = SelectRowDecoder::new(schema, stmt, cancel)?;
        let predicate = stmt
            .where_clause
            .as_ref()
            .map(|expr| {
                let input = PartialDecodeCtx::new_with_cancel(
                    schema,
                    &referenced_columns(expr, &schema.columns),
                    cancel,
                )?;
                let remaining = output.remaining_after(&input);
                Ok::<_, SqlError>(PredicateDecode { input, remaining })
            })
            .transpose()?;
        Ok(output
            .into_partial()
            .map(|output| Self { output, predicate }))
    }

    /// A plan for rows that keep only the `needed` columns, read through `filter` when a
    /// read has one.
    pub(super) fn partial(
        schema: &TableSchema,
        needed: &[usize],
        filter: Option<&Expr>,
        cancel: Option<&CancelToken>,
    ) -> Result<Self> {
        let output = PartialDecodeCtx::new_with_cancel(schema, needed, cancel)?;
        let predicate = filter.map(|filter| {
            let input = PartialDecodeCtx::new(schema, &referenced_columns(filter, &schema.columns));
            let remaining = PartialDecodeCtx::new(schema, needed).remaining_after(&input);
            PredicateDecode { input, remaining }
        });
        Ok(Self { output, predicate })
    }

    pub(super) fn bind<'a>(
        &'a self,
        schema: &'a TableSchema,
        where_clause: Option<&'a Expr>,
    ) -> SelectScanDecoder<'a> {
        SelectScanDecoder {
            plan: self,
            where_clause,
            col_map: schema.column_map(),
        }
    }
}

impl SelectScanDecoder<'_> {
    fn read(
        &self,
        key: &[u8],
        value: &[u8],
        filter: Option<&Expr>,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<Vec<Value>>> {
        if let Some(expr) = filter {
            let predicate = self
                .plan
                .predicate
                .as_ref()
                .expect("scan filter has a decode plan");
            let mut row = predicate.input.decode_with_cancel(key, value, cancel)?;
            if !is_truthy(&eval_expr(
                expr,
                &EvalCtx::new(self.col_map, &row).with_cancel(cancel),
            )?) {
                return Ok(None);
            }
            predicate
                .remaining
                .decode_additional_into_with_cancel(key, value, &mut row, cancel)?;
            return Ok(Some(row));
        }
        self.plan
            .output
            .decode_with_cancel(key, value, cancel)
            .map(Some)
    }
}

fn read_scan_row(
    schema: &TableSchema,
    key: &[u8],
    value: &[u8],
    filter: Option<&Expr>,
    projection: Option<&SelectScanDecoder<'_>>,
    cancel: Option<&CancelToken>,
) -> Result<Option<Vec<Value>>> {
    if let Some(projection) = projection {
        return projection.read(key, value, filter, cancel);
    }
    let row = decode_full_row_with_cancel(schema, key, value, cancel)?;
    if let Some(expr) = filter {
        if !is_truthy(&eval_expr(
            expr,
            &EvalCtx::new(schema.column_map(), &row).with_cancel(cancel),
        )?) {
            return Ok(None);
        }
    }
    Ok(Some(row))
}

#[allow(clippy::too_many_arguments)]
fn scan_step(
    schema: &TableSchema,
    key: &[u8],
    value: &[u8],
    compiled: Option<&CompiledExpr>,
    simple_pred: Option<&SimplePredicate>,
    between_pred: Option<&BetweenPredicate>,
    jsonb_pred: Option<&JsonbContainsPredicate<'_>>,
    col_map: Option<&ColumnMap>,
    partial_ctx: Option<&PartialDecodeCtx>,
    projection: Option<&SelectScanDecoder<'_>>,
    cancel: Option<&CancelToken>,
) -> Result<Option<Vec<Value>>> {
    let decode_output = || match projection {
        Some(projection) => projection
            .plan
            .output
            .decode_with_cancel(key, value, cancel),
        None => decode_full_row_with_cancel(schema, key, value, cancel),
    };
    if let Some(pred) = simple_pred {
        return if pred.matches_raw(key, value)? {
            decode_output().map(Some)
        } else {
            Ok(None)
        };
    }
    if let Some(pred) = between_pred {
        return if pred.matches_raw(key, value)? {
            decode_output().map(Some)
        } else {
            Ok(None)
        };
    }
    if let Some(pred) = jsonb_pred {
        return match pred.matches_raw(value, cancel)? {
            Some(true) => decode_output().map(Some),
            Some(false) => Ok(None),
            // Missing or differently typed stored values need the same
            // default/virtual materialization and operator semantics as an
            // ordinary scan. Keep that work in the existing row evaluator.
            None => read_scan_row(schema, key, value, Some(pred.expr), projection, cancel),
        };
    }
    if let Some(projection) = projection {
        return projection.read(key, value, projection.where_clause, cancel);
    }
    match (compiled, col_map, partial_ctx) {
        (Some(pred), Some(map), Some(pctx)) => {
            let partial = pctx.decode_with_cancel(key, value, cancel)?;
            if is_truthy(&pred.eval(&EvalCtx::new(map, &partial).with_cancel(cancel))?) {
                Ok(Some(
                    pctx.complete_with_cancel(partial, key, value, cancel)?,
                ))
            } else {
                Ok(None)
            }
        }
        (Some(pred), Some(map), None) => {
            let row = decode_full_row_with_cancel(schema, key, value, cancel)?;
            if is_truthy(&pred.eval(&EvalCtx::new(map, &row).with_cancel(cancel))?) {
                Ok(Some(row))
            } else {
                Ok(None)
            }
        }
        _ => Ok(Some(decode_full_row_with_cancel(
            schema, key, value, cancel,
        )?)),
    }
}

/// The rows a read keeps of those it is offered, counted against its limit.
struct Kept<K> {
    keep: K,
    left: Option<usize>,
}

impl<K: FnMut(&[u8], &[u8]) -> Result<bool>> Kept<K> {
    /// Offers a row; whether the read takes more.
    fn offer(&mut self, key: &[u8], value: &[u8]) -> Result<bool> {
        if (self.keep)(key, value)? {
            if let Some(left) = &mut self.left {
                *left -= 1;
            }
        }
        Ok(self.left != Some(0))
    }

    /// Offers the rows of `table` whose keys lie in `range`, in `order`.
    fn offer_range(
        &mut self,
        txn: &mut impl TableRead,
        table: &[u8],
        range: &KeyRange,
        order: ReadOrder,
    ) -> Result<()> {
        let (first, end) = (range.first.as_slice(), range.end.as_deref());
        match order {
            ReadOrder::Forward => {
                txn.scan_range(table, first, end, |key, value| self.offer(key, value))
            }
            ReadOrder::Backward => {
                txn.scan_back(table, first, end, |key, value| self.offer(key, value))
            }
        }
    }

    /// Offers the rows `table` stores under `keys`, in their order; whether the read takes
    /// more.
    fn offer_stored(
        &mut self,
        txn: &mut impl TableRead,
        table: &[u8],
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
    ) -> Result<bool> {
        for key in keys {
            let key = key.as_ref();
            if let Some(value) = txn.stored_value(table, key)? {
                if !self.offer(key, &value)? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

/// The stored keys of a table that begin with the components of a key prefix and go on
/// with one that passes every bound of a range: those from `first` on that sort before
/// `end`, or on to the table's last key where the range has no end. Keys sort as their
/// values compare, so the range is one of key bytes and no key is decoded.
pub(super) struct KeyRange {
    pub(super) first: Vec<u8>,
    pub(super) end: Option<Vec<u8>>,
}

impl KeyRange {
    /// The keys under `prefix` whose next component passes every bound of `range_conds`.
    /// The keys that hold a bound's own value end at `components_end`, so `>` starts there
    /// and `<=` ends there. Under no prefix only an upper bound ends the range.
    pub(super) fn new(prefix: &[u8], range_conds: &[(BinOp, Value)]) -> Self {
        let mut first = prefix.to_vec();
        let mut end = (!prefix.is_empty()).then(|| components_end(prefix));
        for (op, bound) in range_conds {
            let key = [prefix, encode_key_value(bound).as_slice()].concat();
            match op {
                BinOp::GtEq => first = first.max(key),
                BinOp::Gt => first = first.max(components_end(&key)),
                BinOp::Lt => end = end.into_iter().chain([key]).min(),
                BinOp::LtEq => end = end.into_iter().chain([components_end(&key)]).min(),
                _ => {}
            }
        }
        Self { first, end }
    }

    /// An upper bound alone still excludes NULL. A scan of the entire
    /// equality prefix, with no bound on the next column, includes it.
    fn for_index(prefix: &[u8], range_conds: &[(BinOp, Value)]) -> Self {
        let mut range = Self::new(prefix, range_conds);
        if !range_conds.is_empty() && range.first.len() == prefix.len() {
            range.first.push(TAG_NULL);
            range.first = components_end(&range.first);
        }
        range
    }

    /// Pass both bounds to storage. In a unique index even the first entry
    /// outside the range may carry a value that would exhaust a read budget.
    fn scan_index(
        &self,
        txn: &mut impl TableRead,
        index: &[u8],
        order: ReadOrder,
        resume: Option<&[u8]>,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let end = self.end.as_deref();
        match order {
            ReadOrder::Forward => {
                let start = resume.unwrap_or(&self.first);
                if end.is_none() {
                    txn.scan_index_from(index, start, visit)
                } else {
                    txn.scan_range(index, start, end, visit)
                }
            }
            ReadOrder::Backward => txn.scan_back(index, &self.first, resume.or(end), visit),
        }
    }

    /// Whether the range goes on to `key`, a key at or after `first`.
    #[cfg(test)]
    pub(super) fn reaches(&self, key: &[u8]) -> bool {
        self.end.as_deref().is_none_or(|end| key < end)
    }
}

/// Visits the stored rows `plan` reads of its table, each as its key and value, in the
/// plan's order or, backward, from its last row to its first. `keep` answers whether it kept
/// the row, and the read ends once it has kept `limit` rows.
pub(super) fn visit_planned_rows(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    plan: &ScanPlan,
    order: ReadOrder,
    limit: Option<usize>,
    keep: impl FnMut(&[u8], &[u8]) -> Result<bool>,
) -> Result<()> {
    if limit == Some(0) {
        return Ok(());
    }
    let table = schema.name.as_bytes();
    let mut rows = Kept { keep, left: limit };
    match (plan, order) {
        (ScanPlan::SeqScan, ReadOrder::Forward) => {
            txn.scan(table, |key, value| rows.offer(key, value))?;
        }
        (ScanPlan::SeqScan, ReadOrder::Backward) => {
            txn.scan_back(table, b"", None, |key, value| rows.offer(key, value))?;
        }
        (ScanPlan::PkLookup { pk_values, .. }, _) => {
            rows.offer_stored(txn, table, [encode_composite_key(pk_values)])?;
        }
        (ScanPlan::PkInList { keys, .. }, order) => {
            let keys = keys
                .iter()
                .map(|key| encode_composite_key(std::slice::from_ref(key)));
            match order {
                ReadOrder::Forward => rows.offer_stored(txn, table, keys)?,
                ReadOrder::Backward => rows.offer_stored(txn, table, keys.rev())?,
            };
        }
        (
            ScanPlan::PkPrefixScan {
                prefix,
                range_conds,
                ..
            },
            order,
        ) => {
            rows.offer_range(txn, table, &KeyRange::new(prefix, range_conds), order)?;
        }
        (ScanPlan::PkRangeScan { range_conds, .. }, order) => {
            rows.offer_range(txn, table, &KeyRange::new(&[], range_conds), order)?;
        }
        (ScanPlan::IndexScan { .. }, order) => {
            let mut resume = None;
            let budgeted = txn.has_read_budget();
            let mut size = limit
                .unwrap_or(INDEX_KEY_BATCH_SIZE)
                .min(INDEX_KEY_BATCH_SIZE);
            loop {
                let before = rows.left;
                let batch = index_key_batch(txn, schema, plan, order, resume.as_deref(), size)?;
                txn.visit_keys(table, batch.keys(), |key, value| rows.offer(key, value))?;
                if rows.left == Some(0) || batch.resume.is_none() {
                    break;
                }
                if let (Some(wanted), Some(left)) = (before, rows.left) {
                    // Unique entries store row keys as values. Even one
                    // surplus entry can exhaust the caller's byte budget.
                    size = if budgeted {
                        left.min(INDEX_KEY_BATCH_SIZE)
                    } else {
                        next_index_batch(left, size, wanted - left)
                    };
                }
                resume = batch.resume;
            }
        }
        (
            ScanPlan::InvertedScan {
                idx_table,
                probe_entries,
                ..
            },
            order,
        ) => {
            let candidates = inverted_intersect_candidates(txn, idx_table, probe_entries)?;
            match order {
                ReadOrder::Forward => rows.offer_stored(txn, table, &candidates)?,
                ReadOrder::Backward => rows.offer_stored(txn, table, candidates.iter().rev())?,
            };
        }
    }
    Ok(())
}

/// A row fetched by its key costs less than reading this many rows in a scan. A read
/// fetches the rows an index names while the table holds at least that many times more
/// rows.
const KEYED_ROW_COST_IN_SCANNED_ROWS: u64 = 20;

/// How many rows fetched by key cost no more than a read of a table of `table_rows` rows.
fn most_keyed_rows(table_rows: u64) -> usize {
    usize::try_from(table_rows / KEYED_ROW_COST_IN_SCANNED_ROWS).unwrap_or(usize::MAX)
}

/// A short prefix in output order. Even a filter that matches nothing spends
/// at most one batch of lookups before going back to the table scan.
pub(super) struct OrderProbe {
    pub(super) plan: ScanPlan,
    pub(super) entries: usize,
}

impl OrderProbe {
    pub(super) fn for_column(
        schema: &TableSchema,
        column: u16,
        keep: usize,
        table_rows: impl FnOnce() -> Result<u64>,
    ) -> Result<Option<Self>> {
        if keep == 0 || keep > INDEX_KEY_BATCH_SIZE {
            return Ok(None);
        }
        let Some(plan) = planner::order_index_scans(schema, &[column]).next() else {
            return Ok(None);
        };
        let entries = most_keyed_rows(table_rows()?).min(INDEX_KEY_BATCH_SIZE);
        Ok((keep <= entries).then_some(Self { plan, entries }))
    }

    pub(super) fn visit(
        &self,
        txn: &mut impl TableRead,
        schema: &TableSchema,
        order: ReadOrder,
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let batch = index_key_batch(txn, schema, &self.plan, order, None, self.entries)?;
        txn.visit_keys(schema.name.as_bytes(), batch.keys(), visit)
    }
}

/// Gather keys for a fold in primary-key order. A byte-limited read cannot
/// switch to a table scan: it would materialize unrelated values, including
/// possible overflow chains, against the caller's budget.
fn candidate_keys(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    plan: &ScanPlan,
) -> Result<Option<IndexKeyBatch>> {
    let most = if txn.has_read_budget() {
        usize::MAX
    } else {
        most_keyed_rows(txn.row_count(schema.name.as_bytes())?)
    };
    let named = index_key_batch(
        txn,
        schema,
        plan,
        ReadOrder::Forward,
        None,
        most.saturating_add(1),
    )?;
    Ok((named.ends.len() <= most).then_some(named))
}

/// Passes `visit` the stored rows that can satisfy the condition `plan` was made for, in
/// primary-key order. `visit` applies the condition itself. Only an unbudgeted
/// read can substitute a scan of the entire table for many point reads.
pub(super) fn visit_candidate_rows(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    plan: &ScanPlan,
    mut visit: impl FnMut(&[u8], &[u8]) -> Result<()>,
) -> Result<()> {
    let plan = usable_inverted_plan(txn, plan)?;
    let keep = |key: &[u8], value: &[u8]| visit(key, value).map(|()| true);
    let ScanPlan::IndexScan { .. } = plan else {
        return visit_planned_rows(txn, schema, plan, ReadOrder::Forward, None, keep);
    };
    if txn.has_read_budget() && planner::plan_preserves_pk_order(schema, plan) {
        return visit_planned_rows(txn, schema, plan, ReadOrder::Forward, None, keep);
    }
    let Some(batch) = candidate_keys(txn, schema, plan)? else {
        let table = ScanPlan::SeqScan;
        return visit_planned_rows(txn, schema, &table, ReadOrder::Forward, None, keep);
    };
    let cancel = txn.operation_token();
    let keys = sort_vec_unstable_by(batch.keys().collect(), cancel.as_ref(), Ord::cmp)?;
    txn.visit_keys(schema.name.as_bytes(), keys, keep)
}

/// What a row `plan` reads must still pass to satisfy `where_clause`.
/// A phrase may report a position overflow on a row with none of the
/// searched words. A posting intersection would never visit such a row.
/// Legacy indexes lack a count and can also hold terms beyond the limit.
/// REINDEX supplies the count and reconstructs exactly the searchable terms.
pub(super) fn usable_inverted_plan<'a>(
    txn: &mut impl TableRead,
    plan: &'a ScanPlan,
) -> Result<&'a ScanPlan> {
    if let ScanPlan::InvertedScan {
        kind: InvertedKind::Fts { .. },
        idx_table,
        recheck_needed,
        ..
    } = plan
    {
        let count = txn.stored_value(idx_table, FTS_OVERFLOWS)?;
        let Some(count) = count
            .as_deref()
            .and_then(|b| b.try_into().ok())
            .map(u64::from_le_bytes)
        else {
            return Ok(&ScanPlan::SeqScan);
        };
        if *recheck_needed && count != 0 {
            return Ok(&ScanPlan::SeqScan);
        }
    }
    Ok(plan)
}

fn row_filter<'a>(plan: &'a ScanPlan, where_clause: &'a Option<Expr>) -> Option<&'a Expr> {
    if plan.covers_where() {
        return None;
    }
    match plan {
        ScanPlan::PkInList { residual, .. } => residual.as_ref(),
        ScanPlan::InvertedScan {
            recheck_expr,
            recheck_needed,
            ..
        } => recheck_needed.then_some(recheck_expr),
        _ => where_clause.as_ref(),
    }
}

/// The rows a select may stop reading after: how many, counted in the order it returns them
/// in, which is that of `columns` in turn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ScanLimit {
    pub(super) rows: usize,
    pub(super) order: ReadOrder,
    pub(super) columns: Vec<u16>,
}

impl ScanLimit {
    /// Whether `plan` reads its rows in the order the limit counts them in. Rows read in
    /// any other order are all collected before an ORDER BY cuts them.
    fn fits(&self, schema: &TableSchema, plan: &ScanPlan) -> bool {
        planner::plan_sorts_by(schema, plan, &self.columns)
    }
}

/// Whether a read under `limit` takes its rows in the plan's own order, as one under no
/// limit does.
fn reads_forward(limit: Option<&ScanLimit>) -> bool {
    limit.is_none_or(|limit| limit.order == ReadOrder::Forward)
}

/// An index that supplies the order of a page the table cannot give. A covering
/// index can test a plain filter itself. With no filter a short page also pays
/// for a fetch per entry. A filtered page may need many more fetches than
/// matches, so only a bounded probe in the top-k scan can take that route.
pub(super) fn order_scan(
    schema: &TableSchema,
    stmt: &SelectStmt,
    limit: Option<&ScanLimit>,
    table_rows: impl FnOnce() -> Result<u64>,
) -> Result<Option<ScanPlan>> {
    let Some(limit) = limit.filter(|limit| !limit.fits(schema, &ScanPlan::SeqScan)) else {
        return Ok(None);
    };
    let mut scans = planner::order_index_scans(schema, &limit.columns).peekable();
    if scans.peek().is_none() {
        return Ok(None);
    }
    if let Some(expr) = &stmt.where_clause {
        // Keep any plan that can look the condition up directly.
        if !FastPredicate::try_new(expr, schema).is_some_and(|p| p.can_stop_early())
            || !matches!(
                planner::plan_select_inverted(schema, &stmt.where_clause),
                ScanPlan::SeqScan
            )
        {
            return Ok(None);
        }
    }
    let needed = select_columns(schema, stmt);
    let mut fetching = None;
    for scan in scans {
        if covered_index_components(schema, &scan, &needed).is_some() {
            return Ok(Some(scan));
        }
        if stmt.where_clause.is_none() {
            fetching.get_or_insert(scan);
        }
    }
    let Some(scan) = fetching else {
        return Ok(None);
    };
    Ok((limit.rows <= most_keyed_rows(table_rows()?)).then_some(scan))
}

/// The rows `plan` reads that pass `where_clause`, decoded. A `limit` is one that fits the
/// plan.
fn collect_planned_rows(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    where_clause: &Option<Expr>,
    limit: Option<&ScanLimit>,
    plan: &ScanPlan,
    projection: Option<&SelectScanDecoder<'_>>,
) -> Result<Vec<Vec<Value>>> {
    let cancel = txn.operation_token();
    let plan = usable_inverted_plan(txn, plan)?;
    let filter = row_filter(plan, where_clause);
    let order = limit.map_or(ReadOrder::Forward, |limit| limit.order);
    let limit = limit.map(|limit| limit.rows);
    let mut rows = Vec::new();
    visit_planned_rows(txn, schema, plan, order, limit, |key, value| {
        let row = read_scan_row(schema, key, value, filter, projection, cancel.as_ref())?;
        let kept = row.is_some();
        rows.extend(row);
        Ok(kept)
    })?;
    Ok(rows)
}

pub(super) fn collect_rows_with_read(
    rtx: &mut ReadView<'_, '_>,
    table_schema: &TableSchema,
    where_clause: &Option<Expr>,
    limit: Option<&ScanLimit>,
) -> Result<(Vec<Vec<Value>>, bool)> {
    let plan = planner::plan_select_inverted(table_schema, where_clause);
    collect_rows_with_read_planned(rtx, table_schema, where_clause, limit, plan)
}

pub(super) fn collect_rows_with_read_planned(
    rtx: &mut ReadView<'_, '_>,
    table_schema: &TableSchema,
    where_clause: &Option<Expr>,
    limit: Option<&ScanLimit>,
    plan: ScanPlan,
) -> Result<(Vec<Vec<Value>>, bool)> {
    collect_rows_with_read_decoded(rtx, table_schema, where_clause, limit, plan, None)
}

/// The limit of a page and the columns its statement reads, for a page an index may serve
/// from its entries alone: one whose limit ends a read of an index plan.
fn index_page<'l>(
    schema: &TableSchema,
    stmt: &SelectStmt,
    limit: Option<&'l ScanLimit>,
    plan: &ScanPlan,
) -> Option<(&'l ScanLimit, Vec<usize>)> {
    let ScanPlan::IndexScan { .. } = plan else {
        return None;
    };
    let limit = limit.filter(|limit| limit.fits(schema, plan))?;
    Some((limit, select_columns(schema, stmt)))
}

/// Whether `stmt` reads its page from the entries of its plan's index and no row of the
/// table.
pub(super) fn page_is_covered(
    schema: &TableSchema,
    stmt: &SelectStmt,
    limit: Option<&ScanLimit>,
    plan: &ScanPlan,
) -> bool {
    index_page(schema, stmt, limit, plan)
        .is_some_and(|(_, needed)| covered_index_components(schema, plan, &needed).is_some())
}

/// The rows of `stmt`'s page, built from the entries of its plan's index alone, or `None`
/// for a page that needs rows of the table.
fn covered_page_rows(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    stmt: &SelectStmt,
    limit: Option<&ScanLimit>,
    plan: &ScanPlan,
) -> Result<Option<Vec<Vec<Value>>>> {
    let Some((limit, needed)) = index_page(schema, stmt, limit, plan) else {
        return Ok(None);
    };
    // A condition the index plan holds whole needs no test on the rows.
    let condition = match &stmt.where_clause {
        Some(condition) if planner::index_scan_full_cover(schema, condition, plan) => &None,
        condition => condition,
    };
    covered_index_rows(txn, schema, plan, condition, &needed, Some(limit), None)
}

pub(super) fn collect_select_rows_with_read(
    rtx: &mut ReadView<'_, '_>,
    table_schema: &TableSchema,
    stmt: &SelectStmt,
    limit: Option<&ScanLimit>,
    plan: ScanPlan,
) -> Result<(Vec<Vec<Value>>, bool)> {
    let cancel = rtx.cancel_token().cloned();
    let decode_plan = SelectScanDecodePlan::new(table_schema, stmt, cancel.as_ref())?;
    let projection = decode_plan
        .as_ref()
        .map(|plan| plan.bind(table_schema, stmt.where_clause.as_ref()));
    if let Some(rows) = covered_page_rows(rtx, table_schema, stmt, limit, &plan)? {
        return Ok((rows, true));
    }
    collect_rows_with_read_decoded(
        rtx,
        table_schema,
        &stmt.where_clause,
        limit,
        plan,
        projection.as_ref(),
    )
}

pub(super) fn collect_rows_with_read_decoded(
    rtx: &mut ReadView<'_, '_>,
    table_schema: &TableSchema,
    where_clause: &Option<Expr>,
    limit: Option<&ScanLimit>,
    plan: ScanPlan,
    projection: Option<&SelectScanDecoder<'_>>,
) -> Result<(Vec<Vec<Value>>, bool)> {
    if limit.is_some_and(|page| page.rows == 0) {
        return Ok((Vec::new(), true));
    }
    let cancel = rtx.cancel_token().cloned();
    let cancel = cancel.as_ref();
    let lower_name = &table_schema.name;
    let columns = &table_schema.columns;
    let limit = limit.filter(|limit| limit.fits(table_schema, &plan));

    match plan {
        ScanPlan::SeqScan if reads_forward(limit) => {
            let limit = limit.map(|limit| limit.rows);
            let simple_pred = where_clause
                .as_ref()
                .and_then(|expr| try_simple_predicate(expr, table_schema));
            let between_pred = if simple_pred.is_none() {
                where_clause
                    .as_ref()
                    .and_then(|expr| try_between_predicate(expr, table_schema))
            } else {
                None
            };
            let jsonb_pred = if simple_pred.is_none() && between_pred.is_none() {
                where_clause
                    .as_ref()
                    .and_then(|expr| try_jsonb_contains_predicate(expr, table_schema))
            } else {
                None
            };
            let needs_generic_eval = where_clause.is_some()
                && simple_pred.is_none()
                && between_pred.is_none()
                && jsonb_pred.is_none();

            let col_map = needs_generic_eval.then(|| table_schema.column_map());
            let partial_ctx = if needs_generic_eval {
                if let Some(expr) = where_clause.as_ref() {
                    let needed = referenced_columns(expr, columns);
                    if needed.len() < columns.len() {
                        Some(PartialDecodeCtx::new_with_cancel(
                            table_schema,
                            &needed,
                            cancel,
                        )?)
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            };
            let compiled = match (col_map, where_clause.as_ref()) {
                (Some(cm), Some(expr)) => Some(CompiledExpr::compile(expr, cm)),
                _ => None,
            };

            let entry_count = rtx.table_entry_count(lower_name.as_bytes()).unwrap_or(0) as usize;
            let capacity = if where_clause.is_some() {
                entry_count / 4
            } else {
                entry_count
            };
            // A read that ends at a limit keeps no more rows than it.
            let capacity = limit.map_or(capacity, |limit| limit.min(capacity));
            let mut rows = Vec::with_capacity(capacity);
            let mut scan_err: Option<SqlError> = None;

            rtx.table_scan_raw(lower_name.as_bytes(), |key, value| {
                let step = scan_step(
                    table_schema,
                    key,
                    value,
                    compiled.as_ref(),
                    simple_pred.as_ref(),
                    between_pred.as_ref(),
                    jsonb_pred.as_ref(),
                    col_map,
                    partial_ctx.as_ref(),
                    projection,
                    cancel,
                );
                match step {
                    Ok(Some(row)) => rows.push(row),
                    Ok(None) => {}
                    Err(e) => {
                        scan_err = Some(e);
                        return false;
                    }
                }
                limit.is_none_or(|n| rows.len() < n)
            })
            .map_err(SqlError::Storage)?;
            if let Some(e) = scan_err {
                return Err(e);
            }
            Ok((rows, where_clause.is_some()))
        }

        // A plan that names its rows by key or index filters them as it reads, and so does
        // a read of the table from its end.
        planned => {
            collect_planned_rows(rtx, table_schema, where_clause, limit, &planned, projection)
                .map(|rows| (rows, true))
        }
    }
}

fn inverted_intersect_candidates(
    txn: &mut impl TableRead,
    idx_table: &[u8],
    probe_entries: &[Vec<u8>],
) -> Result<Vec<Vec<u8>>> {
    let cancel = txn.operation_token();
    let cancel = cancel.as_ref();
    check_cancel(cancel)?;
    let mut lists: Vec<Vec<Vec<u8>>> = Vec::with_capacity(probe_entries.len());
    for (entry_idx, entry) in probe_entries.iter().enumerate() {
        check_cancel_at(cancel, entry_idx)?;
        let mut prefix = entry.clone();
        prefix.push(0x1F);
        let mut list: Vec<Vec<u8>> = Vec::new();
        txn.scan_range(idx_table, &prefix, None, |key, _value| {
            if !key.starts_with(&prefix) {
                return Ok(false);
            }
            list.push(key[prefix.len()..].to_vec());
            Ok(true)
        })?;
        if list.is_empty() {
            return Ok(Vec::new());
        }
        lists.push(list);
    }
    lists = sort_lists_by_len(lists, cancel)?;
    let mut acc = lists.remove(0);
    for (list_idx, other) in lists.into_iter().enumerate() {
        check_cancel_at(cancel, list_idx)?;
        acc = sorted_intersect(&acc, &other, cancel)?;
        if acc.is_empty() {
            return Ok(acc);
        }
    }
    check_cancel(cancel)?;
    Ok(acc)
}

fn sorted_intersect(
    a: &[Vec<u8>],
    b: &[Vec<u8>],
    cancel: Option<&CancelToken>,
) -> Result<Vec<Vec<u8>>> {
    check_cancel(cancel)?;
    if cancel.is_none() {
        return Ok(sorted_intersect_unchecked(a, b));
    }
    let mut out = Vec::with_capacity(a.len().min(b.len()));
    let (mut i, mut j) = (0usize, 0usize);
    let mut comparisons = 0usize;
    while i < a.len() && j < b.len() {
        check_cancel_at(cancel, comparisons)?;
        comparisons += 1;
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Equal => {
                out.push(a[i].clone());
                i += 1;
                j += 1;
            }
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
        }
    }
    check_cancel(cancel)?;
    Ok(out)
}

fn sorted_intersect_unchecked(a: &[Vec<u8>], b: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut out = Vec::with_capacity(a.len().min(b.len()));
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Equal => {
                out.push(a[i].clone());
                i += 1;
                j += 1;
            }
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
        }
    }
    out
}

pub(super) fn collect_rows_write(
    wtx: &mut WriteTxn<'_>,
    table_schema: &TableSchema,
    where_clause: &Option<Expr>,
    limit: Option<&ScanLimit>,
) -> Result<(Vec<Vec<Value>>, bool)> {
    let plan = planner::plan_select(table_schema, where_clause);
    collect_rows_write_decoded(wtx, table_schema, where_clause, limit, plan, None)
}

pub(super) fn collect_select_rows_write(
    wtx: &mut WriteTxn<'_>,
    table_schema: &TableSchema,
    stmt: &SelectStmt,
    limit: Option<&ScanLimit>,
    plan: ScanPlan,
) -> Result<(Vec<Vec<Value>>, bool)> {
    let cancel = wtx.cancel_token().cloned();
    let decode_plan = SelectScanDecodePlan::new(table_schema, stmt, cancel.as_ref())?;
    let projection = decode_plan
        .as_ref()
        .map(|plan| plan.bind(table_schema, stmt.where_clause.as_ref()));
    if let Some(rows) = covered_page_rows(wtx, table_schema, stmt, limit, &plan)? {
        return Ok((rows, true));
    }
    collect_rows_write_decoded(
        wtx,
        table_schema,
        &stmt.where_clause,
        limit,
        plan,
        projection.as_ref(),
    )
}

pub(super) fn collect_rows_write_decoded(
    wtx: &mut WriteTxn<'_>,
    table_schema: &TableSchema,
    where_clause: &Option<Expr>,
    limit: Option<&ScanLimit>,
    plan: ScanPlan,
    projection: Option<&SelectScanDecoder<'_>>,
) -> Result<(Vec<Vec<Value>>, bool)> {
    if limit.is_some_and(|page| page.rows == 0) {
        return Ok((Vec::new(), true));
    }
    let cancel = wtx.cancel_token().cloned();
    let cancel = cancel.as_ref();
    let lower_name = &table_schema.name;
    let columns = &table_schema.columns;
    let decode =
        |key: &[u8], value: &[u8]| decode_full_row_with_cancel(table_schema, key, value, cancel);
    let limit = limit.filter(|limit| limit.fits(table_schema, &plan));

    match plan {
        ScanPlan::SeqScan if reads_forward(limit) => {
            let limit = limit.map(|limit| limit.rows);
            if let Some(projection) = projection {
                let fast_pred = where_clause
                    .as_ref()
                    .and_then(|expr| FastPredicate::try_new(expr, table_schema));
                let mut rows = Vec::new();
                let mut scan_err = None;
                wtx.table_scan_from(lower_name.as_bytes(), b"", |key, value| {
                    let result = match &fast_pred {
                        Some(pred) => pred.matches_raw(key, value).and_then(|matched| {
                            if matched {
                                projection.read(key, value, None, cancel)
                            } else {
                                Ok(None)
                            }
                        }),
                        None => projection.read(key, value, where_clause.as_ref(), cancel),
                    };
                    match result {
                        Ok(Some(row)) => rows.push(row),
                        Ok(None) => {}
                        Err(error) => scan_err = Some(error),
                    }
                    Ok(scan_err.is_none() && limit.is_none_or(|n| rows.len() < n))
                })
                .map_err(SqlError::Storage)?;
                if let Some(error) = scan_err {
                    return Err(error);
                }
                return Ok((rows, where_clause.is_some()));
            }
            let simple_pred = where_clause
                .as_ref()
                .and_then(|expr| try_simple_predicate(expr, table_schema));

            if let Some(ref pred) = simple_pred {
                let mut rows = Vec::new();
                let mut scan_err: Option<SqlError> = None;
                wtx.table_scan_from(lower_name.as_bytes(), b"", |key, value| {
                    match pred.matches_raw(key, value) {
                        Ok(true) => match decode(key, value) {
                            Ok(row) => rows.push(row),
                            Err(e) => scan_err = Some(e),
                        },
                        Ok(false) => {}
                        Err(e) => scan_err = Some(e),
                    }
                    let keep_going = scan_err.is_none() && limit.is_none_or(|n| rows.len() < n);
                    Ok(keep_going)
                })
                .map_err(SqlError::Storage)?;
                if let Some(e) = scan_err {
                    return Err(e);
                }
                return Ok((rows, true));
            }

            let mut rows = Vec::new();
            let mut scan_err: Option<SqlError> = None;

            let col_map = table_schema.column_map();
            let partial_ctx = if let Some(expr) = where_clause.as_ref() {
                let needed = referenced_columns(expr, columns);
                if needed.len() < columns.len() {
                    Some(PartialDecodeCtx::new_with_cancel(
                        table_schema,
                        &needed,
                        cancel,
                    )?)
                } else {
                    None
                }
            } else {
                None
            };

            wtx.table_scan_from(lower_name.as_bytes(), b"", |key, value| {
                match (&where_clause, &partial_ctx) {
                    (Some(expr), Some(ctx)) => match ctx.decode_with_cancel(key, value, cancel) {
                        Ok(partial) => match eval_expr(
                            expr,
                            &EvalCtx::new(col_map, &partial).with_cancel(cancel),
                        ) {
                            Ok(val) if is_truthy(&val) => {
                                match ctx.complete_with_cancel(partial, key, value, cancel) {
                                    Ok(row) => rows.push(row),
                                    Err(e) => scan_err = Some(e),
                                }
                            }
                            Err(e) => scan_err = Some(e),
                            _ => {}
                        },
                        Err(e) => scan_err = Some(e),
                    },
                    (Some(expr), None) => match decode(key, value) {
                        Ok(row) => {
                            match eval_expr(expr, &EvalCtx::new(col_map, &row).with_cancel(cancel))
                            {
                                Ok(val) if is_truthy(&val) => rows.push(row),
                                Err(e) => scan_err = Some(e),
                                _ => {}
                            }
                        }
                        Err(e) => scan_err = Some(e),
                    },
                    _ => match decode(key, value) {
                        Ok(row) => rows.push(row),
                        Err(e) => scan_err = Some(e),
                    },
                }
                let keep_going = scan_err.is_none() && limit.is_none_or(|n| rows.len() < n);
                Ok(keep_going)
            })
            .map_err(SqlError::Storage)?;
            if let Some(e) = scan_err {
                return Err(e);
            }
            Ok((rows, where_clause.is_some()))
        }

        // A plan that names its rows by key or index filters them as it reads, and so does
        // a read of the table from its end.
        planned => {
            collect_planned_rows(wtx, table_schema, where_clause, limit, &planned, projection)
                .map(|rows| (rows, true))
        }
    }
}

/// A condition as a reader tests it on stored rows: on a row's bytes when the condition
/// has that form, and otherwise on the columns it reads, decoded.
pub(super) struct StoredCondition {
    bytes: Option<FastPredicate>,
    /// Decodes the columns the condition reads. `None` when the bytes answer it or it
    /// reads every column.
    columns: Option<PartialDecodeCtx>,
}

impl StoredCondition {
    pub(super) fn new(
        condition: Option<&Expr>,
        schema: &TableSchema,
        cancel: Option<&CancelToken>,
    ) -> Result<Self> {
        let bytes = condition.and_then(|condition| FastPredicate::try_new(condition, schema));
        let columns = match condition {
            Some(condition) if bytes.is_none() => {
                let needed = referenced_columns(condition, &schema.columns);
                (needed.len() < schema.columns.len())
                    .then(|| PartialDecodeCtx::new_with_cancel(schema, &needed, cancel))
                    .transpose()?
            }
            _ => None,
        };
        Ok(Self { bytes, columns })
    }

    /// The test of `condition` on the stored rows of `schema`: the condition this was made
    /// for, or none for rows that need no test.
    pub(super) fn on<'a>(
        &'a self,
        schema: &'a TableSchema,
        condition: Option<&'a Expr>,
        cancel: Option<&'a CancelToken>,
    ) -> RowTest<'a> {
        RowTest {
            stored: self,
            schema,
            col_map: schema.column_map(),
            condition,
            cancel,
        }
    }
}

/// A stored condition bound to the rows of one read.
pub(super) struct RowTest<'a> {
    stored: &'a StoredCondition,
    schema: &'a TableSchema,
    col_map: &'a ColumnMap,
    condition: Option<&'a Expr>,
    cancel: Option<&'a CancelToken>,
}

impl RowTest<'_> {
    pub(super) fn passes(&self, key: &[u8], value: &[u8]) -> Result<bool> {
        match (self.condition, &self.stored.bytes) {
            (None, _) => Ok(true),
            (Some(_), Some(predicate)) => predicate.matches_raw(key, value),
            (Some(condition), None) => {
                let row = match &self.stored.columns {
                    Some(columns) => columns.decode_with_cancel(key, value, self.cancel)?,
                    None => decode_full_row_with_cancel(self.schema, key, value, self.cancel)?,
                };
                let ctx = EvalCtx::new(self.col_map, &row).with_cancel(self.cancel);
                Ok(is_truthy(&eval_expr(condition, &ctx)?))
            }
        }
    }
}

/// Visits the stored rows `plan` names that pass `where_clause`, the condition the plan was
/// made for. A row is tested as it is read, so one that fails costs no copy and no more
/// decoding than its test.
fn visit_passing_rows(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    plan: &ScanPlan,
    where_clause: &Option<Expr>,
    mut visit: impl FnMut(&[u8], &[u8]) -> Result<()>,
) -> Result<()> {
    let cancel = txn.operation_token();
    let cancel = cancel.as_ref();
    let plan = usable_inverted_plan(txn, plan)?;
    let condition = row_filter(plan, where_clause);
    let stored = StoredCondition::new(condition, schema, cancel)?;
    let test = stored.on(schema, condition, cancel);
    visit_planned_rows(txn, schema, plan, ReadOrder::Forward, None, |key, value| {
        if test.passes(key, value)? {
            visit(key, value)?;
        }
        Ok(true)
    })
}

/// Copies into `rows` the stored rows `plan` names that pass `where_clause`, each as its
/// key and value.
pub(super) fn copy_passing_rows(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    plan: &ScanPlan,
    where_clause: &Option<Expr>,
    rows: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<()> {
    visit_passing_rows(txn, schema, plan, where_clause, |key, value| {
        rows.push((key.to_vec(), value.to_vec()));
        Ok(())
    })
}

/// The rows of the table that pass `where_clause`, each as its key and its decoded row.
pub(super) fn collect_keyed_rows_write(
    wtx: &mut WriteTxn<'_>,
    table_schema: &TableSchema,
    where_clause: &Option<Expr>,
) -> Result<Vec<(Vec<u8>, Vec<Value>)>> {
    let cancel = wtx.cancel_token().cloned();
    let cancel = cancel.as_ref();
    let plan = planner::plan_select(table_schema, where_clause);
    let mut rows = Vec::new();
    visit_passing_rows(wtx, table_schema, &plan, where_clause, |key, value| {
        let row = decode_full_row_with_cancel(table_schema, key, value, cancel)?;
        rows.push((key.to_vec(), row));
        Ok(())
    })?;
    Ok(rows)
}

pub(super) enum FastPredicate {
    Simple(SimplePredicate),
    Between(BetweenPredicate),
}

impl FastPredicate {
    /// Skipping the tail must not suppress an overflow in the filter.
    pub(super) fn can_stop_early(&self) -> bool {
        !matches!(self, Self::Simple(p) if p.arithmetic.is_some())
    }

    pub(super) fn try_new(expr: &Expr, schema: &TableSchema) -> Option<Self> {
        try_simple_predicate(expr, schema)
            .map(Self::Simple)
            .or_else(|| try_between_predicate(expr, schema).map(Self::Between))
    }

    pub(super) fn matches_raw(&self, key: &[u8], value: &[u8]) -> Result<bool> {
        match self {
            Self::Simple(predicate) => predicate.matches_raw(key, value),
            Self::Between(predicate) => predicate.matches_raw(key, value),
        }
    }
}

pub(super) struct SimplePredicate {
    is_pk: bool,
    pk_pos: usize,
    nonpk_idx: usize,
    op: BinOp,
    literal: Value,
    arithmetic: Option<Box<ArithmeticTransform>>,
    num_pk_cols: usize,
    default_val: Option<Value>,
}

struct ArithmeticTransform {
    op: BinOp,
    offset: Value,
    comparison_reversed: bool,
}

impl SimplePredicate {
    pub(super) fn matches_raw(&self, key: &[u8], value: &[u8]) -> Result<bool> {
        if self.is_pk {
            if self.num_pk_cols == 1 {
                return self.matches_value(&decode_key_value(key)?.0);
            }
            let pk = decode_composite_key(key, self.num_pk_cols)?;
            return self.matches_value(&pk[self.pk_pos]);
        }
        match decode_stored_column_raw(value, self.nonpk_idx)? {
            Some(raw) if self.arithmetic.is_none() => raw_matches_op(&raw, self.op, &self.literal),
            Some(raw) => self.matches_value(&raw.to_value()?),
            None => self.matches_value(self.default_val.as_ref().unwrap_or(&Value::Null)),
        }
    }

    fn matches_value(&self, value: &Value) -> Result<bool> {
        let Some(arithmetic) = self.arithmetic.as_deref() else {
            return Ok(raw_matches_op_value(value, self.op, &self.literal));
        };
        let computed = eval_binary_op_public(value, arithmetic.op, &arithmetic.offset)?;
        let result = if arithmetic.comparison_reversed {
            eval_binary_op_public(&self.literal, self.op, &computed)?
        } else {
            eval_binary_op_public(&computed, self.op, &self.literal)?
        };
        Ok(is_truthy(&result))
    }
}

/// Single-column `BETWEEN` compiled into raw-bytes comparisons.
pub(super) struct BetweenPredicate {
    is_pk: bool,
    pk_pos: usize,
    nonpk_idx: usize,
    low: Value,
    high: Value,
    negated: bool,
    num_pk_cols: usize,
    default_val: Option<Value>,
}

impl BetweenPredicate {
    pub(super) fn matches_raw(&self, key: &[u8], value: &[u8]) -> Result<bool> {
        if self.is_pk {
            if self.num_pk_cols == 1 {
                return Ok(self.matches_value(&decode_key_value(key)?.0));
            }
            let pk = decode_composite_key(key, self.num_pk_cols)?;
            return Ok(self.matches_value(&pk[self.pk_pos]));
        }
        let Some(raw) = decode_stored_column_raw(value, self.nonpk_idx)? else {
            return Ok(self
                .default_val
                .as_ref()
                .is_some_and(|default| self.matches_value(default)));
        };
        if matches!(raw, RawColumn::Null) {
            return Ok(false);
        }
        let ge = raw_matches_op(&raw, BinOp::GtEq, &self.low)?;
        let le = raw_matches_op(&raw, BinOp::LtEq, &self.high)?;
        let in_range = ge && le;
        Ok(if self.negated { !in_range } else { in_range })
    }

    fn matches_value(&self, value: &Value) -> bool {
        if value.is_null() {
            return false;
        }
        let in_range = raw_matches_op_value(value, BinOp::GtEq, &self.low)
            && raw_matches_op_value(value, BinOp::LtEq, &self.high);
        if self.negated {
            !in_range
        } else {
            in_range
        }
    }
}

pub(super) fn try_between_predicate(expr: &Expr, schema: &TableSchema) -> Option<BetweenPredicate> {
    let (col_name, low, high, negated) = match expr {
        Expr::Between {
            expr: col_expr,
            low,
            high,
            negated,
        } => match (col_expr.as_ref(), low.as_ref(), high.as_ref()) {
            (Expr::Column(name), Expr::Literal(lo), Expr::Literal(hi)) => {
                (name.as_str(), lo.clone(), hi.clone(), *negated)
            }
            _ => return None,
        },
        _ => return None,
    };

    let col_idx = schema.column_index(col_name)?;
    if matches!(
        schema.columns[col_idx].generated_kind,
        Some(crate::parser::GeneratedKind::Virtual)
    ) {
        return None;
    }
    if schema.columns[col_idx].collation != Collation::Binary {
        return None;
    }

    // Coerce TEXT/INTEGER bounds to the column's temporal type for same-typed compare.
    let col_type = schema.columns[col_idx].data_type;
    let coerce_bound = |v: Value| -> Option<Value> {
        if matches!(
            col_type,
            DataType::Date | DataType::Time | DataType::Timestamp | DataType::Interval
        ) && matches!(v, Value::Text(_) | Value::Integer(_))
        {
            v.coerce_into(col_type)
        } else {
            Some(v)
        }
    };
    let low = coerce_bound(low)?;
    let high = coerce_bound(high)?;
    if !raw_comparison_supported(col_type, &low) || !raw_comparison_supported(col_type, &high) {
        return None;
    }

    let non_pk = schema.non_pk_indices();

    if let Some(pk_pos) = schema
        .primary_key_columns
        .iter()
        .position(|&i| i as usize == col_idx)
    {
        Some(BetweenPredicate {
            is_pk: true,
            pk_pos,
            nonpk_idx: 0,
            low,
            high,
            negated,
            num_pk_cols: schema.primary_key_columns.len(),
            default_val: None,
        })
    } else {
        let nonpk_order = non_pk.iter().position(|&i| i == col_idx)?;
        let nonpk_idx = schema.encoding_positions()[nonpk_order] as usize;
        let default_val =
            try_cached_column_default(&schema.columns[col_idx], schema.is_strict(), None)?;
        Some(BetweenPredicate {
            is_pk: false,
            pk_pos: 0,
            nonpk_idx,
            low,
            high,
            negated,
            num_pk_cols: schema.primary_key_columns.len(),
            default_val,
        })
    }
}

pub(super) fn try_simple_predicate(expr: &Expr, schema: &TableSchema) -> Option<SimplePredicate> {
    // These raw predicates are constructed for one execution, never retained in
    // a compiled plan. Bind only a parameter value, not an arbitrary expression;
    // an absent/unsupported binding leaves evaluation to the ordinary path.
    let (operand, mut op, literal, reversed) = match expr {
        Expr::BinaryOp { left, op, right } => match (left.as_ref(), right.as_ref()) {
            (operand, Expr::Literal(lit)) => (operand, *op, lit.clone(), false),
            (Expr::Literal(lit), operand) => (operand, *op, lit.clone(), true),
            (operand, Expr::Parameter(index)) => (
                operand,
                *op,
                crate::eval::resolve_scoped_param(*index).ok()?,
                false,
            ),
            (Expr::Parameter(index), operand) => (
                operand,
                *op,
                crate::eval::resolve_scoped_param(*index).ok()?,
                true,
            ),
            _ => return None,
        },
        _ => return None,
    };

    if !matches!(
        op,
        BinOp::Eq | BinOp::NotEq | BinOp::Lt | BinOp::Gt | BinOp::LtEq | BinOp::GtEq
    ) {
        return None;
    }

    let (col_name, arithmetic) = match operand {
        Expr::Column(name) => (name.as_str(), None),
        Expr::BinaryOp { left, op, right } if matches!(op, BinOp::Add | BinOp::Sub) => {
            let (Expr::Column(name), Expr::Literal(offset)) = (left.as_ref(), right.as_ref())
            else {
                return None;
            };
            (
                name.as_str(),
                Some(Box::new(ArithmeticTransform {
                    op: *op,
                    offset: offset.clone(),
                    comparison_reversed: reversed,
                })),
            )
        }
        _ => return None,
    };

    let col_idx = schema.column_index(col_name)?;
    if matches!(
        schema.columns[col_idx].generated_kind,
        Some(crate::parser::GeneratedKind::Virtual)
    ) {
        return None;
    }
    if schema.columns[col_idx].collation != Collation::Binary {
        return None;
    }

    let col_type = schema.columns[col_idx].data_type;
    let literal = if arithmetic.is_some() {
        if !matches!(
            col_type,
            DataType::Integer
                | DataType::Real
                | DataType::Date
                | DataType::Time
                | DataType::Timestamp
        ) {
            return None;
        }
        literal
    } else {
        if reversed {
            op = flip_cmp_op(op)?;
        }
        let literal = if matches!(
            col_type,
            DataType::Date | DataType::Time | DataType::Timestamp | DataType::Interval
        ) && matches!(literal, Value::Text(_) | Value::Integer(_))
        {
            literal.coerce_into(col_type)?
        } else {
            literal
        };
        if !raw_comparison_supported(col_type, &literal) {
            return None;
        }
        literal
    };
    let non_pk = schema.non_pk_indices();

    if let Some(pk_pos) = schema
        .primary_key_columns
        .iter()
        .position(|&i| i as usize == col_idx)
    {
        Some(SimplePredicate {
            is_pk: true,
            pk_pos,
            nonpk_idx: 0,
            op,
            literal,
            arithmetic,
            num_pk_cols: schema.primary_key_columns.len(),
            default_val: None,
        })
    } else {
        let nonpk_order = non_pk.iter().position(|&i| i == col_idx)?;
        let nonpk_idx = schema.encoding_positions()[nonpk_order] as usize;
        let default_val =
            try_cached_column_default(&schema.columns[col_idx], schema.is_strict(), None)?;
        if arithmetic.is_some()
            && default_val.as_ref().is_some_and(|value| {
                !matches!(
                    value,
                    Value::Null
                        | Value::Integer(_)
                        | Value::Real(_)
                        | Value::Date(_)
                        | Value::Time(_)
                        | Value::Timestamp(_)
                        | Value::Interval { .. }
                )
            })
        {
            return None;
        }
        Some(SimplePredicate {
            is_pk: false,
            pk_pos: 0,
            nonpk_idx,
            op,
            literal,
            arithmetic,
            num_pk_cols: schema.primary_key_columns.len(),
            default_val,
        })
    }
}

pub(super) struct JsonbContainsPredicate<'a> {
    nonpk_idx: usize,
    literal: std::sync::Arc<[u8]>,
    expr: &'a Expr,
}

impl JsonbContainsPredicate<'_> {
    /// None requests ordinary row materialization; it is not SQL NULL.
    pub(super) fn matches_raw(
        &self,
        value: &[u8],
        cancel: Option<&CancelToken>,
    ) -> Result<Option<bool>> {
        match decode_stored_column_raw(value, self.nonpk_idx)? {
            Some(RawColumn::Jsonb(bytes)) => {
                crate::json::jsonb_contains_bytes_with_cancel(bytes, &self.literal, cancel)
                    .map(Some)
            }
            Some(RawColumn::Null) => Ok(Some(false)),
            _ => Ok(None),
        }
    }
}

pub(super) fn try_jsonb_contains_predicate<'a>(
    expr: &'a Expr,
    schema: &TableSchema,
) -> Option<JsonbContainsPredicate<'a>> {
    let (col_name, lit_expr) = match expr {
        Expr::BinaryOp {
            left,
            op: BinOp::JsonContains,
            right,
        } => match left.as_ref() {
            Expr::Column(name) => (name.as_str(), right.as_ref()),
            _ => return None,
        },
        _ => return None,
    };
    let col_idx = schema.column_index(col_name)?;
    if schema.columns[col_idx].data_type != DataType::Jsonb {
        return None;
    }
    if matches!(
        schema.columns[col_idx].generated_kind,
        Some(crate::parser::GeneratedKind::Virtual)
    ) {
        return None;
    }
    let nonpk_order = schema.non_pk_indices().iter().position(|&i| i == col_idx)?;
    let nonpk_idx = schema.encoding_positions()[nonpk_order] as usize;
    // Successful evaluation without a row alone does not prove that an
    // expression may be evaluated once. Reuse the planner's shared proof.
    if !crate::eval::is_statement_constant(lit_expr) {
        return None;
    }
    let literal = match eval_const_expr(lit_expr).ok()? {
        Value::Jsonb(b) => b,
        _ => return None,
    };
    Some(JsonbContainsPredicate {
        nonpk_idx,
        literal,
        expr,
    })
}

pub(super) fn flip_cmp_op(op: BinOp) -> Option<BinOp> {
    match op {
        BinOp::Eq => Some(BinOp::Eq),
        BinOp::NotEq => Some(BinOp::NotEq),
        BinOp::Lt => Some(BinOp::Gt),
        BinOp::Gt => Some(BinOp::Lt),
        BinOp::LtEq => Some(BinOp::GtEq),
        BinOp::GtEq => Some(BinOp::LtEq),
        _ => None,
    }
}

fn raw_comparison_supported(column_type: DataType, literal: &Value) -> bool {
    if literal.is_null() || matches!(column_type, DataType::Interval | DataType::Vector { .. }) {
        return false;
    }
    let literal_type = literal.data_type();
    column_type == literal_type
        || (matches!(column_type, DataType::Integer | DataType::Real)
            && matches!(literal_type, DataType::Integer | DataType::Real))
}

pub(super) fn raw_matches_op(raw: &RawColumn, op: BinOp, literal: &Value) -> Result<bool> {
    if matches!(raw, RawColumn::Null) || literal.is_null() {
        return Ok(false);
    }
    // Keep mixed numeric and NaN comparisons identical to expression evaluation.
    match raw {
        RawColumn::Integer(value) => {
            return Ok(raw_matches_op_value(&Value::Integer(*value), op, literal));
        }
        RawColumn::Real(value) => {
            return Ok(raw_matches_op_value(&Value::Real(*value), op, literal));
        }
        _ => {}
    }
    Ok(match op {
        BinOp::Eq => raw.eq_value(literal)?,
        BinOp::NotEq => !raw.eq_value(literal)?,
        BinOp::Lt => raw.cmp_value(literal)? == Some(std::cmp::Ordering::Less),
        BinOp::Gt => raw.cmp_value(literal)? == Some(std::cmp::Ordering::Greater),
        BinOp::LtEq => raw
            .cmp_value(literal)?
            .is_some_and(|o| o != std::cmp::Ordering::Greater),
        BinOp::GtEq => raw
            .cmp_value(literal)?
            .is_some_and(|o| o != std::cmp::Ordering::Less),
        _ => false,
    })
}

pub(super) fn raw_matches_op_value(val: &Value, op: BinOp, literal: &Value) -> bool {
    if val.is_null() || literal.is_null() {
        return false;
    }
    // Decoded keys and missing-column defaults must compare arrays just as
    // stored RawColumn arrays and the expression evaluator do: recursively in
    // SQL order, including intervals by length rather than physical fields.
    if let (Value::Array(_), Value::Array(_)) = (val, literal) {
        let order = val.sql_cmp(literal);
        return match op {
            BinOp::Eq => order.is_eq(),
            BinOp::NotEq => order.is_ne(),
            BinOp::Lt => order.is_lt(),
            BinOp::Gt => order.is_gt(),
            BinOp::LtEq => order.is_le(),
            BinOp::GtEq => order.is_ge(),
            _ => false,
        };
    }
    match op {
        BinOp::Eq => val == literal,
        BinOp::NotEq => val != literal,
        BinOp::Lt => val < literal,
        BinOp::Gt => val > literal,
        BinOp::LtEq => val <= literal,
        BinOp::GtEq => val >= literal,
        _ => false,
    }
}

#[cfg(test)]
#[path = "scan_tests.rs"]
mod tests;
