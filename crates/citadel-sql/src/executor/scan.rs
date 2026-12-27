use citadel::CancelToken;
use citadel_core::Result as StorageResult;
use citadel_txn::read_txn::ReadView;
use citadel_txn::write_txn::WriteTxn;

use crate::encoding::encode_composite_key;
use crate::error::{Result, SqlError};
use crate::eval::{holds, ColumnMap, CompiledExpr, EvalCtx};
use crate::parser::*;
use crate::planner::{self, ScanPlan};
use crate::types::*;

use super::helpers::*;

mod bounds;
mod condition;
mod either_case;
mod index;
pub(super) use bounds::KeyRanges;
use condition::Expression;
pub(super) use condition::{Condition, RowRead};
use either_case::EitherCase;
use index::IndexKeyBatch;
pub(super) use index::{covered_index_components, covered_index_rows, IndexEntries};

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
    fn visit_keys(
        &mut self,
        table: &[u8],
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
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

    fn visit_keys(
        &mut self,
        table: &[u8],
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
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

    fn visit_keys(
        &mut self,
        table: &[u8],
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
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

/// Owned expression/decode metadata, reusable for a compiled schema generation.
pub(super) struct SelectScanDecodePlan {
    output: PartialDecodeCtx,
    predicate: Option<PredicateDecode>,
}

pub(super) struct SelectScanDecoder<'a> {
    plan: &'a SelectScanDecodePlan,
    col_map: &'a ColumnMap,
}

struct PredicateDecode {
    input: PartialDecodeCtx,
    remaining: PartialDecodeCtx,
}

impl PredicateDecode {
    /// For rows that are tested on the columns `read` and then have those of `output`.
    fn new(
        schema: &TableSchema,
        read: &[usize],
        output: &[usize],
        cancel: Option<&CancelToken>,
    ) -> Result<Self> {
        let input = PartialDecodeCtx::new_with_cancel(schema, read, cancel)?;
        let remaining = PartialDecodeCtx::new(schema, output).remaining_after(&input);
        Ok(Self { input, remaining })
    }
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
                let read = schema.column_map().read_by(expr);
                let input = PartialDecodeCtx::new_with_cancel(schema, &read, cancel)?;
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
        let read = filter.map(|filter| schema.column_map().read_by(filter));
        let predicate = read
            .map(|read| PredicateDecode::new(schema, &read, needed, cancel))
            .transpose()?;
        Ok(Self { output, predicate })
    }

    pub(super) fn bind<'a>(&'a self, schema: &'a TableSchema) -> SelectScanDecoder<'a> {
        SelectScanDecoder {
            plan: self,
            col_map: schema.column_map(),
        }
    }
}

impl SelectScanDecoder<'_> {
    fn read(
        &self,
        key: &[u8],
        value: &[u8],
        filter: Option<&CompiledExpr<'_>>,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<Vec<Value>>> {
        if let Some(condition) = filter {
            let predicate = self
                .plan
                .predicate
                .as_ref()
                .expect("scan filter has a decode plan");
            let mut row = predicate.input.decode_with_cancel(key, value, cancel)?;
            let ctx = EvalCtx::new(self.col_map, &row).with_cancel(cancel);
            if !holds(&condition.eval(&ctx)?)? {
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

/// Makes the rows of a read from the stored ones that pass its condition.
struct ScanReader<'a> {
    schema: &'a TableSchema,
    projection: Option<&'a SelectScanDecoder<'a>>,
    /// What a stored row is tested for before any of it is decoded.
    stored: Option<Condition<'a>>,
    /// What is left for the columns that it reads, which stay in the row.
    decoded: Option<Box<Expression<'a>>>,
    /// Decodes the other columns of a row that keeps those, unless a projection does.
    rest: Option<PartialDecodeCtx>,
    cancel: Option<&'a CancelToken>,
}

impl<'a> ScanReader<'a> {
    fn new(
        schema: &'a TableSchema,
        condition: Option<&'a Expr>,
        projection: Option<&'a SelectScanDecoder<'a>>,
        cancel: Option<&'a CancelToken>,
    ) -> Result<Self> {
        let condition = condition
            .map(|condition| Condition::new(condition, schema, cancel))
            .transpose()?;
        let (stored, decoded) = condition.map_or((None, None), Condition::split_expression);
        let completed = decoded.as_ref().filter(|_| projection.is_none());
        let rest = completed.and_then(|expression| expression.rest_of_row(schema));
        Ok(Self {
            schema,
            projection,
            stored,
            decoded,
            rest,
            cancel,
        })
    }

    /// The row of an entry, or `None` for one that fails the condition.
    fn read(&self, key: &[u8], value: &[u8]) -> Result<Option<Vec<Value>>> {
        let mut row = RowRead::new(self.schema, key, value, self.cancel);
        if let Some(condition) = &self.stored {
            match condition.evaluate(&mut row)? {
                Some(true) => {}
                Some(false) => return Ok(None),
                None => {
                    // NULL AND expr never passes, but expr must still run.
                    if let Some(tail) = &self.decoded {
                        tail.evaluate(&row)?;
                    }
                    return Ok(None);
                }
            }
        }
        row.project(self.projection, self.decoded.as_deref(), self.rest.as_ref())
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
        ranges: &KeyRanges,
        order: ReadOrder,
    ) -> Result<()> {
        for range in ranges.iter(order) {
            let (first, end) = (range.first.as_slice(), range.end.as_deref());
            match order {
                ReadOrder::Forward => {
                    txn.scan_range(table, first, end, |key, value| self.offer(key, value))?
                }
                ReadOrder::Backward => {
                    txn.scan_back(table, first, end, |key, value| self.offer(key, value))?
                }
            }
            if self.left == Some(0) {
                break;
            }
        }
        Ok(())
    }

    /// Only produce keys until the page is full. A single traversal can
    /// serve adjacent keys from the same leaf without copying their values.
    fn offer_keys(
        &mut self,
        txn: &mut impl TableRead,
        table: &[u8],
        keys: impl DoubleEndedIterator<Item = impl AsRef<[u8]>>,
        order: ReadOrder,
    ) -> Result<()> {
        let visit = |key: &[u8], value: &[u8]| self.offer(key, value);
        match order {
            ReadOrder::Forward => txn.visit_keys(table, keys, visit),
            ReadOrder::Backward => txn.visit_keys(table, keys.rev(), visit),
        }
    }
}

/// Visits the stored rows `plan` reads of its table, each as its key and value, in the
/// plan's order or, backward, from its last row to its first. `keep` answers whether it kept
/// the row, and the read ends once it has kept `limit` rows. A list in
/// `condition` can narrow the seeks. The caller still tests the predicate.
pub(super) fn visit_planned_rows(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    plan: &ScanPlan,
    condition: Option<&Expr>,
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
            txn.visit_keys(table, [encode_composite_key(pk_values)], |key, value| {
                rows.offer(key, value)
            })?;
        }
        (ScanPlan::PkInList { keys, .. }, order) => {
            let keys = keys
                .iter()
                .map(|key| encode_composite_key(std::slice::from_ref(key)));
            rows.offer_keys(txn, table, keys, order)?;
        }
        (
            ScanPlan::PkPrefixScan {
                prefix,
                prefix_values,
                range_conds,
            },
            order,
        ) => {
            if let Some(keys) = planner::list_probe_keys(schema, plan, condition) {
                if prefix_values.len() + 1 == schema.primary_key_columns.len() {
                    rows.offer_keys(txn, table, keys.into_iter(), order)?;
                } else {
                    rows.offer_range(txn, table, &KeyRanges::prefixes(keys), order)?;
                }
            } else {
                rows.offer_range(txn, table, &KeyRanges::new(prefix, range_conds), order)?;
            }
        }
        (ScanPlan::PkRangeScan { range_conds, .. }, order) => {
            let ranges = KeyRanges::new(&[], range_conds);
            let text = condition.and_then(|condition| EitherCase::of(schema, plan, condition));
            let Some(text) = text else {
                return rows.offer_range(txn, table, &ranges, order);
            };
            for range in ranges.iter(order) {
                let bounds = (range.first.as_slice(), range.end.as_deref());
                text.scan(txn, table, bounds, order, |key, value| {
                    rows.offer(key, value)
                })?;
            }
        }
        (ScanPlan::IndexScan { .. }, order) => {
            let mut entries = IndexEntries::new(schema, plan, condition);
            let mut batch = IndexKeyBatch::default();
            let budgeted = txn.has_read_budget();
            let mut size = limit
                .unwrap_or(INDEX_KEY_BATCH_SIZE)
                .min(INDEX_KEY_BATCH_SIZE);
            loop {
                let before = rows.left;
                let full = entries.next_keys(txn, order, size, &mut batch)?;
                txn.visit_keys(table, batch.keys(), |key, value| rows.offer(key, value))?;
                if rows.left == Some(0) || !full {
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
            rows.offer_keys(txn, table, candidates.iter(), order)?;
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
        let batch =
            IndexEntries::new(schema, &self.plan, None).first_keys(txn, order, self.entries)?;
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
    condition: Option<&Expr>,
) -> Result<Option<IndexKeyBatch>> {
    let most = if txn.has_read_budget() {
        usize::MAX
    } else {
        most_keyed_rows(txn.row_count(schema.name.as_bytes())?)
    };
    let named = IndexEntries::new(schema, plan, condition).first_keys(
        txn,
        ReadOrder::Forward,
        most.saturating_add(1),
    )?;
    Ok((named.len() <= most).then_some(named))
}

/// Passes `visit` the stored rows that can satisfy the condition `plan` was made for, in
/// primary-key order, each with whether it does. `test` is that condition. Only an
/// unbudgeted read can substitute a scan of the entire table for many point reads.
pub(super) fn visit_candidate_rows(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    plan: &ScanPlan,
    test: RowTest<'_>,
    mut visit: impl FnMut(&[u8], &[u8], bool) -> Result<()>,
) -> Result<()> {
    let plan = usable_inverted_plan(txn, plan)?;
    let condition = test.stored.map(|stored| stored.condition);
    let left = test.left_by(plan);
    let mut offer = |test: &RowTest<'_>, key: &[u8], value: &[u8]| {
        visit(key, value, test.passes(key, value)?).map(|()| true)
    };
    let keep = |key: &[u8], value: &[u8]| offer(&left, key, value);
    let fetches = matches!(plan, ScanPlan::IndexScan { .. });
    let ordered = planner::plan_preserves_pk_order(schema, plan);
    if !fetches || (ordered && txn.has_read_budget()) {
        return visit_planned_rows(txn, schema, plan, condition, ReadOrder::Forward, None, keep);
    }
    let table = schema.name.as_bytes();
    let Some(batch) = candidate_keys(txn, schema, plan, condition)? else {
        return txn.scan(table, |key, value| offer(&test, key, value));
    };
    if ordered {
        return txn.visit_keys(table, batch.keys(), keep);
    }
    let cancel = txn.operation_token();
    let keys = sort_vec_unstable_by(batch.keys().collect(), cancel.as_ref(), Ord::cmp)?;
    txn.visit_keys(table, keys, keep)
}

/// Older GIN and full-text indexes can lack postings for rows inserted
/// with ON CONFLICT. Until REINDEX, evaluate the predicate on the table.
/// A phrase must also see position overflows on rows without a matching word.
pub(super) fn usable_inverted_plan<'a>(
    txn: &mut impl TableRead,
    plan: &'a ScanPlan,
) -> Result<&'a ScanPlan> {
    if let ScanPlan::InvertedScan {
        kind: InvertedKind::Gin(_) | InvertedKind::Fts { .. },
        idx_table,
        recheck_needed,
        ..
    } = plan
    {
        let meta = txn.stored_value(idx_table, INVERTED_META)?;
        let Some(count) = meta
            .as_deref()
            .and_then(|b| b.try_into().ok())
            .map(u64::from_le_bytes)
        else {
            return Ok(&ScanPlan::SeqScan);
        };
        // GIN always rechecks the document and its reserved count must be zero.
        if *recheck_needed && count != 0 {
            return Ok(&ScanPlan::SeqScan);
        }
    }
    Ok(plan)
}

/// What a row `plan` reads must still pass to satisfy `where_clause`.
fn row_filter<'a>(
    schema: &TableSchema,
    plan: &'a ScanPlan,
    where_clause: &'a Option<Expr>,
) -> Option<&'a Expr> {
    let condition = where_clause.as_ref()?;
    match plan {
        ScanPlan::PkInList { residual, .. } => residual.as_ref(),
        ScanPlan::InvertedScan {
            recheck_expr,
            recheck_needed,
            ..
        } => recheck_needed.then_some(recheck_expr),
        _ => (!planner::holds_condition(schema, plan, condition)).then_some(condition),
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

/// Give the predicate planner the same order the executor can exploit.
pub(super) fn predicate_scan(
    schema: &TableSchema,
    stmt: &SelectStmt,
    limit: Option<&ScanLimit>,
) -> ScanPlan {
    let order = limit.map_or(&[][..], |limit| limit.columns.as_slice());
    planner::plan_select_ordered(schema, &stmt.where_clause, true, order)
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
        if Condition::new(expr, schema, None)?.can_fail()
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
    let filter = row_filter(schema, plan, where_clause);
    if let ScanPlan::PkLookup { pk_values, .. } = plan {
        // One possible match. Test the expression on the row, without
        // building a scan or compiling a predicate for repeated use.
        if limit.is_some_and(|limit| limit.rows == 0) {
            return Ok(Vec::new());
        }
        let mut matched = None;
        txn.visit_keys(
            schema.name.as_bytes(),
            [encode_composite_key(pk_values)],
            |key, value| {
                let row = RowRead::new(schema, key, value, cancel.as_ref());
                matched = row.project(projection, filter.map(Expression::once).as_ref(), None)?;
                Ok(false)
            },
        )?;
        return Ok(matched.into_iter().collect());
    }
    let reader = ScanReader::new(schema, filter, projection, cancel.as_ref())?;
    let order = limit.map_or(ReadOrder::Forward, |limit| limit.order);
    let limit = limit.map(|limit| limit.rows);
    // When the keys settle the predicate and the whole row is needed,
    // there is no cell cursor or residual expression to set up per row.
    let whole_rows = filter.is_none() && projection.is_none();
    let mut rows = Vec::new();
    visit_planned_rows(txn, schema, plan, filter, order, limit, |key, value| {
        let row = if whole_rows {
            decode_full_row_with_cancel(schema, key, value, cancel.as_ref())?
        } else if let Some(row) = reader.read(key, value)? {
            row
        } else {
            return Ok(false);
        };
        rows.push(row);
        Ok(true)
    })?;
    Ok(rows)
}

/// Every row of a table, decoded in full or only in the `needed` columns.
pub(super) fn collect_table(
    txn: &mut impl TableRead,
    table_schema: &TableSchema,
    needed: Option<&[usize]>,
) -> Result<Vec<Vec<Value>>> {
    let cancel = txn.operation_token();
    let cancel = cancel.as_ref();
    let partial = needed
        .filter(|needed| needed.len() < table_schema.columns.len())
        .map(|needed| PartialDecodeCtx::new_with_cancel(table_schema, needed, cancel))
        .transpose()?;
    let table = table_schema.name.as_bytes();
    let mut rows = Vec::with_capacity(txn.row_count(table)? as usize);
    txn.scan(table, |key, value| {
        rows.push(match &partial {
            Some(columns) => columns.decode_with_cancel(key, value, cancel)?,
            None => decode_full_row_with_cancel(table_schema, key, value, cancel)?,
        });
        Ok(true)
    })?;
    Ok(rows)
}

/// The rows of a table that pass `where_clause`, decoded.
pub(super) fn collect_rows(
    txn: &mut impl TableRead,
    table_schema: &TableSchema,
    where_clause: &Option<Expr>,
) -> Result<Vec<Vec<Value>>> {
    let plan = planner::plan_select_inverted(table_schema, where_clause);
    collect_rows_decoded(txn, table_schema, where_clause, None, plan, None)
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

/// The rows of a table that `stmt` goes on with: those that pass its WHERE clause.
pub(super) fn collect_select_rows(
    txn: &mut impl TableRead,
    table_schema: &TableSchema,
    stmt: &SelectStmt,
    limit: Option<&ScanLimit>,
    plan: ScanPlan,
) -> Result<Vec<Vec<Value>>> {
    let cancel = txn.operation_token();
    let decode_plan = SelectScanDecodePlan::new(table_schema, stmt, cancel.as_ref())?;
    let projection = decode_plan.as_ref().map(|decode| decode.bind(table_schema));
    if let Some(rows) = covered_page_rows(txn, table_schema, stmt, limit, &plan)? {
        return Ok(rows);
    }
    collect_rows_decoded(
        txn,
        table_schema,
        &stmt.where_clause,
        limit,
        plan,
        projection.as_ref(),
    )
}

/// The rows that `plan` reads and that pass `where_clause`, the condition it was made for.
pub(super) fn collect_rows_decoded(
    txn: &mut impl TableRead,
    table_schema: &TableSchema,
    where_clause: &Option<Expr>,
    limit: Option<&ScanLimit>,
    plan: ScanPlan,
    projection: Option<&SelectScanDecoder<'_>>,
) -> Result<Vec<Vec<Value>>> {
    if limit.is_some_and(|page| page.rows == 0) {
        return Ok(Vec::new());
    }
    let limit = limit.filter(|limit| limit.fits(table_schema, &plan));
    if matches!(plan, ScanPlan::SeqScan) && reads_forward(limit) {
        let limit = limit.map(|limit| limit.rows);
        return collect_scanned_rows(txn, table_schema, where_clause.as_ref(), limit, projection);
    }
    // A plan that names its rows by key or index filters them as it reads, and so does
    // a read of the table from its end.
    collect_planned_rows(txn, table_schema, where_clause, limit, &plan, projection)
}

/// The rows of a table that pass `condition`, from the first row on, at most `limit` of them.
fn collect_scanned_rows(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    condition: Option<&Expr>,
    limit: Option<usize>,
    projection: Option<&SelectScanDecoder<'_>>,
) -> Result<Vec<Vec<Value>>> {
    let cancel = txn.operation_token();
    let reader = ScanReader::new(schema, condition, projection, cancel.as_ref())?;
    let table = schema.name.as_bytes();
    let entry_count = txn.row_count(table)? as usize;
    let capacity = if condition.is_some() {
        entry_count / 4
    } else {
        entry_count
    };
    // A read that ends at a limit keeps no more rows than it.
    let mut rows = Vec::with_capacity(limit.map_or(capacity, |limit| limit.min(capacity)));
    txn.scan(table, |key, value| {
        if let Some(row) = reader.read(key, value)? {
            rows.push(row);
        }
        Ok(limit.is_none_or(|limit| rows.len() < limit))
    })?;
    Ok(rows)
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

/// A condition and its test on the stored rows of one execution.
pub(super) struct StoredCondition<'e> {
    condition: &'e Expr,
    test: Condition<'e>,
}

impl<'e> StoredCondition<'e> {
    pub(super) fn new(
        condition: &'e Expr,
        schema: &TableSchema,
        cancel: Option<&CancelToken>,
    ) -> Result<Self> {
        let test = Condition::new(condition, schema, cancel)?;
        Ok(Self { condition, test })
    }
}

/// The test of the rows of one read.
pub(super) struct RowTest<'a> {
    /// `None` for rows that need no test.
    stored: Option<&'a StoredCondition<'a>>,
    schema: &'a TableSchema,
    cancel: Option<&'a CancelToken>,
}

impl<'a> RowTest<'a> {
    pub(super) fn new(
        stored: Option<&'a StoredCondition<'a>>,
        schema: &'a TableSchema,
        cancel: Option<&'a CancelToken>,
    ) -> Self {
        Self {
            stored,
            schema,
            cancel,
        }
    }

    /// What this test, of the condition `plan` was made for, leaves for the rows `plan` reads.
    pub(super) fn left_by(&self, plan: &ScanPlan) -> Self {
        let stored = self
            .stored
            .filter(|stored| !planner::holds_condition(self.schema, plan, stored.condition));
        Self { stored, ..*self }
    }

    #[inline]
    pub(super) fn passes(&self, key: &[u8], value: &[u8]) -> Result<bool> {
        let Some(stored) = self.stored else {
            return Ok(true);
        };
        let mut row = RowRead::new(self.schema, key, value, self.cancel);
        stored.test.passes(&mut row)
    }
}

/// Visits the stored rows `plan` names that pass `where_clause`, the condition the plan was
/// made for. A row is tested as it is read, so one that fails costs no copy and no more
/// decoding than its test.
pub(super) fn visit_passing_rows(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    plan: &ScanPlan,
    where_clause: &Option<Expr>,
    mut visit: impl FnMut(&[u8], &[u8]) -> Result<()>,
) -> Result<()> {
    let cancel = txn.operation_token();
    let cancel = cancel.as_ref();
    let plan = usable_inverted_plan(txn, plan)?;
    let condition = row_filter(schema, plan, where_clause);
    let stored = condition
        .map(|condition| StoredCondition::new(condition, schema, cancel))
        .transpose()?;
    let test = RowTest::new(stored.as_ref(), schema, cancel);
    visit_planned_rows(
        txn,
        schema,
        plan,
        condition,
        ReadOrder::Forward,
        None,
        |key, value| {
            if test.passes(key, value)? {
                visit(key, value)?;
            }
            Ok(true)
        },
    )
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

#[cfg(test)]
#[path = "scan_tests.rs"]
mod tests;
