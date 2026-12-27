//! Reads of secondary B-tree entries. The stored key has one component per
//! declared index key, including expressions. The row key follows them or,
//! for a unique entry without NULLs, occupies the value.

use rustc_hash::FxHashMap;

use super::either_case::EitherCase;
use super::{KeyRanges, ReadOrder, ScanLimit, TableRead, INDEX_KEY_MIN_BATCH_SIZE};
use crate::encoding::{decode_key_value, skip_key_value};
use crate::error::Result;
use crate::eval::{holds, CompiledExpr, EvalCtx};
use crate::parser::Expr;
use crate::planner::{self, ScanPlan};
use crate::types::{IndexDef, IndexKey, IndexKind, KeyEncoding, TableSchema, Value};

pub(in crate::executor) struct IndexEntries<'a> {
    table: &'a [u8],
    unique: bool,
    columns: usize,
    ranges: KeyRanges,
    /// The text that the keys to read in these ranges hold after their equal components.
    text: Option<EitherCase>,
    resume: Option<Vec<u8>>,
}

fn index_def<'s>(schema: &'s TableSchema, plan: &ScanPlan) -> Option<&'s IndexDef> {
    let ScanPlan::IndexScan { index_name, .. } = plan else {
        return None;
    };
    schema
        .indices
        .iter()
        .find(|i| &i.name == index_name && i.kind == IndexKind::BTree)
}

impl<'a> IndexEntries<'a> {
    pub(super) fn new(schema: &TableSchema, plan: &'a ScanPlan, condition: Option<&Expr>) -> Self {
        let probes = planner::list_probe_keys(schema, plan, condition);
        let mut entries = Self::with_probes(schema, plan, probes);
        entries.text = condition.and_then(|condition| EitherCase::of(schema, plan, condition));
        entries
    }

    fn with_probes(schema: &TableSchema, plan: &'a ScanPlan, probes: Option<Vec<Vec<u8>>>) -> Self {
        let ScanPlan::IndexScan {
            idx_table,
            prefix,
            range_conds,
            is_unique,
            index_columns,
            ..
        } = plan
        else {
            unreachable!("a secondary index read needs an index scan")
        };
        Self {
            table: idx_table,
            unique: *is_unique,
            columns: index_def(schema, plan).map_or(index_columns.len(), |index| index.keys.len()),
            ranges: probes.map_or_else(|| KeyRanges::new(prefix, range_conds), KeyRanges::prefixes),
            text: None,
            resume: None,
        }
    }

    /// Count entries only if every entry passes the entire condition. For
    /// a list the inclusive interval by itself is insufficient. Keep the
    /// exact disjoint probes with the reader that will count them.
    pub(in crate::executor) fn for_count(
        schema: &TableSchema,
        plan: &'a ScanPlan,
        condition: Option<&Expr>,
    ) -> Option<Self> {
        let condition = condition?;
        let ScanPlan::IndexScan {
            num_prefix_cols, ..
        } = plan
        else {
            return None;
        };
        index_def(schema, plan)?;
        if planner::index_scan_full_cover(schema, condition, plan) {
            return Some(Self::new(schema, plan, None));
        }
        // try_index_scan consumes a distinct equality per prefix column.
        // The matched list must be the one remaining conjunct.
        if planner::flatten_and(condition).len() != num_prefix_cols + 1 {
            return None;
        }
        let keys = planner::list_probe_keys(schema, plan, Some(condition))?;
        Some(Self::with_probes(schema, plan, Some(keys)))
    }

    pub(in crate::executor) fn count(self, txn: &mut impl TableRead) -> Result<i64> {
        let mut count = 0;
        self.scan(txn, ReadOrder::Forward, |_, _| {
            count += 1;
            Ok(true)
        })?;
        Ok(count)
    }

    fn scan(
        &self,
        txn: &mut impl TableRead,
        order: ReadOrder,
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        for range in self.ranges.iter(order) {
            let mut start = range.first.as_slice();
            let mut end = range.end.as_deref();
            if let Some(resume) = self.resume.as_deref() {
                match order {
                    ReadOrder::Forward => start = start.max(resume),
                    ReadOrder::Backward => {
                        end = Some(end.map_or(resume, |upper| upper.min(resume)))
                    }
                }
                if end.is_some_and(|upper| start >= upper) {
                    continue;
                }
            }
            let mut more = true;
            let step = |key: &[u8], value: &[u8]| {
                more = visit(key, value)?;
                Ok(more)
            };
            match (&self.text, order) {
                (Some(text), _) => text.scan(txn, self.table, (start, end), order, step)?,
                (None, ReadOrder::Forward) if end.is_none() => {
                    txn.scan_index_from(self.table, start, step)?
                }
                (None, ReadOrder::Forward) => txn.scan_range(self.table, start, end, step)?,
                (None, ReadOrder::Backward) => txn.scan_back(self.table, start, end, step)?,
            }
            if !more {
                break;
            }
        }
        Ok(())
    }

    /// Fill the same buffers on each pass. Tighten the range before the next
    /// batch so its first seek cannot charge the previous entry again.
    pub(super) fn next_keys(
        &mut self,
        txn: &mut impl TableRead,
        order: ReadOrder,
        limit: usize,
        batch: &mut IndexKeyBatch,
    ) -> Result<bool> {
        batch.bytes.clear();
        batch.ends.clear();
        batch.ends.reserve(limit.min(INDEX_KEY_MIN_BATCH_SIZE));
        let mut next = None;
        self.scan(txn, order, |key, value| {
            let row = row_key(key, value, self.unique, self.columns)?;
            batch.bytes.extend_from_slice(row);
            batch.ends.push(batch.bytes.len());
            if batch.ends.len() < limit {
                return Ok(true);
            }
            let mut cursor = Vec::with_capacity(key.len() + 1);
            cursor.extend_from_slice(key);
            if order == ReadOrder::Forward {
                // The least byte string strictly after this complete key.
                cursor.push(0);
            }
            next = Some(cursor);
            Ok(false)
        })?;
        let Some(next) = next else {
            return Ok(false);
        };
        self.resume = Some(next);
        Ok(true)
    }

    pub(super) fn first_keys(
        mut self,
        txn: &mut impl TableRead,
        order: ReadOrder,
        limit: usize,
    ) -> Result<IndexKeyBatch> {
        let mut batch = IndexKeyBatch::default();
        self.next_keys(txn, order, limit, &mut batch)?;
        Ok(batch)
    }
}

/// Pack the variable-width row keys into a single reusable buffer.
#[derive(Default)]
pub(super) struct IndexKeyBatch {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl IndexKeyBatch {
    pub(super) fn len(&self) -> usize {
        self.ends.len()
    }

    pub(super) fn keys(&self) -> impl ExactSizeIterator<Item = &[u8]> {
        let mut start = 0;
        self.ends.iter().map(move |&end| {
            let key = &self.bytes[start..end];
            start = end;
            key
        })
    }
}

pub(super) fn row_key<'a>(
    key: &'a [u8],
    value: &'a [u8],
    unique: bool,
    columns: usize,
) -> Result<&'a [u8]> {
    if unique && !value.is_empty() {
        return Ok(value);
    }
    let mut rest = key;
    for _ in 0..columns {
        rest = &rest[skip_key_value(rest)?..];
    }
    Ok(rest)
}

/// Only a lossless component can supply the stored column. A folded text
/// or a normalized JSON or array key can answer equality probes, but the
/// original value must come from the row or its physical primary key.
pub(in crate::executor) fn covered_index_components(
    schema: &TableSchema,
    plan: &ScanPlan,
    needed: &[usize],
) -> Option<FxHashMap<usize, usize>> {
    let index = index_def(schema, plan)?;
    // The key and its primary-key suffix bound how many distinct columns
    // this index can supply. A wider projection always needs the base row.
    if index.predicate_expr.is_some()
        || needed.len() > index.keys.len() + schema.primary_key_columns.len()
    {
        return None;
    }
    let mut components = FxHashMap::default();
    for (pos, key) in index.keys.iter().enumerate() {
        let IndexKey::Column { idx, .. } = key else {
            continue;
        };
        if schema.index_encoding(index, pos) == KeyEncoding::BINARY {
            components.insert(usize::from(*idx), pos);
        }
    }
    for (pos, &col) in schema.primary_key_columns.iter().enumerate() {
        components.insert(col as usize, index.keys.len() + pos);
    }
    needed
        .iter()
        .all(|ci| components.contains_key(ci))
        .then_some(components)
}

/// One decode per selected component, even if several outputs use it.
fn decode_slots<'a>(
    mut input: &'a [u8],
    slots: &[Vec<usize>],
    row: &mut [Value],
) -> Result<&'a [u8]> {
    for targets in slots {
        let Some((&first, others)) = targets.split_first() else {
            input = &input[skip_key_value(input)?..];
            continue;
        };
        let (value, n) = decode_key_value(input)?;
        for &target in others {
            row[target] = value.clone();
        }
        row[first] = value;
        input = &input[n..];
    }
    Ok(input)
}

pub(in crate::executor) fn covered_index_rows(
    txn: &mut impl TableRead,
    schema: &TableSchema,
    plan: &ScanPlan,
    where_clause: &Option<Expr>,
    needed: &[usize],
    limit: Option<&ScanLimit>,
    emit_direct: Option<&[usize]>,
) -> Result<Option<Vec<Vec<Value>>>> {
    let Some(components) = covered_index_components(schema, plan, needed) else {
        return Ok(None);
    };
    if limit.is_some_and(|page| page.rows == 0) {
        return Ok(Some(Vec::new()));
    }
    let entries = IndexEntries::new(schema, plan, where_clause.as_ref());
    let mut slots = vec![Vec::new(); entries.columns + schema.primary_key_columns.len()];
    // A residual predicate needs a row in schema order before projection.
    let width = if let Some(output) = emit_direct.filter(|_| where_clause.is_none()) {
        for (pos, column) in output.iter().enumerate() {
            let Some(&source) = components.get(column) else {
                return Ok(None);
            };
            slots[source].push(pos);
        }
        output.len()
    } else {
        for &column in needed {
            slots[components[&column]].push(column);
        }
        schema.columns.len()
    };
    let (index_slots, key_slots) = slots.split_at(entries.columns);
    let order = limit.map_or(ReadOrder::Forward, |page| page.order);
    let cancel = txn.operation_token();
    let col_map = schema.column_map();
    let condition = where_clause
        .as_ref()
        .map(|condition| CompiledExpr::compile(condition, col_map));
    let mut rows = Vec::new();
    entries.scan(txn, order, |key, value| {
        let mut row = vec![Value::Null; width];
        let suffix = decode_slots(key, index_slots, &mut row)?;
        let pk = if entries.unique && !value.is_empty() {
            value
        } else {
            suffix
        };
        decode_slots(pk, key_slots, &mut row)?;
        if let Some(condition) = &condition {
            let ctx = EvalCtx::new(col_map, &row).with_cancel(cancel.as_ref());
            if !holds(&condition.eval(&ctx)?)? {
                return Ok(true);
            }
        }
        rows.push(row);
        Ok(limit.is_none_or(|page| rows.len() < page.rows))
    })?;
    Ok(Some(rows))
}
