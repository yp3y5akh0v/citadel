//! Writes to the rows of a table and to the entries that its indexes have for them. All of them
//! are worked out before the first is made. Then each tree is written once, in key order.

use std::borrow::Cow;

use citadel::CancelToken;
use citadel_txn::write_txn::{BatchWrite, WriteTxn};

use super::helpers::{
    adjust_fts_overflows, check_cancel, check_sizes, encode_index_key_with_schema_and_cancel,
    encode_stored_row, index_columns_changed, index_conflict_error, index_entry_value,
    posting_keys, postings, row_matches_partial_with_cancel, sort_vec_unstable_by, Postings,
};
use crate::error::{Result, SqlError};
use crate::types::{IndexDef, IndexKind, TableSchema, Value};

/// A row and the key it is stored under.
type KeyedRow<'r> = (&'r [Value], &'r [u8]);

type Write<'r> = (Cow<'r, [u8]>, BatchWrite<Cow<'r, [u8]>>);

/// What a statement does to a table. Its rows may take each other's keys.
pub(super) struct TableWrites<'r> {
    table: &'r TableSchema,
    cancel: Option<CancelToken>,
    rows: Vec<Write<'r>>,
    indexes: Vec<IndexWrites<'r>>,
    /// Reused for each row that is encoded.
    physical_values: Vec<Value>,
}

impl<'r> TableWrites<'r> {
    pub(super) fn new(table: &'r TableSchema, cancel: Option<CancelToken>) -> Self {
        let writes_to = |index| IndexWrites::new(table, index);
        Self {
            table,
            cancel,
            rows: Vec::new(),
            indexes: table.indices.iter().map(writes_to).collect(),
            physical_values: Vec::new(),
        }
    }

    pub(super) fn insert(&mut self, (row, key): KeyedRow<'r>) -> Result<()> {
        let cancel = self.cancel.as_ref();
        check_cancel(cancel)?;
        let value = stored_value(self.table, row, key, &mut self.physical_values)?;
        self.rows
            .push((key.into(), BatchWrite::Insert(value.into())));
        for index in &mut self.indexes {
            index.insert((row, key), cancel)?;
        }
        Ok(())
    }

    pub(super) fn delete(&mut self, (row, key): KeyedRow<'r>) -> Result<()> {
        let cancel = self.cancel.as_ref();
        check_cancel(cancel)?;
        self.rows.push((key.into(), BatchWrite::Delete));
        for index in &mut self.indexes {
            index.delete((row, key), cancel)?;
        }
        Ok(())
    }

    pub(super) fn replace(
        &mut self,
        (old, old_key): KeyedRow<'r>,
        (new, key): KeyedRow<'r>,
    ) -> Result<()> {
        let cancel = self.cancel.as_ref();
        check_cancel(cancel)?;
        let value = stored_value(self.table, new, key, &mut self.physical_values)?.into();
        if old_key == key {
            self.rows.push((key.into(), BatchWrite::Put(value)));
        } else {
            self.rows.push((old_key.into(), BatchWrite::Delete));
            self.rows.push((key.into(), BatchWrite::Insert(value)));
        }
        for index in &mut self.indexes {
            index.replace((old, old_key), (new, key), cancel)?;
        }
        Ok(())
    }

    /// Makes the writes. Fails when a row would take the key or a unique value of another one.
    pub(super) fn write(self, wtx: &mut WriteTxn<'_>) -> Result<()> {
        let cancel = self.cancel.as_ref();
        let rows = in_key_order(self.rows, cancel)?;
        let indexes = self.indexes.into_iter();
        let indexes: Vec<IndexWrites> = indexes
            .map(|index| index.in_key_order(cancel))
            .collect::<Result<_>>()?;
        let taken = wtx
            .table_write_sorted(self.table.name.as_bytes(), &rows)
            .map_err(SqlError::Storage)?;
        if taken.is_some() {
            return Err(SqlError::DuplicateKey);
        }
        #[cfg(test)]
        tests::after_rows();
        indexes.into_iter().try_for_each(|index| index.write(wtx))
    }
}

fn stored_value(
    table: &TableSchema,
    row: &[Value],
    key: &[u8],
    physical_values: &mut Vec<Value>,
) -> Result<Vec<u8>> {
    let value = encode_stored_row(table, row, physical_values);
    check_sizes(key.len(), value.len())?;
    Ok(value)
}

struct IndexWrites<'r> {
    table: &'r TableSchema,
    index: &'r IndexDef,
    entries: Vec<Write<'r>>,
    /// How many more documents of a full-text index have positions that overflow.
    overflows: i64,
}

impl<'r> IndexWrites<'r> {
    fn new(table: &'r TableSchema, index: &'r IndexDef) -> Self {
        Self {
            table,
            index,
            entries: Vec::new(),
            overflows: 0,
        }
    }

    fn insert(&mut self, row: KeyedRow<'r>, cancel: Option<&CancelToken>) -> Result<()> {
        if self.covers(row, cancel)? {
            self.take(row, cancel)?;
        }
        Ok(())
    }

    fn delete(&mut self, row: KeyedRow<'_>, cancel: Option<&CancelToken>) -> Result<()> {
        if self.covers(row, cancel)? {
            self.give_up(row, cancel)?;
        }
        Ok(())
    }

    fn replace(
        &mut self,
        old: KeyedRow<'_>,
        new: KeyedRow<'r>,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        let ((old_row, old_key), (new_row, key)) = (old, new);
        let changes =
            old_key != key || index_columns_changed(self.index, old_row, new_row, self.table);
        let (covered, covers) = (self.covers(old, cancel)?, self.covers(new, cancel)?);
        if covered && (changes || !covers) {
            self.give_up(old, cancel)?;
        }
        if covers && (changes || !covered) {
            self.take(new, cancel)?;
        }
        Ok(())
    }

    /// Whether the index has entries for a row.
    fn covers(&self, (row, _): KeyedRow<'_>, cancel: Option<&CancelToken>) -> Result<bool> {
        row_matches_partial_with_cancel(self.index, row, self.table.column_map(), cancel)
    }

    fn give_up(&mut self, (row, key): KeyedRow<'_>, cancel: Option<&CancelToken>) -> Result<()> {
        let (table, index) = (self.table, self.index);
        match index.kind {
            IndexKind::BTree => {
                let entry =
                    encode_index_key_with_schema_and_cancel(index, row, key, table, cancel)?;
                self.entries.push((entry.into(), BatchWrite::Delete));
            }
            IndexKind::Inverted(kind) => {
                let Postings {
                    entries,
                    overflowed,
                } = posting_keys(index, kind, row, key, cancel)?;
                self.overflows -= i64::from(overflowed);
                let deletes = entries
                    .into_iter()
                    .map(|entry| (entry.into(), BatchWrite::Delete));
                self.entries.extend(deletes);
            }
        }
        Ok(())
    }

    fn take(&mut self, (row, key): KeyedRow<'r>, cancel: Option<&CancelToken>) -> Result<()> {
        let (table, index) = (self.table, self.index);
        match index.kind {
            IndexKind::BTree => {
                let entry =
                    encode_index_key_with_schema_and_cancel(index, row, key, table, cancel)?;
                let value = index_entry_value(index, row, key);
                check_sizes(entry.len(), value.len())?;
                // An entry that is not unique ends with the key of its row, and is nobody else's.
                let write = if index.unique {
                    BatchWrite::Insert
                } else {
                    BatchWrite::Put
                };
                self.entries.push((entry.into(), write(value.into())));
            }
            IndexKind::Inverted(kind) => {
                let Postings {
                    entries,
                    overflowed,
                } = postings(index, kind, row, key, cancel)?;
                self.overflows += i64::from(overflowed);
                for (entry, value) in entries {
                    check_sizes(entry.len(), value.len())?;
                    self.entries
                        .push((entry.into(), BatchWrite::Put(value.into())));
                }
            }
        }
        Ok(())
    }

    fn in_key_order(self, cancel: Option<&CancelToken>) -> Result<Self> {
        let entries = in_key_order(self.entries, cancel)?;
        Ok(Self { entries, ..self })
    }

    fn write(self, wtx: &mut WriteTxn<'_>) -> Result<()> {
        if self.entries.is_empty() && self.overflows == 0 {
            return Ok(());
        }
        let storage = TableSchema::index_table_name(&self.table.name, &self.index.name);
        adjust_fts_overflows(wtx, &storage, self.overflows)?;
        let taken = wtx
            .table_write_sorted(&storage, &self.entries)
            .map_err(SqlError::Storage)?;
        if taken.is_some() {
            return Err(index_conflict_error(self.table, self.index));
        }
        Ok(())
    }
}

/// Sorts writes by key. A key that is given up and taken again is replaced.
fn in_key_order<'r>(
    writes: Vec<Write<'r>>,
    cancel: Option<&CancelToken>,
) -> Result<Vec<Write<'r>>> {
    let mut writes = sort_vec_unstable_by(writes, cancel, Ord::cmp)?;
    writes.dedup_by(|(key, write), (last_key, last)| {
        if !matches!(last, BatchWrite::Delete) || key != last_key {
            return false;
        }
        *last = match std::mem::replace(write, BatchWrite::Delete) {
            BatchWrite::Insert(value) => BatchWrite::Put(value),
            write => write,
        };
        true
    });
    Ok(writes)
}

#[cfg(test)]
#[path = "table_writes_tests.rs"]
pub(super) mod tests;
