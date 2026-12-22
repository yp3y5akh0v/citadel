//! Storing changed rows, and the keys that they give up and take.

use citadel::CancelToken;
use citadel_txn::write_txn::WriteTxn;
use rustc_hash::FxHashSet;

use super::RowChange;
use crate::encoding::encode_composite_key_from_indices;
use crate::error::Result;
use crate::executor::helpers::{
    encode_index_key_into_with_schema_and_cancel, row_matches_partial_with_cancel,
};
use crate::executor::table_writes::TableWrites;
use crate::types::{IndexDef, TableSchema, Value};

/// The values of one key that changing rows give up and take.
#[derive(Default)]
pub(super) struct KeyMoves {
    given_up: FxHashSet<Vec<u8>>,
    taken: FxHashSet<Vec<u8>>,
}

impl KeyMoves {
    /// A row has no key where a NULL makes it equal to no other, or where it is not stored.
    pub(super) fn record(&mut self, old: Option<Vec<u8>>, new: Option<Vec<u8>>) {
        if old != new {
            self.given_up.extend(old);
            self.taken.extend(new);
        }
    }

    pub(super) fn takes(&self, key: &[u8]) -> bool {
        self.taken.contains(key)
    }

    /// Whether a row takes a key that another one gives up.
    pub(super) fn pass_between_rows(&self) -> bool {
        !self.taken.is_disjoint(&self.given_up)
    }
}

/// Whether a primary or unique key passes from one of the rows to another.
pub(super) fn keys_pass_between_rows(
    table: &TableSchema,
    rows: &[RowChange],
    cancel: Option<&CancelToken>,
) -> Result<bool> {
    let mut moves = KeyMoves::default();
    for row in rows {
        let new = row.new.as_ref().map(|new| row_key(table, new));
        moves.record(Some(row.key.clone()), new);
    }
    if moves.pass_between_rows() {
        return Ok(true);
    }
    for index in table.indices.iter().filter(|index| index.unique) {
        let mut moves = KeyMoves::default();
        for row in rows {
            let new = match &row.new {
                Some(new) => unique_key(table, index, new, cancel)?,
                None => None,
            };
            moves.record(unique_key(table, index, &row.old, cancel)?, new);
        }
        if moves.pass_between_rows() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn row_key(table: &TableSchema, row: &[Value]) -> Vec<u8> {
    let mut key = Vec::new();
    encode_composite_key_from_indices(&table.primary_key_columns, row, &mut key);
    key
}

fn unique_key(
    table: &TableSchema,
    index: &IndexDef,
    row: &[Value],
    cancel: Option<&CancelToken>,
) -> Result<Option<Vec<u8>>> {
    if !row_matches_partial_with_cancel(index, row, table.column_map(), cancel)? {
        return Ok(None);
    }
    let mut key = Vec::new();
    let contains_null =
        encode_index_key_into_with_schema_and_cancel(index, row, &[], table, &mut key, cancel)?;
    Ok((!contains_null).then_some(key))
}

pub(super) fn delete_rows(
    wtx: &mut WriteTxn<'_>,
    table: &TableSchema,
    rows: &[RowChange],
) -> Result<()> {
    let mut writes = TableWrites::new(table, wtx.cancel_token().cloned());
    for row in rows {
        writes.delete((&row.old, &row.key))?;
    }
    writes.write(wtx)
}

/// Stores the new values, leaves each row with its new key and returns the old keys.
pub(super) fn update_rows(
    wtx: &mut WriteTxn<'_>,
    table: &TableSchema,
    rows: &mut [RowChange],
) -> Result<Vec<Vec<u8>>> {
    let new_keys = rows.iter().map(|row| row_key(table, row.values()));
    let keys: Vec<Vec<u8>> = new_keys.collect();
    let mut writes = TableWrites::new(table, wtx.cancel_token().cloned());
    for (row, key) in rows.iter().zip(&keys) {
        writes.replace((&row.old, &row.key), (row.values(), key))?;
    }
    writes.write(wtx)?;
    let rows = rows.iter_mut().zip(keys);
    Ok(rows
        .map(|(row, key)| std::mem::replace(&mut row.key, key))
        .collect())
}
