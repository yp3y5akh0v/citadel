//! The stored form of changed rows: the rows and their index entries.

use citadel::CancelToken;
use citadel_txn::write_txn::WriteTxn;
use rustc_hash::FxHashSet;

use super::RowChange;
use crate::encoding::encode_composite_key_from_indices;
use crate::error::{Result, SqlError};
use crate::executor::helpers::{
    any_partial_index, delete_index_entries, delete_index_entry,
    encode_index_key_into_with_schema_and_cancel, encode_stored_row, index_columns_changed,
    insert_index_entry, partial_idx_update_actions_with_cancel, row_matches_partial_with_cancel,
};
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
    for row in rows {
        delete_index_entries(wtx, table, &row.old, &row.key)?;
        wtx.table_delete(table.name.as_bytes(), &row.key)
            .map_err(SqlError::Storage)?;
    }
    Ok(())
}

/// A row as it will be stored.
struct Replacement<'r> {
    old_key: &'r [u8],
    old: &'r [Value],
    new: &'r [Value],
    key: Vec<u8>,
    value: Vec<u8>,
    /// For each index, whether the old entry goes and whether a new one comes.
    entries: Vec<(bool, bool)>,
}

impl<'r> Replacement<'r> {
    fn new(
        table: &TableSchema,
        row: &'r RowChange,
        new: &'r [Value],
        values: &mut Vec<Value>,
        cancel: Option<&CancelToken>,
    ) -> Result<Self> {
        let key = row_key(table, new);
        if key.len() > citadel_core::MAX_KEY_SIZE {
            return Err(SqlError::KeyTooLarge {
                size: key.len(),
                max: citadel_core::MAX_KEY_SIZE,
            });
        }
        let value = encode_stored_row(table, new, values);
        if value.len() > citadel_core::MAX_VALUE_SIZE {
            return Err(SqlError::RowTooLarge {
                size: value.len(),
                max: citadel_core::MAX_VALUE_SIZE,
            });
        }
        let columns = any_partial_index(table).then(|| table.column_map());
        let entries = table
            .indices
            .iter()
            .map(|index| {
                partial_idx_update_actions_with_cancel(
                    index,
                    &row.old,
                    new,
                    index_columns_changed(index, &row.old, new, table),
                    key != row.key,
                    columns,
                    cancel,
                )
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            old_key: &row.key,
            old: &row.old,
            new,
            key,
            value,
            entries,
        })
    }

    fn moves(&self) -> bool {
        self.key != self.old_key
    }
}

/// Stores the new values, leaves each row with its new key and returns the old keys. Every key
/// the rows give up is gone before the first new one comes, so a key that is taken then belongs
/// to a row the statement leaves where it is, or to two rows at once.
pub(super) fn update_rows(
    wtx: &mut WriteTxn<'_>,
    table: &TableSchema,
    rows: &mut [RowChange],
) -> Result<Vec<Vec<u8>>> {
    let cancel = wtx.cancel_token().cloned();
    let mut values = Vec::new();
    let replacements = rows
        .iter()
        .filter_map(|row| row.new.as_deref().map(|new| (row, new)))
        .map(|(row, new)| Replacement::new(table, row, new, &mut values, cancel.as_ref()))
        .collect::<Result<Vec<_>>>()?;
    let name = table.name.as_bytes();
    for row in &replacements {
        for (index, &(goes, _)) in table.indices.iter().zip(&row.entries) {
            if goes {
                delete_index_entry(wtx, table, index, row.old, row.old_key)?;
            }
        }
        if row.moves() {
            wtx.table_delete(name, row.old_key)
                .map_err(SqlError::Storage)?;
        }
    }
    for row in &replacements {
        let inserted = wtx
            .table_insert(name, &row.key, &row.value)
            .map_err(SqlError::Storage)?;
        if row.moves() && !inserted {
            return Err(SqlError::DuplicateKey);
        }
        for (index, &(_, comes)) in table.indices.iter().zip(&row.entries) {
            if comes {
                insert_index_entry(wtx, table, index, row.new, &row.key)?;
            }
        }
    }
    let keys: Vec<Vec<u8>> = replacements.into_iter().map(|row| row.key).collect();
    Ok(rows
        .iter_mut()
        .zip(keys)
        .map(|(row, key)| std::mem::replace(&mut row.key, key))
        .collect())
}
