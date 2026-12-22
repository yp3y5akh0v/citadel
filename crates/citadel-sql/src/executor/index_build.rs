use citadel::CancelToken;
use citadel_txn::write_txn::{BatchWrite, WriteTxn};

use crate::error::{Result, SqlError};
use crate::eval::{referenced_columns, ColumnMap};
use crate::types::{DataType, IndexDef, IndexKey, IndexKind, InvertedKind, TableSchema, Value};

use super::helpers::{
    build_inverted_key, check_cancel, encode_index_key_with_schema_and_cancel,
    extract_inverted_entries_with_values_and_cancel, finish_inverted_build, index_entry_value,
    row_matches_partial_with_cancel, sort_vec_unstable_by, PartialDecodeCtx,
};

const POSTING_BATCH_BYTES: usize = 16 * 1024 * 1024;

type ScanRow<'a> = dyn FnMut(&[u8], &[u8]) -> citadel_core::Result<bool> + 'a;

pub(super) struct IndexEntry {
    key: Vec<u8>,
    value: Vec<u8>,
}

pub(super) struct InvertedRow {
    key: Vec<u8>,
    value: Value,
}

pub(super) enum IndexEntries {
    Btree(Vec<IndexEntry>),
    Inverted {
        column: usize,
        kind: InvertedKind,
        rows: Vec<InvertedRow>,
    },
}

pub(super) struct IndexBuildPlan<'a> {
    schema: &'a TableSchema,
    index: &'a IndexDef,
    predicate: Option<(PartialDecodeCtx, &'a ColumnMap)>,
    keys: PartialDecodeCtx,
    inverted: Option<(usize, InvertedKind)>,
    /// A row can have hundreds of postings. They are written once this much of them is there.
    posting_batch: usize,
    cancel: Option<&'a CancelToken>,
}

impl<'a> IndexBuildPlan<'a> {
    pub(super) fn new(
        schema: &'a TableSchema,
        index: &'a IndexDef,
        cancel: Option<&'a CancelToken>,
    ) -> Result<Self> {
        check_cancel(cancel)?;
        let inverted = validate_inverted_key(schema, index)?;
        let mut needed = Vec::new();
        for key in &index.keys {
            match key {
                IndexKey::Column { idx, .. } => needed.push(*idx as usize),
                IndexKey::Expr { expr, .. } => {
                    needed.extend(referenced_columns(expr, &schema.columns));
                }
            }
        }
        needed.sort_unstable();
        needed.dedup();
        let mut keys = PartialDecodeCtx::new_with_cancel(schema, &needed, cancel)?;
        let predicate = if let Some(expr) = &index.predicate_expr {
            let input = PartialDecodeCtx::new_with_cancel(
                schema,
                &referenced_columns(expr, &schema.columns),
                cancel,
            )?;
            keys = keys.remaining_after(&input);
            Some((input, schema.column_map()))
        } else {
            None
        };
        Ok(Self {
            schema,
            index,
            predicate,
            keys,
            inverted,
            posting_batch: POSTING_BATCH_BYTES,
            cancel,
        })
    }

    pub(super) fn build(&self, wtx: &mut WriteTxn<'_>, storage: &[u8]) -> Result<()> {
        let entries =
            self.collect(|visit| wtx.table_scan_from(self.schema.name.as_bytes(), b"", visit))?;
        self.insert(wtx, storage, entries)
    }

    pub(super) fn collect(
        &self,
        scan: impl FnOnce(&mut ScanRow<'_>) -> citadel_core::Result<()>,
    ) -> Result<IndexEntries> {
        let mut row = Vec::new();
        let mut entries = match self.inverted {
            Some((column, kind)) => IndexEntries::Inverted {
                column,
                kind,
                rows: Vec::new(),
            },
            None => IndexEntries::Btree(Vec::new()),
        };
        let mut error = None;
        scan(
            &mut |key, value| match self.collect_row(key, value, &mut row, &mut entries) {
                Ok(()) => Ok(true),
                Err(err) => {
                    error = Some(err);
                    Ok(false)
                }
            },
        )
        .map_err(SqlError::Storage)?;
        if let Some(error) = error {
            return Err(error);
        }
        check_cancel(self.cancel)?;
        Ok(entries)
    }

    fn collect_row(
        &self,
        key: &[u8],
        value: &[u8],
        row: &mut Vec<Value>,
        entries: &mut IndexEntries,
    ) -> Result<()> {
        check_cancel(self.cancel)?;
        if let Some((input, columns)) = &self.predicate {
            input.decode_into_with_cancel(key, value, row, self.cancel)?;
            if !row_matches_partial_with_cancel(self.index, row, columns, self.cancel)? {
                return Ok(());
            }
        }
        self.keys
            .decode_into_with_cancel(key, value, row, self.cancel)?;
        match entries {
            IndexEntries::Inverted { column, rows, .. } => {
                if !row[*column].is_null() {
                    rows.push(InvertedRow {
                        key: key.to_vec(),
                        value: std::mem::take(&mut row[*column]),
                    });
                }
            }
            IndexEntries::Btree(entries) => entries.push(IndexEntry {
                key: encode_index_key_with_schema_and_cancel(
                    self.index,
                    row,
                    key,
                    self.schema,
                    self.cancel,
                )?,
                value: index_entry_value(self.index, row, key).to_vec(),
            }),
        }
        Ok(())
    }

    pub(super) fn insert(
        &self,
        wtx: &mut WriteTxn<'_>,
        table: &[u8],
        entries: IndexEntries,
    ) -> Result<()> {
        // NULL keys include the row's PK, so only non-NULL duplicates collide.
        let store: fn(Vec<u8>) -> BatchWrite<Vec<u8>> = if self.index.unique {
            BatchWrite::Insert
        } else {
            BatchWrite::Put
        };
        match entries {
            IndexEntries::Btree(entries) => {
                let entries = entries.into_iter();
                let writes = entries.map(|entry| (entry.key, store(entry.value)));
                self.write(wtx, table, writes.collect())
            }
            IndexEntries::Inverted { kind, rows, .. } => {
                let mut overflows = 0_u64;
                let (mut writes, mut bytes) = (Vec::new(), 0);
                for row in rows {
                    check_cancel(self.cancel)?;
                    let inverted = extract_inverted_entries_with_values_and_cancel(
                        &row.value,
                        kind,
                        self.cancel,
                    )?;
                    overflows += u64::from(inverted.overflowed);
                    for (entry, value) in inverted.entries {
                        let key = build_inverted_key(&entry, &row.key);
                        bytes += key.len() + value.len();
                        writes.push((key, store(value)));
                    }
                    if bytes >= self.posting_batch {
                        self.write(wtx, table, std::mem::take(&mut writes))?;
                        bytes = 0;
                    }
                }
                self.write(wtx, table, writes)?;
                finish_inverted_build(wtx, table, kind, overflows)
            }
        }
    }

    /// Writes entries in the order of their keys, which fills the pages of an empty index.
    fn write(
        &self,
        wtx: &mut WriteTxn<'_>,
        table: &[u8],
        entries: Vec<(Vec<u8>, BatchWrite<Vec<u8>>)>,
    ) -> Result<()> {
        let entries = sort_vec_unstable_by(entries, self.cancel, Ord::cmp)?;
        let taken = wtx
            .table_write_sorted(table, &entries)
            .map_err(SqlError::Storage)?;
        if taken.is_some() {
            return Err(SqlError::UniqueViolation(self.index.name.clone()));
        }
        Ok(())
    }
}

fn validate_inverted_key(
    schema: &TableSchema,
    index: &IndexDef,
) -> Result<Option<(usize, InvertedKind)>> {
    let IndexKind::Inverted(kind) = index.kind else {
        return Ok(None);
    };
    let [IndexKey::Column { idx, .. }] = index.keys.as_slice() else {
        return Err(SqlError::Unsupported(
            "inverted index requires exactly one column key".into(),
        ));
    };
    let column = *idx as usize;
    let data_type = schema.columns[column].data_type;
    match kind {
        InvertedKind::Gin(_) if !matches!(data_type, DataType::Json | DataType::Jsonb) => {
            return Err(SqlError::Unsupported(
                "GIN index requires a JSON or JSONB column".into(),
            ));
        }
        InvertedKind::Fts { .. } if !matches!(data_type, DataType::Text | DataType::TsVector) => {
            return Err(SqlError::Unsupported(format!(
                "FTS index requires a TEXT or TSVECTOR column, got {data_type}"
            )));
        }
        InvertedKind::Ann { .. } if !matches!(data_type, DataType::Vector { .. }) => {
            return Err(SqlError::Unsupported(format!(
                "ANN index requires a VECTOR column, got {data_type}"
            )));
        }
        _ => {}
    }
    if index.unique {
        return Err(SqlError::Unsupported(
            "UNIQUE not supported on inverted indexes".into(),
        ));
    }
    Ok(Some((column, kind)))
}

#[cfg(test)]
#[path = "index_build_tests.rs"]
mod tests;
