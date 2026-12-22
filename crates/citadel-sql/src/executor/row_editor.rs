//! Rows changed in their stored form, one column at a time.

use citadel::CancelToken;

use super::helpers::PartialDecodeCtx;
use crate::encoding::{patch_row_column, RawColumn, RowLayout};
use crate::error::{Result, SqlError};
use crate::types::{ColumnDef, DataType, Value};

/// What a [`RowEditor`] works with. Reused from row to row.
#[derive(Default)]
pub(super) struct RowEditorScratch {
    layout: RowLayout,
    /// The last row that had to be encoded again, as it was before.
    pub(super) rebuilt: Vec<u8>,
}

enum RowBytes<'a> {
    /// In the page itself.
    Fixed(&'a mut [u8]),
    Growable(&'a mut Vec<u8>),
}

impl RowBytes<'_> {
    fn get(&self) -> &[u8] {
        match self {
            Self::Fixed(bytes) => bytes,
            Self::Growable(bytes) => bytes,
        }
    }

    fn get_mut(&mut self) -> &mut [u8] {
        match self {
            Self::Fixed(bytes) => bytes,
            Self::Growable(bytes) => bytes,
        }
    }
}

pub(super) struct RowEditor<'a> {
    row: RowBytes<'a>,
    scratch: &'a mut RowEditorScratch,
}

impl<'a> RowEditor<'a> {
    pub(super) fn new(row: &'a mut Vec<u8>, scratch: &'a mut RowEditorScratch) -> Self {
        scratch.layout.reset();
        Self {
            row: RowBytes::Growable(row),
            scratch,
        }
    }

    /// A row that is changed where it is stored, unless it was `expanded`. The type of a column
    /// does not tell how an old row holds it. A row with a value of another type in one of the
    /// columns to be `written` is expanded as well.
    pub(super) fn in_place<'c>(
        row: &'a mut [u8],
        expanded: &'a mut Option<Vec<u8>>,
        scratch: &'a mut RowEditorScratch,
        written: impl IntoIterator<Item = (usize, &'c ColumnDef)>,
    ) -> Result<Self> {
        scratch.layout.reset();
        if expanded.is_none() {
            for (slot, column) in written {
                if !has_column_type(&scratch.layout.column(row, slot)?, column) {
                    *expanded = Some(row.to_vec());
                    break;
                }
            }
        }
        let row = match expanded {
            Some(row) => RowBytes::Growable(row),
            None => RowBytes::Fixed(row),
        };
        Ok(Self { row, scratch })
    }

    /// Decodes what `decoder` reads of the row as it is now. The row has all of its columns.
    pub(super) fn decode(
        &mut self,
        decoder: &PartialDecodeCtx,
        key: &[u8],
        values: &mut Vec<Value>,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        let layout = &mut self.scratch.layout;
        decoder.decode_located_into(key, self.row.get(), layout, values, cancel)
    }

    pub(super) fn patch(&mut self, slot: usize, value: &Value) -> Result<()> {
        let RowEditorScratch { layout, rebuilt } = &mut *self.scratch;
        // A NULL that stays is no reason to encode the row again.
        if value.is_null() && matches!(layout.column(self.row.get(), slot)?, RawColumn::Null) {
            return Ok(());
        }
        if layout.patch(self.row.get_mut(), slot, value)? {
            return Ok(());
        }
        patch_row_column(self.row.get(), slot, value, rebuilt)?;
        match &mut self.row {
            RowBytes::Growable(row) => std::mem::swap(*row, rebuilt),
            RowBytes::Fixed(row) => {
                if row.len() != rebuilt.len() {
                    return Err(SqlError::InvalidValue(
                        "fixed-width UPDATE changed the encoded row length".into(),
                    ));
                }
                row.copy_from_slice(rebuilt);
            }
        }
        layout.reset();
        Ok(())
    }
}

fn has_column_type(stored: &RawColumn<'_>, column: &ColumnDef) -> bool {
    match stored {
        RawColumn::Null => column.nullable,
        RawColumn::Integer(_) => column.data_type == DataType::Integer,
        RawColumn::Real(_) => column.data_type == DataType::Real,
        RawColumn::Boolean(_) => column.data_type == DataType::Boolean,
        RawColumn::Date(_) => column.data_type == DataType::Date,
        RawColumn::Time(_) => column.data_type == DataType::Time,
        RawColumn::Timestamp(_) => column.data_type == DataType::Timestamp,
        RawColumn::Interval { .. } => column.data_type == DataType::Interval,
        _ => false,
    }
}
