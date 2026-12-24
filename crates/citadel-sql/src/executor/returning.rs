//! RETURNING lists worked out from the changed rows in their stored form.

use citadel::CancelToken;

use super::helpers::reads_qualified_column;
use super::projection::{
    build_stream_proj, decode_and_project, projection_column_names, StreamProj,
};
use crate::error::Result;
use crate::parser::SelectColumn;
use crate::types::{ExecutionResult, QueryResult, TableSchema, Value};

pub(super) struct Returning {
    names: Vec<String>,
    projection: StreamProj,
}

impl Returning {
    /// None if the list asks for more than one row can tell.
    pub(super) fn of(table: &TableSchema, list: &[SelectColumn]) -> Option<Self> {
        // A qualifier can ask for the row as it was before the change.
        let is_qualified = |item: &SelectColumn| match item {
            SelectColumn::Expr { expr, .. } => reads_qualified_column(expr),
            _ => false,
        };
        if list.iter().any(is_qualified) {
            return None;
        }
        Some(Self {
            names: projection_column_names(list, &table.columns),
            projection: build_stream_proj(list, table)?,
        })
    }
}

/// How many rows a statement has changed, and what it returns of them.
pub(super) struct ChangedRows<'r> {
    pub(super) count: u64,
    returning: Option<&'r Returning>,
    returned: Vec<Vec<Value>>,
    /// Reused for each row that is decoded.
    values: Vec<Value>,
}

impl<'r> ChangedRows<'r> {
    pub(super) fn new(returning: Option<&'r Returning>) -> Self {
        Self {
            count: 0,
            returning,
            returned: Vec::new(),
            values: Vec::new(),
        }
    }

    /// Counts a row, and takes what is returned of it.
    pub(super) fn add(
        &mut self,
        table: &TableSchema,
        key: &[u8],
        row: &[u8],
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        self.count += 1;
        let Some(Returning { projection, .. }) = self.returning else {
            return Ok(());
        };
        let returned = decode_and_project(projection, table, key, row, &mut self.values, cancel)?;
        self.returned.push(returned);
        Ok(())
    }

    pub(super) fn into_result(self) -> ExecutionResult {
        match self.returning {
            None => ExecutionResult::RowsAffected(self.count),
            Some(returning) => ExecutionResult::Query(QueryResult {
                columns: returning.names.clone(),
                rows: self.returned,
            }),
        }
    }
}
