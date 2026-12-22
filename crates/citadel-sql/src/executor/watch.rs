//! Which changes of stored rows can change the answer of a query.

use citadel_txn::read_txn::ChangedRow;

use super::dml::stmt_has_subquery;
use super::helpers::{select_columns, PartialDecodeCtx};
use super::result_cache::tables_read;
use crate::error::{Result, SqlError};
use crate::eval::{eval_expr, is_truthy, ColumnMap, EvalCtx};
use crate::parser::{Expr, QueryBody, SelectQuery, SelectStmt};
use crate::schema::SchemaManager;
use crate::types::{TableSchema, Value};

/// A table that a query reads.
pub(crate) struct WatchedTable {
    /// The name it is stored under.
    pub(crate) name: String,
    /// Which of its rows matter. None if any may.
    rows: Option<WatchedRows>,
}

impl WatchedTable {
    /// The tables whose rows decide the answer of a query, with its parameters.
    pub(crate) fn of(schema: &SchemaManager, query: &SelectQuery) -> Result<Vec<Self>> {
        let tables = tables_read(schema, query).ok_or_else(|| {
            SqlError::Unsupported(
                "watching a query that reads more than stored rows: the clock, random numbers, \
                 session settings or a system table"
                    .into(),
            )
        })?;
        if let Some((stmt, table)) = only_table(schema, query) {
            return Ok(vec![Self {
                name: table.name.clone(),
                rows: Some(WatchedRows::of(table, stmt)),
            }]);
        }
        let any_row = |name| Self { name, rows: None };
        Ok(tables.into_iter().map(any_row).collect())
    }

    /// Whether a changed row can change the answer. The parameters are those in scope.
    pub(crate) fn concerns(&self, row: &ChangedRow<'_>) -> Result<bool> {
        match &self.rows {
            Some(rows) => rows.concerns(row),
            None => Ok(true),
        }
    }
}

/// The table of a query that reads nothing else.
fn only_table<'q>(
    schema: &'q SchemaManager,
    query: &'q SelectQuery,
) -> Option<(&'q SelectStmt, &'q TableSchema)> {
    let QueryBody::Select(stmt) = &query.body else {
        return None;
    };
    let reads_one = query.ctes.is_empty()
        && stmt.from_subquery.is_none()
        && stmt.joins.is_empty()
        && !stmt_has_subquery(stmt);
    let table = schema.get(&stmt.from).filter(|_| reads_one)?;
    Some((stmt, table))
}

struct WatchedRows {
    condition: Option<Expr>,
    /// The columns that the query reads.
    columns: Vec<usize>,
    decoder: PartialDecodeCtx,
    names: ColumnMap,
}

impl WatchedRows {
    fn of(table: &TableSchema, stmt: &SelectStmt) -> Self {
        let columns = select_columns(table, stmt);
        Self {
            condition: stmt.where_clause.clone(),
            decoder: PartialDecodeCtx::new(table, &columns),
            columns,
            names: ColumnMap::new(&table.columns),
        }
    }

    fn concerns(&self, row: &ChangedRow<'_>) -> Result<bool> {
        let decode = |stored| self.decode(row.key, stored);
        let old = row.old.map(decode).transpose()?;
        let new = row.new.map(decode).transpose()?;
        if let (Some(old), Some(new)) = (&old, &new) {
            let mut read = self.columns.iter();
            if read.all(|&column| old[column].bit_eq(&new[column])) {
                return Ok(false);
            }
        }
        let Some(condition) = &self.condition else {
            return Ok(true);
        };
        for values in old.iter().chain(&new) {
            let value = eval_expr(condition, &EvalCtx::new(&self.names, values))?;
            if is_truthy(&value) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn decode(&self, key: &[u8], stored: &[u8]) -> Result<Vec<Value>> {
        let mut values = Vec::new();
        self.decoder
            .decode_into_with_cancel(key, stored, &mut values, None)?;
        Ok(values)
    }
}
