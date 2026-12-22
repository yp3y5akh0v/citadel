//! The columns a statement can change, and what depends on them beside the rows.

use crate::eval::referenced_columns;
use crate::parser::{Expr, GeneratedKind};
use crate::types::{IndexDef, IndexKey, TableSchema};

/// The columns an UPDATE assigns, and those generated from them.
pub(super) struct ChangedColumns<'a> {
    table: &'a TableSchema,
    changed: Vec<bool>,
}

impl<'a> ChangedColumns<'a> {
    pub(super) fn new(table: &'a TableSchema, assigned: impl IntoIterator<Item = usize>) -> Self {
        let mut columns = Self {
            table,
            changed: vec![false; table.columns.len()],
        };
        for column in assigned {
            columns.changed[column] = true;
        }
        // A generated column is never made from another one, so one pass finds them all.
        let generated: Vec<usize> = table
            .columns
            .iter()
            .filter(|column| {
                let expr = column.generated_expr.as_ref();
                expr.is_some_and(|expr| columns.are_read_by(expr))
            })
            .map(|column| column.position as usize)
            .collect();
        for column in generated {
            columns.changed[column] = true;
        }
        columns
    }

    fn include_any(&self, columns: impl IntoIterator<Item = usize>) -> bool {
        columns.into_iter().any(|column| self.changed[column])
    }

    fn are_read_by(&self, expr: &Expr) -> bool {
        self.include_any(referenced_columns(expr, &self.table.columns))
    }

    /// Whether the entry of a row can change, or whether it has one.
    fn reach_index(&self, index: &IndexDef) -> bool {
        let read = |key: &IndexKey| match key {
            IndexKey::Column { idx, .. } => self.changed[*idx as usize],
            IndexKey::Expr { expr, .. } => self.are_read_by(expr),
        };
        let predicate = index.predicate_expr.as_ref();
        index.keys.iter().any(read) || predicate.is_some_and(|expr| self.are_read_by(expr))
    }

    /// Whether the key of a row, an index, a CHECK or a reference depends on them, or a column
    /// that is computed when it is read and must not be NULL. A reference always has an index on
    /// its own columns, and one or the primary key on those it names. A vector index is stored
    /// for the table as a whole and does not outlive any change of it.
    pub(super) fn reach_beyond_the_row(&self) -> bool {
        let table = self.table;
        let mut computed = table.columns.iter().filter(|column| {
            let computed = column.generated_kind == Some(GeneratedKind::Virtual);
            computed && !column.nullable
        });
        let of_table = table.check_constraints.iter().map(|check| &check.expr);
        let of_columns = table.columns.iter().filter_map(|c| c.check_expr.as_ref());
        let mut checks = of_columns.chain(of_table);
        table.has_ann_index()
            || self.include_any(table.pk_indices().iter().copied())
            || table.indices.iter().any(|index| self.reach_index(index))
            || checks.any(|expr| self.are_read_by(expr))
            || computed.any(|column| self.changed[column.position as usize])
    }
}

#[cfg(test)]
#[path = "changed_columns_tests.rs"]
mod tests;
