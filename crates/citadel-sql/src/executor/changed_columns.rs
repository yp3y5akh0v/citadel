//! The columns a statement can change, and what depends on them beside the rows.

use crate::eval::referenced_columns;
use crate::parser::Expr;
use crate::schema::SchemaManager;
use crate::types::{ForeignKeySchemaEntry, IndexDef, TableSchema};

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

    pub(super) fn contain(&self, column: usize) -> bool {
        self.changed[column]
    }

    fn contain_any(&self, columns: impl IntoIterator<Item = usize>) -> bool {
        columns.into_iter().any(|column| self.changed[column])
    }

    pub(super) fn are_read_by(&self, expr: &Expr) -> bool {
        self.contain_any(referenced_columns(expr, &self.table.columns))
    }

    /// Whether the entry of a row can change, or whether it has one.
    pub(super) fn reach_index(&self, index: &IndexDef) -> bool {
        self.contain_any(index.read_columns(&self.table.columns))
    }

    /// Whether they are part of the primary key, or of a foreign key on either of its sides.
    pub(super) fn reach_keys(&self, schema: &SchemaManager) -> bool {
        let table = self.table;
        let refer = |fk: &ForeignKeySchemaEntry| {
            let columns = fk.columns.iter();
            self.contain_any(columns.map(|&column| column as usize))
        };
        let are_referred_to = |fk: &ForeignKeySchemaEntry| {
            let names = fk.referred_columns.iter();
            self.contain_any(names.filter_map(|name| table.column_index(name)))
        };
        let children = schema.child_fks_for(&table.name);
        self.contain_any(table.pk_indices().iter().copied())
            || table.foreign_keys.iter().any(refer)
            || children.into_iter().any(|(_, fk)| are_referred_to(fk))
    }
}

#[cfg(test)]
#[path = "changed_columns_tests.rs"]
mod tests;
