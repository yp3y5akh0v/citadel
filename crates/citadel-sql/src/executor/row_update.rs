//! SET lists compiled for rows in their stored form. Only the columns that take part in a change
//! are decoded, and only those that it assigns are written.

mod integer_step;

use std::collections::BTreeSet;

use citadel::CancelToken;
use citadel_core::MAX_INLINE_VALUE_SIZE;
use citadel_txn::write_txn::WriteTxn;

use super::changed_columns::ChangedColumns;
use super::helpers::{
    check_cancel, coerce_for_column, detect_fast_gen_eval, eval_fast_gen_with_cancel,
    expr_context_free, FastGenEval, PartialDecodeCtx, RowExpander,
};
use super::row_editor::{RowEditor, RowEditorScratch};
use super::table_writes::{EntryWrites, IndexWrites};
use super::triggers::{FireEvent, FiredTriggers};
use crate::error::{Result, SqlError};
use crate::eval::{eval_expr, holds, truth, EvalCtx, ExcludedRow, SetIndexes};
use crate::parser::{has_subquery, visit_expr, Expr};
use crate::schema::SchemaManager;
use crate::types::{ColumnDef, DataType, IndexDef, TableSchema, Value};

use integer_step::IntegerStep;

/// A column and its place in the stored row.
#[derive(Clone, Copy)]
struct StoredColumn {
    column: usize,
    slot: usize,
}

struct Assignment {
    target: StoredColumn,
    expr: Expr,
    integer: Option<IntegerStep>,
}

struct GeneratedColumn {
    column: usize,
    /// Its place in the stored row. None if it is computed when it is read.
    slot: Option<usize>,
    expr: Expr,
    integer: FastGenEval,
}

struct Check {
    name: String,
    expr: Expr,
}

/// A change of rows that reaches nothing but the rows themselves and their index entries.
pub(super) struct RowUpdate {
    /// A row for which it does not hold stays as it is.
    condition: Option<Expr>,
    assignments: Vec<Assignment>,
    /// The columns made from assigned ones that are stored, or of which something is required.
    generated: Vec<GeneratedColumn>,
    /// The constraints that read a changed column.
    checks: Vec<Check>,
    /// The indexes whose entries can change, by position.
    indexes: Vec<usize>,
    /// Reads what is needed of the row as it was.
    old: PartialDecodeCtx,
    /// Reads what is needed of the row that an INSERT proposed.
    proposed: PartialDecodeCtx,
    /// The columns that stay and are read together with the new values.
    kept: Vec<usize>,
}

impl RowUpdate {
    /// None if a change of these columns reaches further.
    pub(super) fn compile(
        schema: &SchemaManager,
        table: &TableSchema,
        assignments: &[(usize, Expr)],
        condition: Option<&Expr>,
    ) -> Option<Self> {
        let assigned = assignments.iter().map(|(column, _)| *column);
        let changed = ChangedColumns::new(table, assigned.clone());
        // A vector index is stored for the table as a whole and outlives no change of a row.
        if table.has_ann_index() || changed.reach_keys(schema) {
            return None;
        }
        if fires_triggers(schema, table, assigned) {
            return None;
        }
        let before = || {
            let set_list = assignments.iter().map(|(_, expr)| expr);
            set_list.chain(condition)
        };
        if before().any(has_subquery) {
            return None;
        }
        let proposed = before().flat_map(|expr| proposed_columns(table, expr));
        let proposed = BTreeSet::from_iter(proposed);
        // Only an expression that is evaluated may compute a column of the proposed row.
        let is_virtual = |&column: &usize| table.columns[column].is_virtual();
        if proposed.iter().any(is_virtual) {
            return None;
        }
        let checks: Vec<Check> = table
            .checks()
            .filter(|(_, expr)| changed.are_read_by(expr))
            .map(|(name, expr)| Check {
                name: name.into(),
                expr: expr.clone(),
            })
            .collect();
        let indexes: Vec<usize> = (0..table.indices.len())
            .filter(|&position| changed.reach_index(&table.indices[position]))
            .collect();

        let columns = table.column_map();
        let read_by = |expr: &Expr| columns.read_by(expr);
        let of_index = |&position: &usize| table.indices[position].read_columns(columns);
        let required = checks.iter().flat_map(|check| read_by(&check.expr));
        let mut after: BTreeSet<usize> =
            required.chain(indexes.iter().flat_map(of_index)).collect();
        let generated: Vec<GeneratedColumn> = generated_from(table, &changed)
            .filter(|made| {
                let nullable = table.columns[made.column].nullable;
                made.slot.is_some() || !nullable || after.contains(&made.column)
            })
            .collect();
        after.extend(generated.iter().flat_map(|made| read_by(&made.expr)));
        let kept = after.into_iter().filter(|&column| !changed.contain(column));
        let kept: Vec<usize> = kept.collect();
        let old = before().flat_map(read_by);
        let old = old.chain(indexes.iter().flat_map(of_index));
        let old = BTreeSet::from_iter(old.chain(kept.iter().copied()));

        let assignments = assignments.iter().map(|(column, expr)| {
            let target = StoredColumn {
                column: *column,
                slot: table.stored_slot(*column)?,
            };
            Some(Assignment {
                target,
                expr: expr.clone(),
                integer: IntegerStep::of(expr, &table.columns[*column].name),
            })
        });
        Some(Self {
            condition: condition.cloned(),
            assignments: assignments.collect::<Option<_>>()?,
            generated,
            checks,
            old: PartialDecodeCtx::new(table, &Vec::from_iter(old)),
            proposed: PartialDecodeCtx::new(table, &Vec::from_iter(proposed)),
            indexes,
            kept,
        })
    }

    /// Every column with a new value.
    fn made_columns(&self) -> impl Iterator<Item = usize> + '_ {
        let assigned = self.assignments.iter();
        let assigned = assigned.map(|assignment| assignment.target.column);
        assigned.chain(self.generated.iter().map(|made| made.column))
    }

    /// Those that are written.
    fn stored_columns(&self) -> impl Iterator<Item = StoredColumn> + '_ {
        let assigned = self.assignments.iter().map(|assignment| assignment.target);
        assigned.chain(self.generated.iter().filter_map(|made| {
            let column = made.column;
            Some(StoredColumn {
                column,
                slot: made.slot?,
            })
        }))
    }

    /// The columns that are written, each with its place in the stored row.
    pub(super) fn written_slots<'t>(
        &'t self,
        table: &'t TableSchema,
    ) -> impl Iterator<Item = (usize, &'t ColumnDef)> {
        let written = self.stored_columns();
        written.map(|written| (written.slot, &table.columns[written.column]))
    }

    pub(super) fn reaches_an_index(&self) -> bool {
        !self.indexes.is_empty()
    }

    /// Whether what it evaluates beside the SET list is the same in every session.
    pub(super) fn is_context_free(&self, table: &TableSchema) -> bool {
        let of_checks = self.checks.iter().map(|check| &check.expr);
        let indexes = self.indexes.iter();
        let indexes = indexes.map(|&position| &table.indices[position]);
        let mut expressions = of_checks.chain(indexes.flat_map(IndexDef::expressions));
        expressions.all(expr_context_free)
    }

    /// Whether each change leaves the stored row as long as it is.
    pub(super) fn keeps_length(&self, table: &TableSchema) -> bool {
        let assigned = |assignment: &Assignment| {
            let column = &table.columns[assignment.target.column];
            let stays_null = || {
                let integer = column.data_type == DataType::Integer;
                integer && assignment.integer.is_some_and(IntegerStep::keeps_null)
            };
            default_has_its_type(column)
                && if column.nullable {
                    stays_null()
                } else {
                    has_fixed_width(column.data_type)
                }
        };
        let mut generated = self.generated.iter().filter(|made| made.slot.is_some());
        self.assignments.iter().all(assigned)
            && generated.all(|made| {
                let column = &table.columns[made.column];
                !column.nullable && has_fixed_width(column.data_type)
            })
    }
}

fn fires_triggers(
    schema: &SchemaManager,
    table: &TableSchema,
    assigned: impl Iterator<Item = usize>,
) -> bool {
    let names = assigned.map(|column| table.columns[column].name.clone());
    let changed_columns: Vec<String> = names.collect();
    let event = FireEvent::Update {
        changed_columns: &changed_columns,
    };
    FiredTriggers::new(schema, &table.name, event).any()
}

fn generated_from<'t>(
    table: &'t TableSchema,
    changed: &'t ChangedColumns<'_>,
) -> impl Iterator<Item = GeneratedColumn> + 't {
    let changed = (0..table.columns.len()).filter(|&column| changed.contain(column));
    changed.filter_map(|column| {
        let expr = table.columns[column].generated_expr.as_ref()?;
        Some(GeneratedColumn {
            column,
            slot: table.stored_slot(column),
            expr: expr.clone(),
            integer: detect_fast_gen_eval(expr, table),
        })
    })
}

/// The columns that an expression reads of the row an INSERT proposed.
fn proposed_columns(table: &TableSchema, expr: &Expr) -> Vec<usize> {
    let mut columns = Vec::new();
    visit_expr(expr, &mut |node| {
        if let Expr::QualifiedColumn { table: row, column } = node {
            if row.eq_ignore_ascii_case("excluded") {
                columns.extend(table.column_index(column));
            }
        }
    });
    columns
}

fn has_fixed_width(data_type: DataType) -> bool {
    matches!(
        data_type,
        DataType::Integer
            | DataType::Real
            | DataType::Boolean
            | DataType::Date
            | DataType::Time
            | DataType::Timestamp
            | DataType::Interval
    )
}

/// Whether a row from before the column was added gets a value of the column's own type.
fn default_has_its_type(column: &ColumnDef) -> bool {
    match &column.default_expr {
        None => true,
        Some(Expr::Literal(value)) => {
            value.data_type() == column.data_type || value.is_null() && column.nullable
        }
        Some(_) => false,
    }
}

/// The values of the row at hand, as far as they are read. Reused from row to row.
#[derive(Default)]
pub(super) struct RowValues {
    old: Vec<Value>,
    new: Vec<Value>,
    proposed: Vec<Value>,
}

/// What changing rows works with. Kept from statement to statement.
#[derive(Default)]
pub(super) struct UpdateScratch {
    /// The key and the stored form of a row that is changed by itself.
    pub(super) key: Vec<u8>,
    pub(super) row: Vec<u8>,
    pub(super) values: RowValues,
    pub(super) editor: RowEditorScratch,
    pub(super) expander: RowExpander,
}

impl UpdateScratch {
    /// Drops the values of the last row and gives back memory that only a long row needed.
    pub(super) fn shrink(&mut self) {
        let RowValues { old, new, proposed } = &mut self.values;
        for values in [old, new, proposed] {
            values.fill(Value::Null);
        }
        for buffer in [&mut self.row, &mut self.editor.rebuilt] {
            if buffer.capacity() > MAX_INLINE_VALUE_SIZE {
                *buffer = Vec::new();
            }
        }
    }
}

/// One statement that makes the same change to rows of a table.
pub(super) struct RowUpdater<'u> {
    update: &'u RowUpdate,
    sets: SetIndexes<'u>,
    table: &'u TableSchema,
    cancel: Option<CancelToken>,
    values: &'u mut RowValues,
    /// Whether an INSERT proposed a row, which the SET list can read as `excluded`.
    has_proposed: bool,
    indexes: Vec<IndexWrites<'u>>,
}

impl<'u> RowUpdater<'u> {
    pub(super) fn new(
        update: &'u RowUpdate,
        table: &'u TableSchema,
        cancel: Option<CancelToken>,
        values: &'u mut RowValues,
    ) -> Self {
        values.new.resize(table.columns.len(), Value::Null);
        let indexes = update.indexes.iter();
        let indexes = indexes.map(|&position| IndexWrites::new(table, &table.indices[position]));
        let sets = SetIndexes::new(
            update
                .assignments
                .iter()
                .map(|assignment| &assignment.expr)
                .chain(&update.condition),
            table.column_map(),
        );
        Self {
            update,
            sets,
            table,
            cancel,
            values,
            has_proposed: false,
            indexes: indexes.collect(),
        }
    }

    /// Reads what the next change needs of the row that an INSERT proposed.
    pub(super) fn propose(&mut self, key: &[u8], row: &[u8]) -> Result<()> {
        self.has_proposed = true;
        let (decoder, proposed) = (&self.update.proposed, &mut self.values.proposed);
        decoder.decode_into_with_cancel(key, row, proposed, self.cancel.as_ref())
    }

    /// Changes a stored row and notes what becomes of its index entries. Returns whether the
    /// condition holds for it.
    pub(super) fn change(&mut self, key: &'u [u8], row: &mut RowEditor<'_>) -> Result<bool> {
        if !self.change_row(key, row)? {
            return Ok(false);
        }
        let RowValues { old, new, .. } = &*self.values;
        for index in &mut self.indexes {
            index.replace((old, key), (new, key), self.cancel.as_ref())?;
        }
        Ok(true)
    }

    /// Changes a stored row, and leaves its index entries.
    pub(super) fn change_row(&mut self, key: &[u8], row: &mut RowEditor<'_>) -> Result<bool> {
        let (update, table) = (self.update, self.table);
        let (names, strict) = (table.column_map(), table.is_strict());
        let cancel = self.cancel.as_ref();
        check_cancel(cancel)?;
        let RowValues { old, new, proposed } = &mut *self.values;
        row.decode(&update.old, key, old, cancel)?;

        // Made only for what needs the evaluator.
        let before = || {
            let mut ctx = EvalCtx::new(names, old).with_cancel(cancel);
            ctx.excluded = self.has_proposed.then_some(ExcludedRow {
                col_map: names,
                row: proposed,
            });
            ctx
        };
        if let Some(condition) = &update.condition {
            if !holds(&self.sets.eval(condition, &before(), None)?)? {
                return Ok(false);
            }
        }
        for assignment in &update.assignments {
            let column = assignment.target.column;
            let step = assignment.integer.and_then(|step| step.apply(&old[column]));
            let value =
                step.unwrap_or_else(|| self.sets.eval(&assignment.expr, &before(), None))?;
            new[column] = coerce_for_column(value, &table.columns[column], strict)?;
        }
        for &column in &update.kept {
            new[column] = old[column].clone();
        }
        for made in &update.generated {
            let value = eval_fast_gen_with_cancel(&made.integer, &made.expr, new, names, cancel)?;
            new[made.column] = coerce_for_column(value, &table.columns[made.column], strict)?;
        }
        for column in update.made_columns() {
            let definition = &table.columns[column];
            if new[column].is_null() && !definition.nullable {
                return Err(SqlError::NotNullViolation(definition.name.clone()));
            }
        }
        for check in &update.checks {
            let after = EvalCtx::new(names, new).with_cancel(cancel);
            let value = eval_expr(&check.expr, &after)?;
            if truth(&value)? == Some(false) {
                return Err(SqlError::CheckViolation(check.name.clone()));
            }
        }
        for written in update.stored_columns() {
            row.patch(written.slot, &new[written.column])?;
        }
        Ok(true)
    }

    /// Changes the index entries of all rows that have changed.
    pub(super) fn finish(self, wtx: &mut WriteTxn<'_>) -> Result<()> {
        if self.indexes.is_empty() {
            return Ok(());
        }
        EntryWrites::sorted(self.indexes, self.cancel.as_ref())?.write(wtx)
    }
}

#[cfg(test)]
#[path = "row_update_tests.rs"]
mod tests;
