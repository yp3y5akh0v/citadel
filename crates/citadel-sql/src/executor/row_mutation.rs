//! Row changes of UPDATE, DELETE and the UPDATE half of UPSERT, with the actions of foreign keys
//! that name the rows.
//!
//! The rows of a statement change together: a key may pass from one of them to another, and no
//! row is judged by the state that a part of the statement leaves. Row triggers are fired around
//! each row by itself, unless the rows depend on each other.

mod references;
mod store;

use std::borrow::Cow;
use std::rc::Rc;

use citadel_txn::write_txn::WriteTxn;
use rustc_hash::FxHashMap;

use crate::error::{Result, SqlError};
use crate::eval::{eval_expr, truth, EvalCtx, SetIndexes};
use crate::parser::{Expr, SelectColumn, TriggerTiming, UpdateStmt};
use crate::schema::SchemaManager;
use crate::types::{ColumnDef, ExecutionResult, TableSchema, Value};

use super::helpers::*;
use super::triggers::{self, FireEvent, FiredTriggers};

use references::{ChildReference, ReferenceCheck};
use store::KeyMoves;

pub(super) type KeyedRow = (Vec<u8>, Vec<Value>);

struct RowChange {
    /// The key under which the row is stored, so the old one until the row changes.
    key: Vec<u8>,
    old: Vec<Value>,
    new: Option<Vec<Value>>,
    /// Which SET list of the operation gave the new values.
    set_list: usize,
}

impl RowChange {
    /// The values the row has, or had last.
    fn values(&self) -> &[Value] {
        self.new.as_deref().unwrap_or(&self.old)
    }
}

/// How a row gets its new values again after a trigger changed it.
enum Mutation<'a> {
    Delete,
    /// The SET list of the statement, or one for each parent whose children the rows are.
    Update(Vec<Cow<'a, [(String, Expr)]>>),
    /// Conflict expressions have already been evaluated against OLD/EXCLUDED.
    EvaluatedUpdate,
    /// SET expressions were bound to each row before any row changed.
    BoundUpdate,
}

/// Gives one row its own SET expressions, with the subqueries that read the
/// row bound to it and run against the writer.
pub(super) type BindRow<'b> =
    dyn FnMut(&mut WriteTxn<'_>, &[Value]) -> Result<Vec<(String, Expr)>> + 'b;

/// What changing rows of a table sets off, worked out once for a statement.
struct Target<'a> {
    table: &'a TableSchema,
    /// Names of the assigned columns; None for a DELETE.
    changed_columns: Option<Vec<String>>,
    children: Vec<Rc<ChildReference<'a>>>,
    triggers: FiredTriggers,
}

impl<'a> Target<'a> {
    fn new(
        schema: &'a SchemaManager,
        table: &'a TableSchema,
        changed_columns: Option<Vec<String>>,
    ) -> Result<Self> {
        let triggers = FiredTriggers::new(schema, &table.name, event(changed_columns.as_deref()));
        Ok(Self {
            table,
            changed_columns,
            children: ChildReference::all(schema, table)?,
            triggers,
        })
    }

    fn deleting(&self) -> bool {
        self.changed_columns.is_none()
    }

    fn sets_off_nothing(&self) -> bool {
        self.children.is_empty() && !self.triggers.any()
    }

    /// Whether an update assigns one of these columns, even its own value.
    fn assigns(&self, columns: &[u16]) -> bool {
        columns.iter().any(|&i| {
            let name = &self.table.columns[i as usize].name;
            let mut assigned = self.changed_columns.iter().flatten();
            assigned.any(|column| column.eq_ignore_ascii_case(name))
        })
    }

    fn fire_statement(
        &self,
        wtx: &mut WriteTxn<'_>,
        schema: &SchemaManager,
        timing: TriggerTiming,
        old_rows: &[Vec<Value>],
        new_rows: &[Vec<Value>],
    ) -> Result<()> {
        let event = event(self.changed_columns.as_deref());
        triggers::fire_statement_triggers(
            wtx, schema, self.table, timing, event, old_rows, new_rows,
        )
    }

    fn fire_row(
        &self,
        wtx: &mut WriteTxn<'_>,
        schema: &SchemaManager,
        timing: TriggerTiming,
        row: &RowChange,
    ) -> Result<()> {
        let event = event(self.changed_columns.as_deref());
        let (old, new) = (Some(&row.old[..]), row.new.as_deref());
        triggers::fire_row_triggers(wtx, schema, self.table, timing, event, old, new)
    }
}

fn event(changed_columns: Option<&[String]>) -> FireEvent<'_> {
    match changed_columns {
        Some(changed_columns) => FireEvent::Update { changed_columns },
        None => FireEvent::Delete,
    }
}

struct MutationResult {
    count: u64,
    rows: Vec<ReturningRow>,
}

impl MutationResult {
    fn project(
        self,
        table: &TableSchema,
        returning: Option<&[SelectColumn]>,
        cancel: Option<&citadel::CancelToken>,
    ) -> Result<ExecutionResult> {
        match returning {
            Some(columns) => Ok(ExecutionResult::Query(project_returning(
                table, columns, &self.rows, cancel,
            )?)),
            None => Ok(ExecutionResult::RowsAffected(self.count)),
        }
    }
}

/// The UPDATE half of one INSERT ... ON CONFLICT statement. Rows enter the
/// mutation engine immediately, while transitions and NO ACTION checks retain
/// statement scope across all input rows.
pub(super) struct ConflictUpdates<'a> {
    schema: &'a SchemaManager,
    target: Rc<Target<'a>>,
    old_rows: Vec<Vec<Value>>,
    new_rows: Vec<Vec<Value>>,
    checks: Vec<ReferenceCheck<'a>>,
}

impl<'a> ConflictUpdates<'a> {
    pub(super) fn begin(
        wtx: &mut WriteTxn<'_>,
        schema: &'a SchemaManager,
        table: &'a TableSchema,
        assigned_columns: impl Iterator<Item = usize>,
    ) -> Result<Self> {
        // Only UPDATE OF triggers and explicitly reassigned child references
        // need column names. Parent actions and indexes compare OLD/NEW values.
        let named =
            !table.foreign_keys.is_empty() || triggers::has_update_triggers(schema, &table.name);
        let changed_columns = if named {
            assigned_columns
                .map(|i| table.columns[i].name.clone())
                .collect()
        } else {
            Vec::new()
        };
        let target = Target::new(schema, table, Some(changed_columns))?;
        if target.triggers.before_statement {
            target.fire_statement(wtx, schema, TriggerTiming::Before, &[], &[])?;
        }
        Ok(Self {
            schema,
            target: Rc::new(target),
            old_rows: Vec::new(),
            new_rows: Vec::new(),
            checks: Vec::new(),
        })
    }

    pub(super) fn apply(
        &mut self,
        wtx: &mut WriteTxn<'_>,
        key: &[u8],
        old: Vec<Value>,
        new: Vec<Value>,
        capture_rows: bool,
    ) -> Result<Option<(Vec<Value>, Vec<Value>)>> {
        let transitions = self.target.triggers.after_statement;
        let row = RowChange {
            key: key.to_vec(),
            old,
            new: Some(new),
            set_list: 0,
        };
        let target = Rc::clone(&self.target);
        let mutation = Mutation::EvaluatedUpdate;
        let operation = Operation {
            // The conflict lookup immediately precedes expression evaluation.
            refresh_rows: false,
            statement_triggers: false,
            ..Operation::new(target, mutation, vec![row], capture_rows || transitions)
        };
        let mut result = run(wtx, self.schema, operation, &mut self.checks, None)?;
        if !capture_rows && !transitions {
            return Ok(None);
        }
        let Some((Some(old), Some(new))) = result.rows.pop() else {
            return Err(SqlError::Unsupported(
                "conflict update did not produce a row".into(),
            ));
        };
        if !capture_rows {
            self.old_rows.push(old);
            self.new_rows.push(new);
            return Ok(None);
        }
        if transitions {
            self.old_rows.push(old.clone());
            self.new_rows.push(new.clone());
        }
        Ok(Some((old, new)))
    }

    pub(super) fn after_rows(&self, wtx: &mut WriteTxn<'_>) -> Result<()> {
        if !self.target.triggers.after_statement {
            return Ok(());
        }
        let timing = TriggerTiming::After;
        let (old_rows, new_rows) = (&self.old_rows, &self.new_rows);
        self.target
            .fire_statement(wtx, self.schema, timing, old_rows, new_rows)
    }

    pub(super) fn finish(self, wtx: &mut WriteTxn<'_>) -> Result<()> {
        references::check_kept_references(wtx, self.schema, self.checks)
    }
}

/// `bind` computes the initial SET values before mutation. `refresh_bound`
/// permits rebinding a row changed by an earlier trigger when the binder
/// retains a stable snapshot for its closed subqueries.
pub(super) fn update_rows(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    table: &TableSchema,
    stmt: &UpdateStmt,
    rows: Vec<KeyedRow>,
    mut bind: Option<&mut BindRow<'_>>,
    refresh_bound: bool,
) -> Result<ExecutionResult> {
    let sets = SetIndexes::new(
        stmt.assignments.iter().map(|(_, expr)| expr),
        table.column_map(),
    );
    let mut changes = Vec::with_capacity(rows.len());
    for (key, old) in rows {
        check_cancel(wtx.cancel_token())?;
        let new = match bind.as_deref_mut() {
            Some(bind) => {
                let assignments = bind(wtx, &old)?;
                evaluate_update(table, &assignments, &old, wtx.cancel_token())?
            }
            None => {
                evaluate_assignments(table, &stmt.assignments, &old, wtx.cancel_token(), &sets)?
            }
        };
        changes.push(RowChange {
            key,
            old,
            new: Some(new),
            set_list: 0,
        });
    }
    let mutation = match bind {
        Some(_) => Mutation::BoundUpdate,
        None => Mutation::Update(vec![Cow::Borrowed(&stmt.assignments)]),
    };
    let target = Rc::new(Target::new(schema, table, Some(stmt.assigned_columns()))?);
    let operation = Operation::new(target, mutation, changes, stmt.returning.is_some());
    let bind = bind.filter(|_| refresh_bound);
    let mut checks = Vec::new();
    let result = run(wtx, schema, operation, &mut checks, bind)?;
    references::check_kept_references(wtx, schema, checks)?;
    result.project(table, stmt.returning.as_deref(), wtx.cancel_token())
}

pub(super) fn delete_rows(
    wtx: &mut WriteTxn<'_>,
    schema: &SchemaManager,
    table: &TableSchema,
    returning: Option<Vec<SelectColumn>>,
    rows: Vec<KeyedRow>,
) -> Result<ExecutionResult> {
    let changes = rows
        .into_iter()
        .map(|(key, old)| RowChange {
            key,
            old,
            new: None,
            set_list: 0,
        })
        .collect();
    let target = Rc::new(Target::new(schema, table, None)?);
    let operation = Operation::new(target, Mutation::Delete, changes, returning.is_some());
    let mut checks = Vec::new();
    let result = run(wtx, schema, operation, &mut checks, None)?;
    references::check_kept_references(wtx, schema, checks)?;
    result.project(table, returning.as_deref(), wtx.cancel_token())
}

fn evaluate_update(
    table: &TableSchema,
    assignments: &[(String, Expr)],
    old: &[Value],
    cancel: Option<&citadel::CancelToken>,
) -> Result<Vec<Value>> {
    evaluate_assignments(table, assignments, old, cancel, &SetIndexes::default())
}

fn evaluate_assignments(
    table: &TableSchema,
    assignments: &[(String, Expr)],
    old: &[Value],
    cancel: Option<&citadel::CancelToken>,
    sets: &SetIndexes<'_>,
) -> Result<Vec<Value>> {
    let mut new = old.to_vec();
    let col_map = table.column_map();
    for (name, expr) in assignments {
        let position = table
            .column_index(name)
            .ok_or_else(|| SqlError::ColumnNotFound(name.clone()))?;
        let column = &table.columns[position];
        if column.generated_kind.is_some() {
            return Err(SqlError::CannotUpdateGeneratedColumn(column.name.clone()));
        }
        let value = sets.eval(expr, &EvalCtx::new(col_map, old).with_cancel(cancel), None)?;
        new[position] = coerce_update_column(value, column, table.is_strict())?;
    }
    for column in &table.columns {
        if column.generated_kind.is_some() {
            let value = eval_expr(
                column.generated_expr.as_ref().unwrap(),
                &EvalCtx::new(col_map, &new).with_cancel(cancel),
            )?;
            new[column.position as usize] = coerce_update_column(value, column, table.is_strict())?;
        }
    }
    Ok(new)
}

fn coerce_update_column(value: Value, column: &ColumnDef, strict: bool) -> Result<Value> {
    if value.is_null() {
        Ok(Value::Null)
    } else {
        coerce_for_column(value, column, strict)
    }
}

/// Checks NOT NULL and CHECK constraints.
fn check_row(
    table: &TableSchema,
    new: &[Value],
    cancel: Option<&citadel::CancelToken>,
) -> Result<()> {
    let col_map = table.column_map();
    let violates = |expr: &Expr| -> Result<bool> {
        let value = eval_expr(expr, &EvalCtx::new(col_map, new).with_cancel(cancel))?;
        Ok(truth(&value)? == Some(false))
    };
    for column in &table.columns {
        if !column.nullable && new[column.position as usize].is_null() {
            return Err(SqlError::NotNullViolation(column.name.clone()));
        }
        if let Some(expr) = &column.check_expr {
            if violates(expr)? {
                let name = column.check_name.as_deref().unwrap_or(&column.name);
                return Err(SqlError::CheckViolation(name.into()));
            }
        }
    }
    for constraint in &table.check_constraints {
        if violates(&constraint.expr)? {
            let name = constraint.name.as_deref().unwrap_or(&constraint.sql);
            return Err(SqlError::CheckViolation(name.into()));
        }
    }
    Ok(())
}

/// Rows of one table that a statement or a referential action changes.
struct Operation<'a> {
    target: Rc<Target<'a>>,
    mutation: Mutation<'a>,
    rows: std::vec::IntoIter<RowChange>,
    rows_per_step: usize,
    refresh_rows: bool,
    statement_triggers: bool,
    capture_rows: bool,
    old_rows: Vec<Vec<Value>>,
    new_rows: Vec<Vec<Value>>,
    returning_rows: Vec<ReturningRow>,
    count: u64,
}

/// Rows that changed together, and how far the actions on their children have come.
struct Step {
    rows: Vec<RowChange>,
    /// The keys that updated rows had before.
    old_keys: Vec<Vec<u8>>,
    /// How an update moved the key that each reference to the table names.
    moves: Vec<KeyMoves>,
    next_child: usize,
    next_row: usize,
    /// An action changed rows, maybe some of these.
    acted: bool,
    /// Where the row with a key is. Filled when an action moves rows of this table.
    positions: FxHashMap<Vec<u8>, usize>,
}

impl Step {
    /// Keeps hold of rows that an action of their own statement moved to another key.
    fn follow(&mut self, changed: &Step) {
        let moved = changed.old_keys.iter().zip(&changed.rows);
        let mut moved = moved.filter(|(old, row)| **old != row.key).peekable();
        if moved.peek().is_none() {
            return;
        }
        if self.positions.is_empty() {
            let keys = self.rows.iter().map(|row| row.key.clone());
            self.positions = keys.zip(0..).collect();
        }
        // The rows may have taken each other's keys, so all leave the map before one returns.
        let moved: Vec<_> = moved
            .filter_map(|(old, row)| Some((self.positions.remove(old)?, &row.key)))
            .collect();
        for (position, key) in moved {
            self.rows[position].key.clone_from(key);
            self.positions.insert(key.clone(), position);
        }
    }
}

impl<'a> Operation<'a> {
    fn new(
        target: Rc<Target<'a>>,
        mutation: Mutation<'a>,
        rows: Vec<RowChange>,
        capture_rows: bool,
    ) -> Self {
        Self {
            target,
            mutation,
            rows: rows.into_iter(),
            rows_per_step: usize::MAX,
            refresh_rows: true,
            statement_triggers: true,
            capture_rows,
            old_rows: Vec::new(),
            new_rows: Vec::new(),
            returning_rows: Vec::new(),
            count: 0,
        }
    }

    /// Fires the BEFORE STATEMENT triggers and decides how many rows change in one step.
    fn start(
        &mut self,
        wtx: &mut WriteTxn<'_>,
        schema: &SchemaManager,
        mut bind: Option<&mut BindRow<'_>>,
    ) -> Result<()> {
        let target = Rc::clone(&self.target);
        let table = target.table;
        check_cancel(wtx.cancel_token())?;
        schema.mark_dml(&table.name);
        if table.has_ann_index() {
            super::ann_persist::purge_segment(wtx, &table.name)?;
        }
        if self.statement_triggers && target.triggers.before_statement {
            let rows = self.rows.as_slice();
            let old_rows: Vec<_> = rows.iter().map(|row| row.old.clone()).collect();
            let new_rows: Vec<_> = rows.iter().filter_map(|row| row.new.clone()).collect();
            target.fire_statement(wtx, schema, TriggerTiming::Before, &old_rows, &new_rows)?;
            let mut refreshed = Vec::with_capacity(old_rows.len());
            for mut row in std::mem::take(&mut self.rows) {
                if self.refresh(wtx, &mut row, bind.as_deref_mut())?.is_some() {
                    refreshed.push(row);
                }
            }
            self.rows = refreshed.into_iter();
        }
        if target.triggers.any_row() && !self.rows_depend(schema, wtx.cancel_token())? {
            self.rows_per_step = 1;
        }
        Ok(())
    }

    /// Whether what becomes of one row can depend on the others.
    fn rows_depend(
        &self,
        schema: &SchemaManager,
        cancel: Option<&citadel::CancelToken>,
    ) -> Result<bool> {
        let rows = self.rows.as_slice();
        Ok(rows.len() > 1
            && (references::act_on_each_other(schema, &self.target, rows)
                || store::keys_pass_between_rows(self.target.table, rows, cancel)?))
    }

    /// Reads a row again after triggers ran, and returns it as stored. None if one removed the
    /// row. If one changed it, its new values are computed again.
    fn refresh(
        &self,
        wtx: &mut WriteTxn<'_>,
        row: &mut RowChange,
        bind: Option<&mut BindRow<'_>>,
    ) -> Result<Option<Vec<u8>>> {
        let table = self.target.table;
        let Some(stored) = wtx
            .table_get(table.name.as_bytes(), &row.key)
            .map_err(SqlError::Storage)?
        else {
            return Ok(None);
        };
        if !self.refresh_rows {
            return Ok(Some(stored));
        }
        let current = decode_full_row_with_cancel(table, &row.key, &stored, wtx.cancel_token())?;
        let unchanged = current.len() == row.old.len()
            && current.iter().zip(&row.old).all(|(a, b)| a.bit_eq(b));
        if unchanged {
            return Ok(Some(stored));
        }
        row.new = match &self.mutation {
            Mutation::Delete => None,
            Mutation::Update(set_lists) => Some(evaluate_update(
                table,
                &set_lists[row.set_list],
                &current,
                wtx.cancel_token(),
            )?),
            Mutation::EvaluatedUpdate => {
                return Err(SqlError::Unsupported(
                    "conflict row changed after expression evaluation".into(),
                ))
            }
            Mutation::BoundUpdate => {
                let Some(bind) = bind else {
                    return Err(SqlError::Unsupported(
                        "SET subqueries that read the row, for a row a trigger changed earlier in \
                         the same UPDATE"
                            .into(),
                    ));
                };
                let assignments = bind(wtx, &current)?;
                Some(evaluate_update(
                    table,
                    &assignments,
                    &current,
                    wtx.cancel_token(),
                )?)
            }
        };
        row.old = current;
        Ok(Some(stored))
    }

    /// Changes the next rows. None once all have changed.
    fn change_rows(
        &mut self,
        wtx: &mut WriteTxn<'_>,
        schema: &SchemaManager,
        bind: Option<&mut BindRow<'_>>,
    ) -> Result<Option<Step>> {
        let rows: Vec<_> = self.rows.by_ref().take(self.rows_per_step).collect();
        if rows.is_empty() {
            return Ok(None);
        }
        let target = Rc::clone(&self.target);
        let table = target.table;
        let mut rows = if target.triggers.any_row() {
            self.fire_before_rows(wtx, schema, rows, bind)?
        } else {
            rows
        };
        for new in rows.iter().filter_map(|row| row.new.as_deref()) {
            check_row(table, new, wtx.cancel_token())?;
        }
        let moves: Vec<_> = if target.deleting() {
            Vec::new()
        } else {
            let children = target.children.iter();
            children.map(|child| child.key_moves(&rows)).collect()
        };
        references::check_new_references(wtx, schema, &target, &rows, &moves)?;
        for child in &target.children {
            child.check_restrict(wtx, &rows, target.deleting())?;
        }
        let old_keys = if target.deleting() {
            store::delete_rows(wtx, table, &rows)?;
            Vec::new()
        } else {
            store::update_rows(wtx, table, &mut rows)?
        };
        Ok(Some(Step {
            rows,
            old_keys,
            moves,
            next_child: 0,
            next_row: 0,
            acted: false,
            positions: FxHashMap::default(),
        }))
    }

    /// Fires the BEFORE ROW triggers. Each may change rows whose turn is still to come, and none
    /// of those whose triggers have run.
    fn fire_before_rows(
        &self,
        wtx: &mut WriteTxn<'_>,
        schema: &SchemaManager,
        rows: Vec<RowChange>,
        mut bind: Option<&mut BindRow<'_>>,
    ) -> Result<Vec<RowChange>> {
        let mut ready = Vec::with_capacity(rows.len());
        // OLD can contain an evaluated default for a field absent on disk.
        // Compare physical rows so checking trigger side effects does not
        // evaluate volatile defaults a second time.
        let mut stored = Vec::new();
        for mut row in rows {
            let Some(before) = self.refresh(wtx, &mut row, bind.as_deref_mut())? else {
                continue;
            };
            if self.target.triggers.before_row {
                self.target
                    .fire_row(wtx, schema, TriggerTiming::Before, &row)?;
                stored.push(before);
            }
            ready.push(row);
        }
        for (row, before) in ready.iter().zip(stored) {
            let after = wtx
                .table_get(self.target.table.name.as_bytes(), &row.key)
                .map_err(SqlError::Storage)?;
            if after != Some(before) {
                return Err(SqlError::Unsupported(
                    "a BEFORE trigger cannot modify or delete the row being processed".into(),
                ));
            }
        }
        Ok(ready)
    }

    /// Runs the actions on the children of changed rows, up to one that changes rows in turn.
    fn next_action(
        &self,
        wtx: &mut WriteTxn<'_>,
        schema: &'a SchemaManager,
        step: &mut Step,
        checks: &mut Vec<ReferenceCheck<'a>>,
    ) -> Result<Option<Operation<'a>>> {
        while let Some(child) = self.target.children.get(step.next_child) {
            let moves = step.moves.get(step.next_child);
            while step.next_row < step.rows.len() {
                // Of parents that take each other's keys, all children are found before any of
                // them changes, or some would follow two parents in turn.
                let together = step.next_row == 0 && moves.is_some_and(KeyMoves::pass_between_rows);
                let end = if together {
                    step.rows.len()
                } else {
                    step.next_row + 1
                };
                let parents = &step.rows[step.next_row..end];
                step.next_row = end;
                let operation = child.act(wtx, schema, parents, moves, checks)?;
                if operation.is_some() {
                    step.acted = true;
                    return Ok(operation);
                }
            }
            step.next_row = 0;
            step.next_child += 1;
        }
        Ok(None)
    }

    /// Whether AFTER STATEMENT triggers will read the changed rows.
    fn keeps_transitions(&self) -> bool {
        self.statement_triggers && self.target.triggers.after_statement
    }

    /// Fires the AFTER ROW triggers and keeps the rows for whoever reads them later.
    fn finish_rows(
        &mut self,
        wtx: &mut WriteTxn<'_>,
        schema: &SchemaManager,
        step: Step,
    ) -> Result<()> {
        self.count += step.rows.len() as u64;
        let after_row = self.target.triggers.after_row;
        if !after_row && !self.capture_rows && !self.keeps_transitions() {
            return Ok(());
        }
        let table = self.target.table;
        for mut row in step.rows {
            check_cancel(wtx.cancel_token())?;
            // A self-referencing cascade can update this row again. Expose
            // that stored result to AFTER triggers, transitions and RETURNING.
            if step.acted && row.new.is_some() {
                let stored = wtx
                    .table_get(table.name.as_bytes(), &row.key)
                    .map_err(SqlError::Storage)?;
                if let Some(stored) = stored {
                    let cancel = wtx.cancel_token();
                    let current = decode_full_row_with_cancel(table, &row.key, &stored, cancel)?;
                    row.new = Some(current);
                }
            }
            if after_row {
                self.target
                    .fire_row(wtx, schema, TriggerTiming::After, &row)?;
            }
            if self.keeps_transitions() {
                self.old_rows.push(row.old.clone());
                self.new_rows.extend(row.new.clone());
            }
            if self.capture_rows {
                self.returning_rows.push((Some(row.old), row.new));
            }
        }
        Ok(())
    }

    fn finish(self, wtx: &mut WriteTxn<'_>, schema: &SchemaManager) -> Result<MutationResult> {
        if self.keeps_transitions() {
            let timing = TriggerTiming::After;
            self.target
                .fire_statement(wtx, schema, timing, &self.old_rows, &self.new_rows)?;
        }
        Ok(MutationResult {
            count: self.count,
            rows: self.returning_rows,
        })
    }
}

/// Carries out an operation and everything it sets off, without recursion.
fn run<'a>(
    wtx: &mut WriteTxn<'_>,
    schema: &'a SchemaManager,
    mut operation: Operation<'a>,
    checks: &mut Vec<ReferenceCheck<'a>>,
    mut bind: Option<&mut BindRow<'_>>,
) -> Result<MutationResult> {
    // Operations whose actions wait until the rows of their children have changed.
    let mut waiting: Vec<(Operation<'a>, Step)> = Vec::new();
    operation.start(wtx, schema, bind.as_deref_mut())?;
    loop {
        check_cancel(wtx.cancel_token())?;
        let mut step = match operation.change_rows(wtx, schema, bind.as_deref_mut())? {
            Some(step) => {
                for (parents, changed) in &mut waiting {
                    if parents.target.table.name == operation.target.table.name {
                        changed.follow(&step);
                    }
                }
                step
            }
            None => {
                let result = operation.finish(wtx, schema)?;
                let Some((parents, step)) = waiting.pop() else {
                    return Ok(result);
                };
                operation = parents;
                step
            }
        };
        match operation.next_action(wtx, schema, &mut step, checks)? {
            Some(mut children) => {
                children.start(wtx, schema, None)?;
                waiting.push((std::mem::replace(&mut operation, children), step));
            }
            None => operation.finish_rows(wtx, schema, step)?,
        }
    }
}
