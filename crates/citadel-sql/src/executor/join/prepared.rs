//! A join of stored tables that is planned once for all runs of its statement.

use std::sync::Arc;

use citadel_txn::read_txn::{ReadTxn, ReadView};
use parking_lot::RwLock;

use crate::error::Result;
use crate::executor::helpers::{decode_full_row_with_cancel, PartialDecodeCtx};
use crate::executor::key_source::KeySource;
use crate::executor::result_cache::is_table_materialization_cacheable;
use crate::executor::scan::{collect_table, TableRead};
use crate::executor::select::process_select;
use crate::executor::SelectCtx;
use crate::parser::SelectStmt;
use crate::schema::SchemaManager;
use crate::types::{ExecutionResult, TableSchema, Value};

use super::{
    build_combine_projection, build_joined_columns, build_probe_index, exec_join_step_borrowed,
    fetches_by_key, from_column, from_table_rows, join_steps, none_keeps_right_rows, JoinPlan,
    ProbeIndex,
};

/// The join of a statement, planned for the schema that the statement was compiled with. Its
/// methods take that statement.
pub(in crate::executor) struct PreparedJoin {
    tables: Vec<TableSchema>,
    plan: JoinPlan,
    /// The key of the FROM table's only row, if the WHERE clause says it: fetch that row
    /// instead of a scan. What else the clause says is checked after the join, and so is the
    /// key: a joined row without a row of the FROM table has none.
    from_key: Option<KeySource>,
    kept: RwLock<Option<Arc<KeptRows>>>,
}

/// The rows of the joined tables at one commit, for the runs that read the same one.
struct KeptRows {
    commit: u64,
    tables: Vec<(Vec<Vec<Value>>, ProbeIndex)>,
}

/// How many values of the joined tables are kept at most.
const MAX_KEPT_VALUES: usize = 262_144;

impl KeptRows {
    /// The rows in `slot` if they are those of `commit`.
    fn of(slot: &Option<Arc<Self>>, commit: u64) -> Option<Arc<Self>> {
        slot.as_ref().filter(|kept| kept.commit == commit).cloned()
    }

    fn count_values(&self) -> usize {
        let tables = self.tables.iter();
        tables
            .map(|(rows, _)| rows.len() * rows.first().map_or(0, Vec::len))
            .sum()
    }
}

/// The tables that a statement joins, with the names it gives them.
fn named<'t>(sel: &SelectStmt, tables: &'t [TableSchema]) -> Vec<(String, &'t TableSchema)> {
    let names = sel.source_names().map(str::to_ascii_lowercase);
    names.zip(tables).collect()
}

impl PreparedJoin {
    /// None if the join reads another source than stored tables or all of their columns, or if
    /// the rows of a table can differ between two reads of one commit.
    pub(in crate::executor) fn new(schema: &SchemaManager, sel: &SelectStmt) -> Option<Self> {
        let tables = sel.relations().map(|name| {
            let table = schema.get(name)?;
            is_table_materialization_cacheable(schema, table).then(|| table.clone())
        });
        let tables = tables.collect::<Option<Vec<_>>>()?;
        if tables.len() != sel.joins.len() + 1 {
            return None;
        }
        let named = named(sel, &tables);
        let plan = JoinPlan::new(sel, &named)?;
        let (from, joined) = named.split_first()?;
        let from_key = sel.where_clause.as_ref().and_then(|condition| {
            KeySource::find(from.1, condition, |expr| from_column(expr, from, joined))
        });
        Some(Self {
            tables,
            plan,
            from_key,
            kept: RwLock::new(None),
        })
    }

    /// Runs the join on the tables as `txn` sees them.
    pub(in crate::executor) fn run(
        &self,
        txn: &mut impl TableRead,
        sel: &SelectStmt,
    ) -> Result<ExecutionResult> {
        let tables = named(sel, &self.tables);
        let (rows, in_key_order) = self.first_rows(txn, sel, &tables)?;
        self.join(txn, sel, &tables, rows, in_key_order)
    }

    /// The FROM table's rows, and whether they come in primary-key order.
    fn first_rows(
        &self,
        txn: &mut impl TableRead,
        sel: &SelectStmt,
        tables: &[(String, &TableSchema)],
    ) -> Result<(Vec<Vec<Value>>, bool)> {
        let table = tables[0].1;
        let needed = &self.plan.needed[0];
        let mut key = Vec::new();
        let has_key = match &self.from_key {
            Some(source) => source.encode_into(table, &mut key)?,
            None => false,
        };
        if !has_key {
            return from_table_rows(txn, sel, tables, Some(needed));
        }
        let Some(value) = txn.stored_value(table.name.as_bytes(), &key)? else {
            return Ok((Vec::new(), true));
        };
        let cancel = txn.operation_token();
        let cancel = cancel.as_ref();
        let mut columns = table.columns.iter();
        let has_defaults = columns.any(|column| column.default_expr.is_some());
        let row = if has_defaults || table.has_virtual_columns() {
            PartialDecodeCtx::new_with_cancel(table, needed, cancel)?
                .decode_with_cancel(&key, &value, cancel)?
        } else {
            decode_full_row_with_cancel(table, &key, &value, cancel)?
        };
        Ok((vec![row], true))
    }

    fn join(
        &self,
        txn: &mut impl TableRead,
        sel: &SelectStmt,
        tables: &[(String, &TableSchema)],
        from_rows: Vec<Vec<Value>>,
        in_key_order: bool,
    ) -> Result<ExecutionResult> {
        let cancel = txn.operation_token();
        let plan = Some(&self.plan);
        let (rows, columns) = join_steps(txn, sel, tables, from_rows, in_key_order, plan)?;
        process_select(rows, SelectCtx::new(&columns, sel, cancel.as_ref()))
    }

    /// Runs the join on a snapshot, with the rows of the joined tables that an earlier run on
    /// the same commit kept.
    pub(in crate::executor) fn run_on_snapshot(
        &self,
        rtx: &mut ReadTxn<'_>,
        sel: &SelectStmt,
    ) -> Result<ExecutionResult> {
        let commit = rtx.commit_generation();
        let rtx = &mut rtx.view();
        let cancel = rtx.cancel_token().cloned();
        let cancel = cancel.as_ref();
        let tables = named(sel, &self.tables);
        let (mut rows, in_key_order) = self.first_rows(rtx, sel, &tables)?;
        // Before the joined tables are read for nothing.
        if rows.is_empty() && none_keeps_right_rows(&sel.joins) {
            let columns = build_joined_columns(&tables);
            return process_select(rows, SelectCtx::new(&columns, sel, cancel));
        }

        let kept = KeptRows::of(&self.kept.read(), commit);
        let kept = match kept {
            Some(kept) => kept,
            None => {
                // A few key lookups cost less than the scans of whole tables to keep.
                if self.fetches_by_key(rtx, sel, rows.len())? {
                    return self.join(rtx, sel, &tables, rows, in_key_order);
                }
                self.keep(rtx, commit)?
            }
        };

        let mut outer_width = tables[0].1.columns.len();
        for (at, join) in sel.joins.iter().enumerate() {
            let (inner_rows, probe) = &kept.tables[at];
            let inner_width = self.tables[at + 1].columns.len();
            let is_last = at + 1 == sel.joins.len();
            let projection =
                is_last.then(|| build_combine_projection(&self.plan.output, outer_width));
            rows = exec_join_step_borrowed(
                rows,
                inner_rows,
                join,
                outer_width,
                inner_width,
                None,
                projection.as_ref(),
                &self.plan.steps[at],
                Some(probe),
                cancel,
            )?;
            outer_width += inner_width;
        }

        let columns = self.plan.columns_of(&rows, build_joined_columns(&tables));
        process_select(rows, SelectCtx::new(&columns, sel, cancel))
    }

    fn fetches_by_key(
        &self,
        rtx: &mut ReadView<'_, '_>,
        sel: &SelectStmt,
        from_rows: usize,
    ) -> Result<bool> {
        let (join, step) = (&sel.joins[0], &self.plan.steps[0]);
        let pair = fetches_by_key(rtx, join, step, &self.tables[1], from_rows)?;
        Ok(pair.is_some())
    }

    /// Reads the joined tables, once if several runs ask for them at the same time.
    fn keep(&self, rtx: &mut ReadView<'_, '_>, commit: u64) -> Result<Arc<KeptRows>> {
        let mut slot = self.kept.write();
        if let Some(kept) = KeptRows::of(&slot, commit) {
            return Ok(kept);
        }
        let cancel = rtx.cancel_token().cloned();
        let joined = self.tables.iter().zip(&self.plan.needed).skip(1);
        let tables = joined.zip(&self.plan.steps).map(|((table, needed), step)| {
            let rows = collect_table(rtx, table, Some(needed))?;
            let probe = build_probe_index(&rows, step, cancel.as_ref())?;
            Ok((rows, probe))
        });
        let kept = Arc::new(KeptRows {
            commit,
            tables: tables.collect::<Result<_>>()?,
        });
        if kept.count_values() <= MAX_KEPT_VALUES {
            *slot = Some(Arc::clone(&kept));
        }
        Ok(kept)
    }
}
