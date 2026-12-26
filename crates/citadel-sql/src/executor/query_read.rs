//! What a query runs on: a snapshot, or a write transaction, which also sees its own changes.

use citadel_txn::read_txn::ReadView;
use citadel_txn::write_txn::WriteTxn;

use crate::error::{Result, SqlError};

use super::ann_topk::AnnScan;
use super::scan::TableRead;
use super::select::{AggState, StreamAggPlan};

pub(super) trait QueryRead: TableRead + AnnScan {
    /// Runs an INSERT, UPDATE or DELETE that a WITH clause holds. A snapshot refuses it.
    fn change<T>(&mut self, change: impl FnOnce(&mut WriteTxn<'_>) -> Result<T>) -> Result<T>;

    /// The aggregates of `plan` over every row of `table`.
    fn fold_table(&mut self, plan: &StreamAggPlan<'_>, table: &[u8]) -> Result<Vec<AggState>>;
}

impl QueryRead for ReadView<'_, '_> {
    fn change<T>(&mut self, _change: impl FnOnce(&mut WriteTxn<'_>) -> Result<T>) -> Result<T> {
        Err(SqlError::Unsupported(
            "DML CTE bodies require an active write transaction".into(),
        ))
    }

    fn fold_table(&mut self, plan: &StreamAggPlan<'_>, table: &[u8]) -> Result<Vec<AggState>> {
        plan.fold_leaves(self, table)
    }
}

impl QueryRead for WriteTxn<'_> {
    fn change<T>(&mut self, change: impl FnOnce(&mut WriteTxn<'_>) -> Result<T>) -> Result<T> {
        change(self)
    }

    fn fold_table(&mut self, plan: &StreamAggPlan<'_>, table: &[u8]) -> Result<Vec<AggState>> {
        plan.fold_rows(self, table)
    }
}
