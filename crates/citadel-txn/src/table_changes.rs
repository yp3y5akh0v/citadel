//! Compare snapshots by walking both trees in key order. Within a database
//! a committed page never changes, so the walk skips shared subtrees.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::sync::Arc;

use citadel_core::types::{PageId, PageType, ValueType};
use citadel_core::{Error, Result};
use citadel_page::leaf_node::{LeafCell, OverflowRef};
use citadel_page::page::Page;
use citadel_page::{branch_node, leaf_node};

use super::{ReadTxn, ScanCount};

/// A row that two snapshots hold differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangedRow<'a> {
    pub key: &'a [u8],
    /// None if the row was added.
    pub old: Option<&'a [u8]>,
    /// None if the row was removed.
    pub new: Option<&'a [u8]>,
}

impl ReadTxn<'_> {
    /// Calls `visit` in key order for each row that differs between the snapshots,
    /// stopping when it returns false. If the table exists in just one snapshot,
    /// all its rows count as added or removed. Snapshots of the same database
    /// skip shared subtrees. Comparing different databases reads both tables in full.
    pub fn table_changes_since<F>(
        &mut self,
        older: &mut ReadTxn<'_>,
        table: &[u8],
        mut visit: F,
    ) -> Result<()>
    where
        F: FnMut(ChangedRow<'_>) -> Result<bool>,
    {
        let roots = (older.root_of(table)?, self.root_of(table)?);
        if roots == (None, None) {
            return Err(Error::TableNotFound(
                String::from_utf8_lossy(table).into_owned(),
            ));
        }
        // Page numbers, including the start of an overflow chain, identify
        // shared data only within one manager.
        let same_database = std::ptr::eq(self.manager, older.manager);
        let measurements = self.captured_scan_measurements();
        let mut count = ScanCount::with_measurements(self.manager, measurements);
        let (mut old, mut new) = (Walk::new(older, roots.0), Walk::new(self, roots.1));
        loop {
            let turn = match (&old.next, &new.next) {
                (None, None) => return Ok(()),
                (Some(Next::Subtree(a)), Some(Next::Subtree(b)))
                    if same_database && a.root == b.root =>
                {
                    old.pass();
                    new.pass();
                    continue;
                }
                _ => turn(old.next.as_ref(), new.next.as_ref()),
            };
            let old_row = if turn.is_le() { old.step()? } else { None };
            let new_row = if turn.is_ge() { new.step()? } else { None };
            count.rows += u64::from(old_row.is_some()) + u64::from(new_row.is_some());
            let old_cell = old_row.as_ref().map(Row::cell);
            let new_cell = new_row.as_ref().map(Row::cell);
            let Some(cell) = old_cell.as_ref().or(new_cell.as_ref()) else {
                continue;
            };
            if same_database && holds_the_same(old_cell.as_ref(), new_cell.as_ref()) {
                continue;
            }
            let old_value = old.value(old_cell.as_ref())?;
            let new_value = new.value(new_cell.as_ref())?;
            if old_value == new_value {
                continue;
            }
            let row = ChangedRow {
                key: cell.key,
                old: old_value.as_deref(),
                new: new_value.as_deref(),
            };
            if !visit(row)? {
                return Ok(());
            }
        }
    }

    fn root_of(&mut self, table: &[u8]) -> Result<Option<PageId>> {
        match self.lookup_table(table) {
            Ok(table) => Ok(Some(table.root_page)),
            Err(Error::TableNotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// Whether two cells hold the same bytes, or the same chain of overflow pages.
fn holds_the_same(old: Option<&LeafCell<'_>>, new: Option<&LeafCell<'_>>) -> bool {
    matches!((old, new), (Some(a), Some(b)) if a.val_type == b.val_type && a.value == b.value)
}

/// A key in a branch page that parts the keys below it.
#[derive(Clone)]
struct Separator {
    branch: Arc<Page>,
    cell: u16,
}

impl Separator {
    fn key(&self) -> &[u8] {
        branch_node::read_key(&self.branch, self.cell)
    }
}

/// The keys that a page can hold: from one separator on, up to another. None is no bound.
#[derive(Clone, Default)]
struct Extent {
    from: Option<Separator>,
    end: Option<Separator>,
}

impl Extent {
    fn from(&self) -> Option<&[u8]> {
        self.from.as_ref().map(Separator::key)
    }

    /// The end, ordered behind every key if there is none.
    fn end(&self) -> (bool, Option<&[u8]>) {
        (self.end.is_none(), self.end.as_ref().map(Separator::key))
    }
}

struct Subtree {
    root: PageId,
    extent: Extent,
}

struct Row {
    leaf: Arc<Page>,
    cell: u16,
}

impl Row {
    fn cell(&self) -> LeafCell<'_> {
        leaf_node::read_cell(&self.leaf, self.cell)
    }
}

enum Next {
    Subtree(Subtree),
    Row(Row),
}

/// Which walk goes on: Less for the old one, Greater for the new one, Equal for both. It is the
/// one whose next page or row starts first, and of two pages that start together the wider one.
/// Only two pages or two rows ever go on together.
fn turn(old: Option<&Next>, new: Option<&Next>) -> Ordering {
    let page_and_row = |page: &Subtree, row: &Row| {
        if page.extent.from() > Some(row.cell().key) {
            Ordering::Greater
        } else {
            Ordering::Less
        }
    };
    match (old, new) {
        (Some(Next::Subtree(old)), Some(Next::Subtree(new))) => {
            let (old, new) = (&old.extent, &new.extent);
            let starts = old.from().cmp(&new.from());
            starts.then_with(|| new.end().cmp(&old.end()))
        }
        (Some(Next::Row(old)), Some(Next::Row(new))) => old.cell().key.cmp(new.cell().key),
        (Some(Next::Subtree(page)), Some(Next::Row(row))) => page_and_row(page, row),
        (Some(Next::Row(row)), Some(Next::Subtree(page))) => page_and_row(page, row).reverse(),
        (Some(_), None) => Ordering::Less,
        (None, _) => Ordering::Greater,
    }
}

struct OpenPage {
    page: Arc<Page>,
    extent: Extent,
    next: u16,
}

/// A walk through a tree in key order that enters only the pages it is told to.
struct Walk<'t, 'db> {
    txn: &'t ReadTxn<'db>,
    open: Vec<OpenPage>,
    next: Option<Next>,
}

impl<'t, 'db> Walk<'t, 'db> {
    fn new(txn: &'t ReadTxn<'db>, root: Option<PageId>) -> Self {
        let extent = Extent::default();
        let whole = |root| Next::Subtree(Subtree { root, extent });
        Self {
            txn,
            open: Vec::new(),
            next: root.map(whole),
        }
    }

    /// Enters the page that comes next, or passes the row that does and returns it.
    fn step(&mut self) -> Result<Option<Row>> {
        let row = match self.next.take() {
            Some(Next::Subtree(subtree)) => {
                self.enter(subtree)?;
                None
            }
            Some(Next::Row(row)) => Some(row),
            None => None,
        };
        self.pass();
        Ok(row)
    }

    fn enter(&mut self, Subtree { root, extent }: Subtree) -> Result<()> {
        self.txn.check_cancel()?;
        if self.open.iter().any(|open| open.page.page_id() == root) {
            return Err(Error::DatabaseCorrupted);
        }
        let page = self.txn.fetch_snapshot_page(root)?;
        if !matches!(page.page_type(), Some(PageType::Leaf | PageType::Branch)) {
            return Err(Error::InvalidPageType(page.page_type_raw(), root));
        }
        self.open.push(OpenPage {
            page,
            extent,
            next: 0,
        });
        Ok(())
    }

    /// Moves on to what comes behind the next page or row.
    fn pass(&mut self) {
        self.next = loop {
            let Some(top) = self.open.last_mut() else {
                break None;
            };
            if let Some(next) = top.take_next() {
                break Some(next);
            }
            self.open.pop();
        };
    }

    /// The value of a cell. None for a row that is not there or only marked as removed.
    fn value<'c>(&self, cell: Option<&LeafCell<'c>>) -> Result<Option<Cow<'c, [u8]>>> {
        let Some(cell) = cell else {
            return Ok(None);
        };
        match cell.val_type {
            ValueType::Inline => {
                if let Some(budget) = self.txn.read_budget() {
                    budget.try_charge(cell.value.len())?;
                }
                Ok(Some(Cow::Borrowed(cell.value)))
            }
            ValueType::Overflow => {
                let chain = OverflowRef::from_bytes(cell.value);
                let value = self.txn.read_reachable_overflow_value(&chain)?;
                Ok(Some(Cow::Owned(value)))
            }
            ValueType::Tombstone => Ok(None),
        }
    }
}

impl OpenPage {
    fn take_next(&mut self) -> Option<Next> {
        let (cells, cell) = (self.page.num_cells(), self.next);
        if self.page.page_type() == Some(PageType::Leaf) {
            self.next += 1;
            let leaf = Arc::clone(&self.page);
            return (cell < cells).then_some(Next::Row(Row { leaf, cell }));
        }
        // A branch has one child more than it has separators.
        if cell > cells {
            return None;
        }
        self.next += 1;
        let separator = |cell| {
            Some(Separator {
                branch: Arc::clone(&self.page),
                cell,
            })
        };
        let from = match cell {
            0 => self.extent.from.clone(),
            _ => separator(cell - 1),
        };
        let (root, end) = if cell == cells {
            (self.page.right_child(), self.extent.end.clone())
        } else {
            let child = branch_node::read_cell(&self.page, cell).child;
            (child, separator(cell))
        };
        let extent = Extent { from, end };
        Some(Next::Subtree(Subtree { root, extent }))
    }
}

#[cfg(test)]
#[path = "table_changes_tests.rs"]
mod tests;
