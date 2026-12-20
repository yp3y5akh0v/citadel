//! Shared range and point reads with one independent handle per visited leaf.

use citadel_buffer::cursor::{Cursor, DescentGuard, PageLoader};
use citadel_core::{CancelToken, Error, PageId, PageType, Result, ValueType};
use citadel_page::branch_node;
use citadel_page::leaf_node::{self, LeafCell, OverflowRef};
use citadel_page::page::Page;

use crate::ReadBudget;

/// The handle must remain valid while loading other pages through this view.
/// Read snapshots pin an Arc; writer scans can also borrow an owned page for
/// the complete read-only scan. Neither handle borrows the mutable loader.
pub(crate) trait LeafLoader: PageLoader {
    type Leaf: AsRef<Page>;

    fn load_leaf(&mut self, id: PageId) -> Result<Self::Leaf>;

    fn read_overflow(
        &mut self,
        reference: &OverflowRef,
        cancel: Option<&CancelToken>,
        budget: Option<&ReadBudget>,
    ) -> Result<Vec<u8>>;
}

#[inline]
fn visit_cell(
    view: &mut impl LeafLoader,
    cell: LeafCell<'_>,
    cancel: Option<&CancelToken>,
    budget: Option<&ReadBudget>,
    f: &mut impl FnMut(&[u8], &[u8]) -> Result<bool>,
) -> Result<bool> {
    match cell.val_type {
        ValueType::Tombstone => Ok(true),
        ValueType::Inline => {
            if let Some(budget) = budget {
                budget.try_charge(cell.value.len())?;
            }
            f(cell.key, cell.value)
        }
        ValueType::Overflow => {
            let reference = OverflowRef::from_bytes(cell.value);
            let value = view.read_overflow(&reference, cancel, budget)?;
            f(cell.key, &value)
        }
    }
}

/// A point lookup does not need the cursor's stack of parent pages.
fn key_leaf<P: LeafLoader>(view: &mut P, root: PageId, key: &[u8]) -> Result<P::Leaf> {
    let mut current = root;
    let mut descent = DescentGuard::new(root);
    loop {
        view.ensure_loaded(current)?;
        let page = view
            .get_page(&current)
            .ok_or(Error::PageOutOfBounds(current))?;
        match page.page_type() {
            Some(PageType::Leaf) => return view.load_leaf(current),
            Some(PageType::Branch) => {
                let child = branch_node::search_child_index(page, key);
                current = branch_node::get_child(page, child);
                descent.follow(current)?;
            }
            _ => return Err(Error::InvalidPageType(page.page_type_raw(), current)),
        }
    }
}

/// Point reads in caller order. Retain the current leaf across neighboring
/// keys, even across an overflow read. A miss outside its stored key range
/// always descends from the root again.
pub(crate) fn visit_keys<P: LeafLoader>(
    view: &mut P,
    root: PageId,
    keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
    cancel: Option<&CancelToken>,
    budget: Option<&ReadBudget>,
    mut f: impl FnMut(&[u8], &[u8]) -> Result<bool>,
) -> Result<()> {
    let mut held: Option<P::Leaf> = None;
    let mut position = 0;
    for key in keys {
        if let Some(token) = cancel {
            token.check()?;
        }
        let key = key.as_ref();
        let previous = held.as_ref().map(AsRef::as_ref).filter(|page| {
            let n = page.num_cells();
            n != 0 && leaf_node::read_key(page, 0) <= key && key <= leaf_node::read_key(page, n - 1)
        });
        let (page, slot) = match previous {
            Some(page) => (page, leaf_node::search_with_hint(page, key, position)),
            None => {
                let leaf: &P::Leaf = held.insert(key_leaf(view, root, key)?);
                let page = leaf.as_ref();
                (page, leaf_node::search(page, key))
            }
        };
        match slot {
            Ok(index) => {
                position = index;
                if !visit_cell(
                    view,
                    leaf_node::read_cell(page, index),
                    cancel,
                    budget,
                    &mut f,
                )? {
                    break;
                }
            }
            Err(next) => position = next,
        }
    }
    Ok(())
}

/// The entries whose keys lie in `start_key..end`, in key order; with no `end`, to the last
/// entry of the tree. An entry at or past `end` ends the scan before it is counted or its
/// value is read.
#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_from<const CHECK_EACH_ROW: bool, P, F>(
    view: &mut P,
    root: PageId,
    start_key: &[u8],
    end: Option<&[u8]>,
    cancel: Option<&CancelToken>,
    budget: Option<&ReadBudget>,
    rows_scanned: &mut u64,
    mut f: F,
) -> Result<()>
where
    P: LeafLoader,
    F: FnMut(&[u8], &[u8]) -> Result<bool>,
{
    let mut cursor = Cursor::seek_lazy(view, root, start_key)?;
    while cursor.is_valid() {
        if !CHECK_EACH_ROW {
            if let Some(token) = cancel {
                token.check()?;
            }
        }
        let leaf = view.load_leaf(cursor.leaf_page_id())?;
        let page = leaf.as_ref();
        let cells = page.num_cells();
        for index in cursor.cell_index()..cells {
            let cell = leaf_node::read_cell(page, index);
            if CHECK_EACH_ROW {
                if let Some(token) = cancel {
                    token.check()?;
                }
            }
            if end.is_some_and(|end| cell.key >= end) {
                return Ok(());
            }
            *rows_scanned += 1;
            if !visit_cell(view, cell, cancel, budget, &mut f)? {
                return Ok(());
            }
        }
        cursor.set_cell_index(cells);
        if !cursor.advance_to_next_leaf(view)? {
            break;
        }
    }
    Ok(())
}

/// The entries whose keys lie in `floor..end`, from the last one down; with no `end`, from
/// the last entry of the tree. An entry below `floor` ends the scan before it is counted
/// or its value is read.
#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_back_from<P, F>(
    view: &mut P,
    root: PageId,
    floor: &[u8],
    end: Option<&[u8]>,
    cancel: Option<&CancelToken>,
    budget: Option<&ReadBudget>,
    rows_scanned: &mut u64,
    mut f: F,
) -> Result<()>
where
    P: LeafLoader,
    F: FnMut(&[u8], &[u8]) -> Result<bool>,
{
    let mut cursor = Cursor::seek_before_lazy(view, root, end)?;
    while cursor.is_valid() {
        let leaf = view.load_leaf(cursor.leaf_page_id())?;
        let page = leaf.as_ref();
        for index in (0..=cursor.cell_index()).rev() {
            let cell = leaf_node::read_cell(page, index);
            if let Some(token) = cancel {
                token.check()?;
            }
            if cell.key < floor {
                return Ok(());
            }
            *rows_scanned += 1;
            if !visit_cell(view, cell, cancel, budget, &mut f)? {
                return Ok(());
            }
        }
        cursor.set_cell_index(0);
        if !cursor.retreat_to_previous_leaf(view)? {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "range_scan_tests.rs"]
mod tests;
