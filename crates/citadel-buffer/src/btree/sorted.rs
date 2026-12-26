//! Writes to many keys in ascending order. Each leaf is reached, copied and linked to its
//! parents once for all of its keys.

use citadel_core::types::{PageId, TxnId, ValueType};
use citadel_core::Result;
use citadel_page::page::Page;
use citadel_page::{branch_node, leaf_node};

use super::{
    cow_page, propagate_cow_up, propagate_remove_up, propagate_split_up, split_leaf_with_insert,
    BTree,
};
use crate::allocator::PageAllocator;
use crate::cursor::{MutablePageMap, PageMap};

/// The branches from the root down to a leaf, each with the position of the child taken.
pub type LeafPath = Vec<(PageId, usize)>;

/// What a key held before a write.
#[derive(Debug, PartialEq, Eq)]
pub struct OldValue {
    /// The first page of the overflow chain that the write leaves without an owner.
    pub overflow: Option<PageId>,
}

/// A key's position, or the position where it would be inserted.
type Slot = std::result::Result<u16, u16>;

struct ReachedLeaf {
    path: LeafPath,
    id: PageId,
    /// The first key that belongs to the next leaf. None for the last leaf.
    end: Option<Vec<u8>>,
    /// Whether this transaction may write to it.
    is_own: bool,
    /// Where the next key is likely to be.
    next: u16,
}

impl ReachedLeaf {
    fn new(pages: &impl PageMap, path: LeafPath, id: PageId) -> Self {
        // The separator behind the child taken, at the lowest branch where it is not the last.
        let end = path.iter().rev().find_map(|&(branch, child)| {
            let page = pages.get_page(&branch).unwrap();
            let last = child == page.num_cells() as usize;
            (!last).then(|| branch_node::read_cell(page, child as u16).key.to_vec())
        });
        Self {
            path,
            id,
            end,
            is_own: false,
            next: 0,
        }
    }

    fn before_end(&self, key: &[u8]) -> bool {
        self.end.as_deref().is_none_or(|end| key < end)
    }

    fn search(&self, page: &Page, key: &[u8]) -> Slot {
        leaf_node::search_with_hint(page, key, self.next)
    }

    /// An insertion before the first cell may belong to an earlier leaf.
    /// A match or a gap after any cell rules that out.
    fn accepts(&self, found: Slot) -> bool {
        found != Err(0) || self.path.is_empty()
    }

    /// Stores a key at the place where a search found it, or found it missing.
    fn store(
        &mut self,
        page: &mut Page,
        found: Slot,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
    ) -> Stored {
        let (Ok(position) | Err(position)) = found;
        self.next = position + 1;
        let appends = self.end.is_none() && position == page.num_cells();
        let (old, has_room) = if found.is_ok() {
            let old = old_value(&leaf_node::read_cell(page, position));
            let has_room = leaf_node::replace_at(page, position, key, val_type, value);
            (Some(old), has_room)
        } else {
            let has_room = leaf_node::insert_direct_with_hint(page, position, key, val_type, value);
            (None, has_room)
        };
        Stored {
            old,
            has_room,
            appends,
        }
    }
}

/// What became of a key that was stored in its leaf.
struct Stored {
    old: Option<OldValue>,
    /// Without room the leaf has to be split.
    has_room: bool,
    /// Whether the key comes behind all others of the tree.
    appends: bool,
}

/// A writer optimized for sorted keys. `load` walks from the root to the leaf for a key
/// and brings the pages on the way into the page map.
pub struct SortedWriter<'t, P, L> {
    tree: &'t mut BTree,
    pages: &'t mut P,
    alloc: &'t mut PageAllocator,
    txn_id: TxnId,
    load: L,
    leaf: Option<ReachedLeaf>,
}

impl<'t, P, L> SortedWriter<'t, P, L>
where
    P: MutablePageMap,
    L: FnMut(&mut P, PageId, &[u8]) -> Result<(LeafPath, PageId)>,
{
    pub fn new(
        tree: &'t mut BTree,
        pages: &'t mut P,
        alloc: &'t mut PageAllocator,
        txn_id: TxnId,
        load: L,
    ) -> Self {
        tree.clear_lil_caches();
        Self {
            tree,
            pages,
            alloc,
            txn_id,
            load,
            leaf: None,
        }
    }

    /// Starts at the leaf for the first key, which a walk has reached already.
    pub fn starting_at(mut self, path: LeafPath, leaf: PageId) -> Self {
        self.leaf = Some(ReachedLeaf::new(self.pages, path, leaf));
        self
    }

    /// Search a leaf we can already change, keeping its page for the write.
    fn writable_slot(&mut self, key: &[u8]) -> Option<(&mut ReachedLeaf, &mut Page, Slot)> {
        let leaf = self.leaf.as_mut()?;
        if !leaf.is_own || !leaf.before_end(key) {
            return None;
        }
        let page = self.pages.get_page_mut(&leaf.id).unwrap();
        let found = leaf.search(page, key);
        leaf.accepts(found).then_some((leaf, page, found))
    }

    /// Removes a key and returns what it held.
    pub fn delete(&mut self, key: &[u8]) -> Result<Option<OldValue>> {
        let (leaf, page, position) = if let Some((leaf, page, found)) = self.writable_slot(key) {
            let Ok(position) = found else {
                return Ok(None);
            };
            (leaf, page, position)
        } else {
            let (mut leaf, found) = self.locate(key)?;
            let Ok(position) = found else {
                self.leaf = Some(leaf);
                return Ok(None);
            };
            self.own(&mut leaf)?;
            let page = self.pages.get_page_mut(&leaf.id).unwrap();
            (self.leaf.insert(leaf), page, position)
        };
        let old = old_value(&leaf_node::read_cell(page, position));
        leaf_node::delete_at(page, position);
        leaf.next = position;
        let remove_leaf = page.num_cells() == 0 && !leaf.path.is_empty();
        self.tree.count_delete()?;
        if !remove_leaf {
            return Ok(Some(old));
        }
        let mut leaf = self.leaf.take().unwrap();
        self.alloc.free(leaf.id);
        self.pages.remove_page(&leaf.id);
        self.tree.root = propagate_remove_up(
            self.pages,
            self.alloc,
            self.txn_id,
            &mut leaf.path,
            &mut self.tree.depth,
        )?;
        Ok(Some(old))
    }

    /// Stores a key and returns what it held before.
    pub fn put(
        &mut self,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
    ) -> Result<Option<OldValue>> {
        self.write(key, val_type, value, true)
    }

    /// Stores a key unless it is there already, and returns whether it did.
    pub fn insert(&mut self, key: &[u8], val_type: ValueType, value: &[u8]) -> Result<bool> {
        Ok(self.write(key, val_type, value, false)?.is_none())
    }

    /// A writable leaf needs just one page lookup. On a miss, check for
    /// a duplicate before making a private copy of the leaf.
    fn write(
        &mut self,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
        replace: bool,
    ) -> Result<Option<OldValue>> {
        if let Some((leaf, page, found)) = self.writable_slot(key) {
            if let (false, Ok(i)) = (replace, found) {
                return Ok(Some(old_value(&leaf_node::read_cell(page, i))));
            }
            let stored = leaf.store(page, found, key, val_type, value);
            return self.settle(stored, key, val_type, value);
        }
        let (mut leaf, found) = self.locate(key)?;
        if let (false, Ok(i)) = (replace, found) {
            let page = self.pages.get_page(&leaf.id).unwrap();
            self.leaf = Some(leaf);
            return Ok(Some(old_value(&leaf_node::read_cell(page, i))));
        }
        self.own(&mut leaf)?;
        let page = self.pages.get_page_mut(&leaf.id).unwrap();
        let stored = leaf.store(page, found, key, val_type, value);
        self.leaf = Some(leaf);
        self.settle(stored, key, val_type, value)
    }

    /// Counts a key that was stored, and splits its leaf if that had no room for it.
    fn settle(
        &mut self,
        stored: Stored,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
    ) -> Result<Option<OldValue>> {
        let Stored {
            old,
            has_room,
            appends,
        } = stored;
        if old.is_none() {
            self.tree.count_insert()?;
        }
        if has_room {
            return Ok(old);
        }
        let mut leaf = self.leaf.take().unwrap();
        // A run of keys behind all others leaves full leaves instead of half empty ones.
        let (separator, right) = split_leaf_with_insert(
            self.pages,
            self.alloc,
            self.txn_id,
            leaf.id,
            key,
            val_type,
            value,
            appends,
        )?;
        self.tree.root = propagate_split_up(
            self.pages,
            self.alloc,
            self.txn_id,
            &mut leaf.path,
            leaf.id,
            &separator,
            right,
            &mut self.tree.depth,
            appends,
        )?;
        if appends {
            leaf.id = right;
            self.leaf = Some(leaf);
        }
        Ok(old)
    }

    /// Only a search before the first key can cross the lower boundary
    /// of a cached leaf. Walk again then rather than copying separators.
    fn locate(&mut self, key: &[u8]) -> Result<(ReachedLeaf, Slot)> {
        if let Some(leaf) = self.leaf.take().filter(|leaf| leaf.before_end(key)) {
            let found = leaf.search(self.pages.get_page(&leaf.id).unwrap(), key);
            if leaf.accepts(found) {
                return Ok((leaf, found));
            }
        }
        let (path, id) = (self.load)(self.pages, self.tree.root, key)?;
        let leaf = ReachedLeaf::new(self.pages, path, id);
        let found = leaf.search(self.pages.get_page(&id).unwrap(), key);
        Ok((leaf, found))
    }

    /// Makes the leaf and the branches above it writable for this transaction.
    fn own(&mut self, leaf: &mut ReachedLeaf) -> Result<()> {
        if leaf.is_own {
            return Ok(());
        }
        let own = cow_page(self.pages, self.alloc, leaf.id, self.txn_id)?;
        if own != leaf.id {
            leaf.id = own;
            let path = &mut leaf.path;
            self.tree.root = propagate_cow_up(self.pages, self.alloc, self.txn_id, path, own)?;
        }
        leaf.is_own = true;
        Ok(())
    }
}

fn old_value(cell: &leaf_node::LeafCell<'_>) -> OldValue {
    let overflows = cell.val_type == ValueType::Overflow;
    OldValue {
        overflow: overflows.then(|| leaf_node::OverflowRef::from_bytes(cell.value).first_page),
    }
}

#[cfg(test)]
#[path = "sorted_tests.rs"]
mod tests;
