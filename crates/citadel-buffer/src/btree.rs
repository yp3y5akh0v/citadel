//! CoW B+ tree engine. Mutations clone pages; old pages go to pending-free
//! list.

use crate::allocator::PageAllocator;
use crate::cursor::{MutablePageMap, PageMap};
use citadel_core::types::{PageId, PageType, TxnId, ValueType};
use citadel_core::{Error, Result};
use citadel_page::page::Page;
use citadel_page::{branch_node, leaf_node};
#[cfg(test)]
use rustc_hash::FxHashMap;

mod sorted;

pub use sorted::{LeafPath, OldValue, SortedWriter};

/// B+ tree metadata. Pages stored externally.
#[derive(Clone)]
pub struct BTree {
    pub root: PageId,
    pub depth: u16,
    pub entry_count: u64,
    last_insert: Option<(Vec<(PageId, usize)>, PageId)>,
    last_delete: Option<(Vec<(PageId, usize)>, PageId)>,
    // An advisory position, never a retained page or lookup result. Every use
    // checks the current loaded leaf, so mutations need not invalidate it.
    last_lookup: Option<LeafEntryHint>,
}

#[derive(Debug, Clone)]
pub enum UpsertOutcome {
    Inserted,
    Updated,
    Skipped,
}

#[derive(Debug, Clone)]
pub enum UpsertAction {
    Replace(Vec<u8>),
    Skip,
}

/// An advisory match from an already loaded leaf. Insertion rechecks the leaf,
/// cell bounds and key before using it; a stale or foreign hint falls back to
/// the ordinary search. It does not establish that a supplied tree path is current.
#[derive(Debug, Clone, Copy)]
pub struct LeafEntryHint {
    leaf_id: PageId,
    index: u16,
}

impl BTree {
    /// Create a new empty B+ tree with a single leaf root.
    pub fn new(
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
    ) -> Result<Self> {
        let root_id = alloc.allocate()?;
        let root = Page::new(root_id, PageType::Leaf, txn_id);
        pages.insert_page(root_id, root);
        Ok(Self {
            root: root_id,
            depth: 1,
            entry_count: 0,
            last_insert: None,
            last_delete: None,
            last_lookup: None,
        })
    }

    /// Create a BTree from existing metadata (e.g., loaded from commit slot).
    pub fn from_existing(root: PageId, depth: u16, entry_count: u64) -> Self {
        Self {
            root,
            depth,
            entry_count,
            last_insert: None,
            last_delete: None,
            last_lookup: None,
        }
    }

    // The count comes from file metadata; one that cannot move was damaged.
    fn count_insert(&mut self) -> Result<()> {
        self.entry_count = self
            .entry_count
            .checked_add(1)
            .ok_or(Error::DatabaseCorrupted)?;
        Ok(())
    }

    fn count_delete(&mut self) -> Result<()> {
        self.entry_count = self
            .entry_count
            .checked_sub(1)
            .ok_or(Error::DatabaseCorrupted)?;
        Ok(())
    }

    pub fn search_at_leaf(
        pages: &impl PageMap,
        leaf_id: PageId,
        key: &[u8],
    ) -> Result<Option<(ValueType, Vec<u8>)>> {
        Self::search_at_leaf_ref(pages, leaf_id, key)
            .map(|found| found.map(|(val_type, value)| (val_type, value.to_vec())))
    }

    /// Borrow a value from an already loaded leaf. The value remains tied to
    /// the page map, so callers must release it before loading or mutating pages.
    pub fn search_at_leaf_ref<'a>(
        pages: &'a impl PageMap,
        leaf_id: PageId,
        key: &[u8],
    ) -> Result<Option<(ValueType, &'a [u8])>> {
        Self::search_at_leaf_ref_with_hint(pages, leaf_id, key)
            .map(|found| found.map(|(_, val_type, value)| (val_type, value)))
    }

    /// Borrow a value and retain its checked position for a subsequent write.
    /// The borrowed bytes must be released before loading or mutating pages;
    /// the hint contains no reference into the page map.
    pub fn search_at_leaf_ref_with_hint<'a>(
        pages: &'a impl PageMap,
        leaf_id: PageId,
        key: &[u8],
    ) -> Result<Option<(LeafEntryHint, ValueType, &'a [u8])>> {
        Self::search_at_leaf_ref_from_hint(pages, leaf_id, key, None)
    }

    /// Search a freshly loaded leaf, retaining only an advisory position for
    /// the next mutation lookup. The caller must still resolve the current
    /// leaf from this tree; the position cannot establish a valid tree path.
    /// Current keys are rechecked after every mutation, split or CoW.
    pub fn search_at_leaf_cached_ref<'a>(
        &mut self,
        pages: &'a impl PageMap,
        leaf_id: PageId,
        key: &[u8],
    ) -> Result<Option<(LeafEntryHint, ValueType, &'a [u8])>> {
        let found = Self::search_at_leaf_ref_from_hint(pages, leaf_id, key, self.last_lookup)?;
        self.last_lookup = found.as_ref().map(|(hint, _, _)| *hint);
        Ok(found)
    }

    #[inline]
    fn search_at_leaf_ref_from_hint<'a>(
        pages: &'a impl PageMap,
        leaf_id: PageId,
        key: &[u8],
        previous: Option<LeafEntryHint>,
    ) -> Result<Option<(LeafEntryHint, ValueType, &'a [u8])>> {
        let page = pages
            .get_page(&leaf_id)
            .ok_or(Error::PageOutOfBounds(leaf_id))?;
        let position = match previous.filter(|hint| hint.leaf_id == leaf_id) {
            Some(hint) => leaf_node::search_with_hint(page, key, hint.index),
            None => leaf_node::search(page, key),
        };
        match position {
            Ok(idx) => {
                let cell = leaf_node::read_cell(page, idx);
                let hint = LeafEntryHint {
                    leaf_id,
                    index: idx,
                };
                Ok(Some((hint, cell.val_type, cell.value)))
            }
            Err(_) => Ok(None),
        }
    }

    pub fn search(&self, pages: &impl PageMap, key: &[u8]) -> Result<Option<(ValueType, Vec<u8>)>> {
        let mut current = self.root;
        loop {
            let page = pages
                .get_page(&current)
                .ok_or(Error::PageOutOfBounds(current))?;
            match page.page_type() {
                Some(PageType::Leaf) => {
                    return match leaf_node::search(page, key) {
                        Ok(idx) => {
                            let cell = leaf_node::read_cell(page, idx);
                            Ok(Some((cell.val_type, cell.value.to_vec())))
                        }
                        Err(_) => Ok(None),
                    };
                }
                Some(PageType::Branch) => {
                    let idx = branch_node::search_child_index(page, key);
                    current = branch_node::get_child(page, idx);
                }
                _ => {
                    return Err(Error::InvalidPageType(page.page_type_raw(), current));
                }
            }
        }
    }

    /// Clear both LIL caches. Used at every site that previously cleared
    /// `last_insert` alone, so a delete cache cannot survive a mutation
    /// that may have shifted the cached leaf's path or range.
    #[inline]
    fn clear_lil_caches(&mut self) {
        self.last_insert = None;
        self.last_delete = None;
    }

    /// Re-root after a spine CoW performed outside this type. The cached LIL paths name the
    /// ancestors that CoW just superseded, so they cannot survive it.
    pub fn reroot_after_external_cow(&mut self, new_root: PageId) {
        self.root = new_root;
        self.clear_lil_caches();
    }

    /// Rewrite the cached LIL paths after a CoW elsewhere in the tree moved ancestor pages.
    ///
    /// A no-split insert changes page ids but not tree shape, so a cached path stays valid
    /// once its superseded ids are replaced. Dropping the cache instead would be correct but
    /// would cost the append fast path on every insert that lands off the rightmost leaf.
    fn remap_lil_paths(&mut self, moved: &[(PageId, PageId)]) {
        if moved.is_empty() {
            return;
        }
        for cache in [&mut self.last_insert, &mut self.last_delete] {
            let Some((path, _)) = cache else { continue };
            for (id, _) in path.iter_mut() {
                if let Some(&(_, new_id)) = moved.iter().find(|(old, _)| old == id) {
                    *id = new_id;
                }
            }
        }
    }

    pub fn debug_assert_lil_disjoint(&self) {
        debug_assert!(
            self.last_insert.is_none() || self.last_delete.is_none(),
            "LIL caches must be mutually exclusive (both Some indicates a missed clear site)"
        );
    }

    pub fn lil_would_hit(&self, pages: &impl PageMap, key: &[u8]) -> bool {
        if let Some((_, cached_leaf)) = &self.last_insert {
            if let Some(page) = pages.get_page(cached_leaf) {
                let n = page.num_cells();
                return n > 0 && key > leaf_node::read_cell(page, n - 1).key;
            }
        }
        false
    }

    /// Combined LIL check + insert. Returns `Some(was_new)` on hit, `None` on
    /// miss.
    #[inline]
    pub fn try_lil_insert(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
    ) -> Result<Option<bool>> {
        let cached_leaf = match self.last_insert.as_ref() {
            Some((_, leaf)) => *leaf,
            None => return Ok(None),
        };
        let (hit, needs_cow) = {
            let Some(page) = pages.get_page(&cached_leaf) else {
                self.last_insert = None;
                return Ok(None);
            };
            if !matches!(page.page_type(), Some(PageType::Leaf)) {
                self.last_insert = None;
                return Ok(None);
            }
            let n = page.num_cells();
            let h = n > 0 && key > leaf_node::read_cell(page, n - 1).key;
            let nc = page.txn_id() != txn_id;
            (h, nc)
        };
        if !hit {
            return Ok(None);
        }
        self.insert_cached_append(
            pages,
            alloc,
            txn_id,
            cached_leaf,
            needs_cow,
            leaf_node::LeafCell {
                key,
                val_type,
                value,
            },
        )?;
        Ok(Some(true))
    }

    /// Mutation work after this call's single admission check. Keep it separate
    /// so a cache miss need not enter the append/split working frame.
    fn insert_cached_append(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        cached_leaf: PageId,
        needs_cow: bool,
        cell: leaf_node::LeafCell<'_>,
    ) -> Result<()> {
        let leaf_node::LeafCell {
            key,
            val_type,
            value,
        } = cell;
        let mut cached_path = self.last_insert.take().unwrap().0;
        let cow_id = if needs_cow {
            cow_page(pages, alloc, cached_leaf, txn_id)?
        } else {
            cached_leaf
        };
        let ok = {
            let page = pages.get_page_mut(&cow_id).unwrap();
            leaf_node::insert_append_direct(page, key, val_type, value)
        };
        if ok {
            if cow_id != cached_leaf {
                self.root = propagate_cow_up(pages, alloc, txn_id, &mut cached_path, cow_id)?;
            }
            self.count_insert()?;
            self.last_delete = None;
            self.last_insert = Some((cached_path, cow_id));
            return Ok(());
        }
        let (sep_key, right_id) =
            split_leaf_with_insert(pages, alloc, txn_id, cow_id, key, val_type, value, true)?;
        self.root = propagate_split_up(
            pages,
            alloc,
            txn_id,
            &mut cached_path,
            cow_id,
            &sep_key,
            right_id,
            &mut self.depth,
            true,
        )?;
        self.last_delete = None;
        self.last_insert = Some((cached_path, right_id));
        self.count_insert()?;
        Ok(())
    }

    /// LIL fast-path delete. Returns `Some((deleted, overflow_head))` on
    /// cache hit, `None` on miss. Mirrors `try_lil_insert` but with a
    /// range predicate (`first_key <= key <= last_key`) and the empty-leaf
    /// fallback from `delete_at_leaf`.
    pub fn try_lil_delete(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
    ) -> Result<Option<(bool, Option<PageId>)>> {
        let cached_leaf = match self.last_delete.as_ref() {
            Some((_, leaf)) => *leaf,
            None => return Ok(None),
        };
        let (in_range, found_idx, overflow_head, needs_cow) = {
            let Some(page) = pages.get_page(&cached_leaf) else {
                self.last_delete = None;
                return Ok(None);
            };
            if !matches!(page.page_type(), Some(PageType::Leaf)) {
                self.last_delete = None;
                return Ok(None);
            }
            let n = page.num_cells();
            if n == 0 {
                self.last_delete = None;
                return Ok(None);
            }
            let first = leaf_node::read_cell(page, 0).key;
            let last = leaf_node::read_cell(page, n - 1).key;
            let in_range = key >= first && key <= last;
            if !in_range {
                return Ok(None);
            }
            let (found_idx, overflow_head) = match leaf_node::search(page, key) {
                Ok(idx) => {
                    let cell = leaf_node::read_cell(page, idx);
                    let head = if cell.val_type == ValueType::Overflow {
                        Some(leaf_node::OverflowRef::from_bytes(cell.value).first_page)
                    } else {
                        None
                    };
                    (Some(idx), head)
                }
                Err(_) => (None, None),
            };
            let nc = page.txn_id() != txn_id;
            (in_range, found_idx, overflow_head, nc)
        };
        if !in_range {
            return Ok(None);
        }
        let Some(found_idx) = found_idx else {
            return Ok(Some((false, None)));
        };

        let mut cached_path = self.last_delete.take().unwrap().0;
        let cow_id = if needs_cow {
            cow_page(pages, alloc, cached_leaf, txn_id)?
        } else {
            cached_leaf
        };
        {
            let page = pages.get_page_mut(&cow_id).unwrap();
            leaf_node::delete_at(page, found_idx);
        }

        let leaf_empty = pages.get_page(&cow_id).unwrap().num_cells() == 0;

        if !leaf_empty || cached_path.is_empty() {
            if cow_id != cached_leaf {
                self.root = propagate_cow_up(pages, alloc, txn_id, &mut cached_path, cow_id)?;
            }
            self.count_delete()?;
            self.clear_lil_caches();
            self.last_delete = Some((cached_path, cow_id));
            return Ok(Some((true, overflow_head)));
        }

        alloc.free(cow_id);
        pages.remove_page(&cow_id);
        self.root = propagate_remove_up(pages, alloc, txn_id, &mut cached_path, &mut self.depth)?;
        self.count_delete()?;
        self.clear_lil_caches();
        self.last_delete = None;
        Ok(Some((true, overflow_head)))
    }

    /// Insert key-value. Returns `true` if new, `false` if updated existing.
    pub fn insert(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
    ) -> Result<bool> {
        // LIL cache: skip walk_to_leaf for sequential appends to the rightmost
        // leaf.
        if let Some((mut cached_path, cached_leaf)) = self.last_insert.take() {
            let (hit, needs_cow) = {
                let page = pages
                    .get_page(&cached_leaf)
                    .ok_or(Error::PageOutOfBounds(cached_leaf))?;
                let n = page.num_cells();
                let h = n > 0 && key > leaf_node::read_cell(page, n - 1).key;
                let nc = page.txn_id() != txn_id;
                (h, nc)
            };
            if hit {
                let cow_id = if needs_cow {
                    cow_page(pages, alloc, cached_leaf, txn_id)?
                } else {
                    cached_leaf
                };
                let ok = {
                    let page = pages.get_page_mut(&cow_id).unwrap();
                    leaf_node::insert_append_direct(page, key, val_type, value)
                };
                if ok {
                    if cow_id != cached_leaf {
                        self.root =
                            propagate_cow_up(pages, alloc, txn_id, &mut cached_path, cow_id)?;
                    }
                    self.count_insert()?;
                    self.last_delete = None;
                    self.last_insert = Some((cached_path, cow_id));
                    return Ok(true);
                }
                let (sep_key, right_id) = split_leaf_with_insert(
                    pages, alloc, txn_id, cow_id, key, val_type, value, true,
                )?;
                self.root = propagate_split_up(
                    pages,
                    alloc,
                    txn_id,
                    &mut cached_path,
                    cow_id,
                    &sep_key,
                    right_id,
                    &mut self.depth,
                    true,
                )?;
                self.last_delete = None;
                self.last_insert = Some((cached_path, right_id));
                self.count_insert()?;
                return Ok(true);
            }
        }

        let (path, leaf_id) = self.walk_to_leaf(pages, key)?;
        let (was_new, _replaced) =
            self.insert_at_leaf(pages, alloc, txn_id, key, val_type, value, path, leaf_id)?;
        Ok(was_new)
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn insert_at_leaf(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
        path: Vec<(PageId, usize)>,
        leaf_id: PageId,
    ) -> Result<(bool, Option<PageId>)> {
        self.insert_at_leaf_impl(
            pages, alloc, txn_id, key, val_type, value, path, leaf_id, None,
        )
    }

    /// Insert using an advisory match from a previous lookup. The path and
    /// leaf must be current, as for [`Self::insert_at_leaf`]. The hint is
    /// independently rechecked and a stale or foreign match falls back to search.
    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn insert_at_leaf_with_hint(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
        path: Vec<(PageId, usize)>,
        leaf_id: PageId,
        hint: LeafEntryHint,
    ) -> Result<(bool, Option<PageId>)> {
        self.insert_at_leaf_impl(
            pages,
            alloc,
            txn_id,
            key,
            val_type,
            value,
            path,
            leaf_id,
            Some(hint),
        )
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    fn insert_at_leaf_impl(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
        mut path: Vec<(PageId, usize)>,
        leaf_id: PageId,
        hint: Option<LeafEntryHint>,
    ) -> Result<(bool, Option<PageId>)> {
        let (position, replaced_overflow, is_append) = {
            let page = pages.get_page(&leaf_id).unwrap();
            let hinted = hint.and_then(|hint| {
                if hint.leaf_id != leaf_id || hint.index >= page.num_cells() {
                    return None;
                }
                let cell = leaf_node::read_cell(page, hint.index);
                (cell.key == key).then_some((hint.index, cell))
            });
            let found = match hinted {
                Some(found) => Ok(found),
                None => {
                    leaf_node::search(page, key).map(|idx| (idx, leaf_node::read_cell(page, idx)))
                }
            };
            match found {
                Ok((idx, cell)) => {
                    let head = if cell.val_type == ValueType::Overflow {
                        Some(leaf_node::OverflowRef::from_bytes(cell.value).first_page)
                    } else {
                        None
                    };
                    (Ok(idx), head, false)
                }
                Err(idx) => (Err(idx), None, idx == page.num_cells()),
            }
        };
        let key_exists = position.is_ok();

        let new_leaf_id = cow_page(pages, alloc, leaf_id, txn_id)?;

        let leaf_ok = {
            let page = pages.get_page_mut(&new_leaf_id).unwrap();
            // CoW preserves both matching cells and vacant logical positions.
            match position {
                Ok(idx) => leaf_node::replace_at(page, idx, key, val_type, value),
                Err(idx) => leaf_node::insert_direct_with_hint(page, idx, key, val_type, value),
            }
        };

        if leaf_ok {
            let mut child = new_leaf_id;
            let mut is_rightmost = true;
            let mut new_path = path;
            let mut moved: Vec<(PageId, PageId)> = Vec::new();
            for i in (0..new_path.len()).rev() {
                let (ancestor_id, child_idx) = new_path[i];
                let (new_ancestor, rightmost_child) =
                    update_ancestor_child(pages, alloc, txn_id, ancestor_id, child_idx, child)?;
                if new_ancestor != ancestor_id {
                    moved.push((ancestor_id, new_ancestor));
                }
                is_rightmost &= rightmost_child;
                new_path[i] = (new_ancestor, child_idx);
                child = new_ancestor;
            }
            self.root = child;

            if is_rightmost {
                self.last_delete = None;
                self.last_insert = Some((new_path, new_leaf_id));
            } else {
                self.remap_lil_paths(&moved);
            }

            if !key_exists {
                self.count_insert()?;
            }
            return Ok((!key_exists, replaced_overflow));
        }

        self.clear_lil_caches();
        let append_rightmost = is_append && is_rightmost_path(pages, &path);
        let (sep_key, right_id) = split_leaf_with_insert(
            pages,
            alloc,
            txn_id,
            new_leaf_id,
            key,
            val_type,
            value,
            append_rightmost,
        )?;
        self.root = propagate_split_up(
            pages,
            alloc,
            txn_id,
            &mut path,
            new_leaf_id,
            &sep_key,
            right_id,
            &mut self.depth,
            append_rightmost,
        )?;
        if append_rightmost {
            self.last_insert = Some((path, right_id));
        }

        if !key_exists {
            self.count_insert()?;
        }
        Ok((!key_exists, replaced_overflow))
    }

    /// Insert if absent; otherwise return the existing cell's `(val_type,
    /// bytes)` so the caller can materialize overflow refs before exposing the
    /// value.
    pub fn insert_or_fetch(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
    ) -> Result<Option<(ValueType, Vec<u8>)>> {
        if let Some((mut cached_path, cached_leaf)) = self.last_insert.take() {
            let (hit, needs_cow) = {
                let page = pages
                    .get_page(&cached_leaf)
                    .ok_or(Error::PageOutOfBounds(cached_leaf))?;
                let n = page.num_cells();
                let h = n > 0 && key > leaf_node::read_cell(page, n - 1).key;
                let nc = page.txn_id() != txn_id;
                (h, nc)
            };
            if hit {
                let cow_id = if needs_cow {
                    cow_page(pages, alloc, cached_leaf, txn_id)?
                } else {
                    cached_leaf
                };
                let ok = {
                    let page = pages.get_page_mut(&cow_id).unwrap();
                    leaf_node::insert_append_direct(page, key, val_type, value)
                };
                if ok {
                    if cow_id != cached_leaf {
                        self.root =
                            propagate_cow_up(pages, alloc, txn_id, &mut cached_path, cow_id)?;
                    }
                    self.count_insert()?;
                    self.last_delete = None;
                    self.last_insert = Some((cached_path, cow_id));
                    return Ok(None);
                }
                let (sep_key, right_id) = split_leaf_with_insert(
                    pages, alloc, txn_id, cow_id, key, val_type, value, true,
                )?;
                self.root = propagate_split_up(
                    pages,
                    alloc,
                    txn_id,
                    &mut cached_path,
                    cow_id,
                    &sep_key,
                    right_id,
                    &mut self.depth,
                    true,
                )?;
                self.last_delete = None;
                self.last_insert = Some((cached_path, right_id));
                self.count_insert()?;
                return Ok(None);
            }
            self.last_insert = Some((cached_path, cached_leaf));
        }

        let (path, leaf_id) = self.walk_to_leaf(pages, key)?;
        self.insert_or_fetch_at_leaf(pages, alloc, txn_id, key, val_type, value, path, leaf_id)
    }

    /// Insert or return the existing cell using an already loaded search path.
    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn insert_or_fetch_at_leaf(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
        mut path: Vec<(PageId, usize)>,
        leaf_id: PageId,
    ) -> Result<Option<(ValueType, Vec<u8>)>> {
        let (existing_value, vacancy, is_append) = {
            let page = pages.get_page(&leaf_id).unwrap();
            match leaf_node::search(page, key) {
                Ok(idx) => {
                    let cell = leaf_node::read_cell(page, idx);
                    if matches!(cell.val_type, ValueType::Tombstone) {
                        (None, None, false)
                    } else {
                        (Some((cell.val_type, cell.value.to_vec())), None, false)
                    }
                }
                Err(idx) => (None, Some(idx), idx == page.num_cells()),
            }
        };
        if let Some(v) = existing_value {
            return Ok(Some(v));
        }

        let new_leaf_id = cow_page(pages, alloc, leaf_id, txn_id)?;
        let leaf_ok = {
            let page = pages.get_page_mut(&new_leaf_id).unwrap();
            match vacancy {
                Some(idx) => leaf_node::insert_direct_with_hint(page, idx, key, val_type, value),
                None => leaf_node::insert_direct(page, key, val_type, value),
            }
        };

        if leaf_ok {
            let mut child = new_leaf_id;
            let mut is_rightmost = true;
            let mut new_path = path;
            let mut moved: Vec<(PageId, PageId)> = Vec::new();
            for i in (0..new_path.len()).rev() {
                let (ancestor_id, child_idx) = new_path[i];
                let (new_ancestor, rightmost_child) =
                    update_ancestor_child(pages, alloc, txn_id, ancestor_id, child_idx, child)?;
                if new_ancestor != ancestor_id {
                    moved.push((ancestor_id, new_ancestor));
                }
                is_rightmost &= rightmost_child;
                new_path[i] = (new_ancestor, child_idx);
                child = new_ancestor;
            }
            self.root = child;

            if is_rightmost {
                self.last_delete = None;
                self.last_insert = Some((new_path, new_leaf_id));
            } else {
                self.remap_lil_paths(&moved);
            }
            self.count_insert()?;
            return Ok(None);
        }

        self.clear_lil_caches();
        let append_rightmost = is_append && is_rightmost_path(pages, &path);
        let (sep_key, right_id) = split_leaf_with_insert(
            pages,
            alloc,
            txn_id,
            new_leaf_id,
            key,
            val_type,
            value,
            append_rightmost,
        )?;
        self.root = propagate_split_up(
            pages,
            alloc,
            txn_id,
            &mut path,
            new_leaf_id,
            &sep_key,
            right_id,
            &mut self.depth,
            append_rightmost,
        )?;
        if append_rightmost {
            self.last_insert = Some((path, right_id));
        }
        self.count_insert()?;
        Ok(None)
    }

    #[inline]
    pub fn insert_if_absent(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
    ) -> Result<bool> {
        if let Some((mut cached_path, cached_leaf)) = self.last_insert.take() {
            let (hit, needs_cow) = {
                let page = pages
                    .get_page(&cached_leaf)
                    .ok_or(Error::PageOutOfBounds(cached_leaf))?;
                let n = page.num_cells();
                let h = n > 0 && key > leaf_node::read_cell(page, n - 1).key;
                let nc = page.txn_id() != txn_id;
                (h, nc)
            };
            if hit {
                let cow_id = if needs_cow {
                    cow_page(pages, alloc, cached_leaf, txn_id)?
                } else {
                    cached_leaf
                };
                let ok = {
                    let page = pages.get_page_mut(&cow_id).unwrap();
                    leaf_node::insert_append_direct(page, key, val_type, value)
                };
                if ok {
                    if cow_id != cached_leaf {
                        self.root =
                            propagate_cow_up(pages, alloc, txn_id, &mut cached_path, cow_id)?;
                    }
                    self.count_insert()?;
                    self.last_delete = None;
                    self.last_insert = Some((cached_path, cow_id));
                    return Ok(true);
                }
                let (sep_key, right_id) = split_leaf_with_insert(
                    pages, alloc, txn_id, cow_id, key, val_type, value, true,
                )?;
                self.root = propagate_split_up(
                    pages,
                    alloc,
                    txn_id,
                    &mut cached_path,
                    cow_id,
                    &sep_key,
                    right_id,
                    &mut self.depth,
                    true,
                )?;
                self.last_delete = None;
                self.last_insert = Some((cached_path, right_id));
                self.count_insert()?;
                return Ok(true);
            }
            self.last_insert = Some((cached_path, cached_leaf));
        }

        let (path, leaf_id) = self.walk_to_leaf(pages, key)?;
        self.insert_if_absent_at_leaf(pages, alloc, txn_id, key, val_type, value, path, leaf_id)
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn insert_if_absent_at_leaf(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
        val_type: ValueType,
        value: &[u8],
        mut path: Vec<(PageId, usize)>,
        leaf_id: PageId,
    ) -> Result<bool> {
        let (exists, vacancy, is_append) = {
            let page = pages.get_page(&leaf_id).unwrap();
            match leaf_node::search(page, key) {
                Ok(idx) => {
                    let cell = leaf_node::read_cell(page, idx);
                    (!matches!(cell.val_type, ValueType::Tombstone), None, false)
                }
                Err(idx) => (false, Some(idx), idx == page.num_cells()),
            }
        };
        if exists {
            return Ok(false);
        }

        let new_leaf_id = cow_page(pages, alloc, leaf_id, txn_id)?;
        let leaf_ok = {
            let page = pages.get_page_mut(&new_leaf_id).unwrap();
            match vacancy {
                Some(idx) => leaf_node::insert_direct_with_hint(page, idx, key, val_type, value),
                None => leaf_node::insert_direct(page, key, val_type, value),
            }
        };

        if leaf_ok {
            let mut child = new_leaf_id;
            let mut is_rightmost = true;
            let mut new_path = path;
            let mut moved: Vec<(PageId, PageId)> = Vec::new();
            for i in (0..new_path.len()).rev() {
                let (ancestor_id, child_idx) = new_path[i];
                let (new_ancestor, rightmost_child) =
                    update_ancestor_child(pages, alloc, txn_id, ancestor_id, child_idx, child)?;
                if new_ancestor != ancestor_id {
                    moved.push((ancestor_id, new_ancestor));
                }
                is_rightmost &= rightmost_child;
                new_path[i] = (new_ancestor, child_idx);
                child = new_ancestor;
            }
            self.root = child;

            if is_rightmost {
                self.last_delete = None;
                self.last_insert = Some((new_path, new_leaf_id));
            } else {
                self.remap_lil_paths(&moved);
            }
            self.count_insert()?;
            return Ok(true);
        }

        self.clear_lil_caches();
        let append_rightmost = is_append && is_rightmost_path(pages, &path);
        let (sep_key, right_id) = split_leaf_with_insert(
            pages,
            alloc,
            txn_id,
            new_leaf_id,
            key,
            val_type,
            value,
            append_rightmost,
        )?;
        self.root = propagate_split_up(
            pages,
            alloc,
            txn_id,
            &mut path,
            new_leaf_id,
            &sep_key,
            right_id,
            &mut self.depth,
            append_rightmost,
        )?;
        if append_rightmost {
            self.last_insert = Some((path, right_id));
        }
        self.count_insert()?;
        Ok(true)
    }

    /// Bulk-update existing keys (sorted). Callers stage oversized values as
    /// overflow chains and free the heads returned in `replaced_overflow`.
    /// Absent/duplicate keys are skipped, their indices pushed to `skipped`
    /// so the caller can release the staged chains that would else orphan.
    pub fn update_sorted(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        pairs: &[(&[u8], ValueType, &[u8])],
        replaced_overflow: &mut Vec<PageId>,
        skipped: &mut Vec<usize>,
    ) -> Result<u64> {
        self.update_sorted_with(
            pages,
            alloc,
            txn_id,
            pairs,
            replaced_overflow,
            skipped,
            || Ok(()),
        )
    }

    /// Bulk-update existing keys, calling `check` before each pair is applied.
    ///
    /// Keeping the check inside the hot loop lets higher layers interrupt a
    /// large batch without splitting it into smaller batches and paying for a
    /// fresh tree walk at every boundary.
    #[allow(clippy::too_many_arguments)]
    pub fn update_sorted_with<F>(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        pairs: &[(&[u8], ValueType, &[u8])],
        replaced_overflow: &mut Vec<PageId>,
        skipped: &mut Vec<usize>,
        mut check: F,
    ) -> Result<u64>
    where
        F: FnMut() -> Result<()>,
    {
        if pairs.is_empty() {
            return Ok(0);
        }
        self.clear_lil_caches();

        let (mut path, mut leaf_id) = self.walk_to_leaf(pages, pairs[0].0)?;
        let mut cow_leaf = cow_page(pages, alloc, leaf_id, txn_id)?;
        if cow_leaf != leaf_id {
            self.root = propagate_cow_up(pages, alloc, txn_id, &mut path, cow_leaf)?;
        }

        let mut count: u64 = 0;
        let mut hint: u16 = 0;
        let mut split_key = None;

        for (pair_idx, &(key, val_type, value)) in pairs.iter().enumerate() {
            check()?;
            // Normally the hint moves past a successful update. A split
            // resets it, so skip repeats before walking to the next key.
            if split_key == Some(key) {
                skipped.push(pair_idx);
                continue;
            }
            let past_leaf = split_key.take().is_some() || {
                let page = pages.get_page(&cow_leaf).unwrap();
                let n = page.num_cells();
                n == 0 || key > leaf_node::read_cell(page, n - 1).key
            };

            if past_leaf {
                let (new_path, new_leaf) = self.walk_to_leaf(pages, key)?;
                path = new_path;
                leaf_id = new_leaf;
                cow_leaf = cow_page(pages, alloc, leaf_id, txn_id)?;
                if cow_leaf != leaf_id {
                    self.root = propagate_cow_up(pages, alloc, txn_id, &mut path, cow_leaf)?;
                }
                hint = 0;
            }

            let page = pages.get_page(&cow_leaf).unwrap();
            let n = page.num_cells();
            let idx = {
                let mut i = hint;
                loop {
                    if i >= n {
                        break None;
                    }
                    let cell = leaf_node::read_cell(page, i);
                    match key.cmp(cell.key) {
                        std::cmp::Ordering::Equal => break Some(i),
                        std::cmp::Ordering::Less => break None,
                        std::cmp::Ordering::Greater => i += 1,
                    }
                }
            };

            if let Some(idx) = idx {
                hint = idx + 1;
                {
                    let cell = leaf_node::read_cell(page, idx);
                    if cell.val_type == ValueType::Overflow {
                        replaced_overflow
                            .push(leaf_node::OverflowRef::from_bytes(cell.value).first_page);
                    }
                }
                let page = pages.get_page_mut(&cow_leaf).unwrap();
                if !leaf_node::replace_at(page, idx, key, val_type, value) {
                    // The new cell doesn't fit even after compaction.
                    // replace_at already removed the old cell, so the
                    // split-insert restores the key (net-zero entry count).
                    let (sep_key, right_id) = split_leaf_with_insert(
                        pages, alloc, txn_id, cow_leaf, key, val_type, value, false,
                    )?;
                    self.root = propagate_split_up(
                        pages,
                        alloc,
                        txn_id,
                        &mut path,
                        cow_leaf,
                        &sep_key,
                        right_id,
                        &mut self.depth,
                        false,
                    )?;
                    split_key = Some(key);
                }
                count += 1;
            } else {
                skipped.push(pair_idx);
            }
        }

        Ok(count)
    }

    /// Delete a key. Returns `true` if the key was found and deleted.
    pub fn delete(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
    ) -> Result<bool> {
        let (mut path, leaf_id) = self.walk_to_leaf(pages, key)?;
        self.delete_at_leaf(pages, alloc, txn_id, key, &mut path, leaf_id)
    }

    #[allow(clippy::ptr_arg)]
    pub fn delete_at_leaf(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
        path: &mut Vec<(PageId, usize)>,
        leaf_id: PageId,
    ) -> Result<bool> {
        self.delete_at_leaf_with_overflow(pages, alloc, txn_id, key, path, leaf_id)
            .map(|(deleted, _)| deleted)
    }

    /// Delete from an already resolved leaf and return the retired overflow head.
    /// `path` must lead to `leaf_id` in this tree. No mutation may change that
    /// path between resolving it and calling this method.
    #[allow(clippy::ptr_arg)]
    pub fn delete_at_leaf_with_overflow(
        &mut self,
        pages: &mut impl MutablePageMap,
        alloc: &mut PageAllocator,
        txn_id: TxnId,
        key: &[u8],
        path: &mut Vec<(PageId, usize)>,
        leaf_id: PageId,
    ) -> Result<(bool, Option<PageId>)> {
        self.clear_lil_caches();

        let (found_idx, overflow_head) = {
            let page = pages.get_page(&leaf_id).unwrap();
            let Ok(index) = leaf_node::search(page, key) else {
                return Ok((false, None));
            };
            let cell = leaf_node::read_cell(page, index);
            let head = (cell.val_type == ValueType::Overflow)
                .then(|| leaf_node::OverflowRef::from_bytes(cell.value).first_page);
            (index, head)
        };

        let new_leaf_id = cow_page(pages, alloc, leaf_id, txn_id)?;
        {
            let page = pages.get_page_mut(&new_leaf_id).unwrap();
            leaf_node::delete_at(page, found_idx);
        }

        let leaf_empty = pages.get_page(&new_leaf_id).unwrap().num_cells() == 0;

        if !leaf_empty || path.is_empty() {
            self.root = propagate_cow_up(pages, alloc, txn_id, path, new_leaf_id)?;
            self.count_delete()?;
            self.last_delete = Some((path.clone(), new_leaf_id));
            return Ok((true, overflow_head));
        }

        alloc.free(new_leaf_id);
        pages.remove_page(&new_leaf_id);

        self.root = propagate_remove_up(pages, alloc, txn_id, path, &mut self.depth)?;
        self.count_delete()?;
        self.last_delete = None;
        Ok((true, overflow_head))
    }

    /// Walk root to leaf for `key`. Returns (path, leaf_page_id).
    pub fn walk_to_leaf(
        &self,
        pages: &impl PageMap,
        key: &[u8],
    ) -> Result<(Vec<(PageId, usize)>, PageId)> {
        let mut path = Vec::with_capacity(self.depth as usize);
        let mut current = self.root;
        loop {
            let page = pages
                .get_page(&current)
                .ok_or(Error::PageOutOfBounds(current))?;
            match page.page_type() {
                Some(PageType::Leaf) => return Ok((path, current)),
                Some(PageType::Branch) => {
                    let child_idx = branch_node::search_child_index(page, key);
                    let child = branch_node::get_child(page, child_idx);
                    path.push((current, child_idx));
                    current = child;
                }
                _ => return Err(Error::InvalidPageType(page.page_type_raw(), current)),
            }
        }
    }
}

/// CoW a page. No-op if already owned by this txn.
pub fn cow_page(
    pages: &mut impl MutablePageMap,
    alloc: &mut PageAllocator,
    old_id: PageId,
    txn_id: TxnId,
) -> Result<PageId> {
    let mut new_page = {
        let page = pages.get_page(&old_id).unwrap();
        if page.txn_id() == txn_id {
            return Ok(old_id);
        }
        page.clone()
    };
    let new_id = alloc.allocate()?;
    new_page.set_page_id(new_id);
    new_page.set_txn_id(txn_id);
    pages.insert_page(new_id, new_page);
    alloc.free(old_id);
    Ok(new_id)
}

/// Update a branch's child pointer at `child_idx` to point to `new_child`.
fn update_branch_child(page: &mut Page, child_idx: usize, new_child: PageId) {
    let n = page.num_cells() as usize;
    if child_idx < n {
        let offset = page.cell_offset(child_idx as u16) as usize;
        page.data[offset..offset + 4].copy_from_slice(&new_child.as_u32().to_le_bytes());
    } else {
        page.set_right_child(new_child);
    }
}

/// Return the ancestor's physical ID and whether this is its rightmost child.
/// Epoch-based commit and Merkle traversal select current-generation pages
/// independently of mutable access. An equal child ID changes no branch bytes.
/// Older physical generations must still CoW, even when the pointer matches.
fn update_ancestor_child(
    pages: &mut impl MutablePageMap,
    alloc: &mut PageAllocator,
    txn_id: TxnId,
    ancestor_id: PageId,
    child_idx: usize,
    child: PageId,
) -> Result<(PageId, bool)> {
    let rightmost = {
        let page = pages.get_page(&ancestor_id).unwrap();
        let rightmost = child_idx == page.num_cells() as usize;
        if page.txn_id() == txn_id && branch_node::get_child(page, child_idx) == child {
            return Ok((ancestor_id, rightmost));
        }
        rightmost
    };
    let ancestor = cow_page(pages, alloc, ancestor_id, txn_id)?;
    update_branch_child(pages.get_page_mut(&ancestor).unwrap(), child_idx, child);
    Ok((ancestor, rightmost))
}

pub fn propagate_cow_up(
    pages: &mut impl MutablePageMap,
    alloc: &mut PageAllocator,
    txn_id: TxnId,
    path: &mut [(PageId, usize)],
    mut new_child: PageId,
) -> Result<PageId> {
    for i in (0..path.len()).rev() {
        let (ancestor_id, child_idx) = path[i];
        let (new_ancestor, _) =
            update_ancestor_child(pages, alloc, txn_id, ancestor_id, child_idx, new_child)?;
        path[i] = (new_ancestor, child_idx);
        new_child = new_ancestor;
    }
    Ok(new_child)
}

fn is_rightmost_path(pages: &impl PageMap, path: &[(PageId, usize)]) -> bool {
    path.iter()
        .all(|(id, child_idx)| *child_idx == pages.get_page(id).unwrap().num_cells() as usize)
}

/// Split full leaf and insert. Returns (separator_key, right_page_id).
/// `append_rightmost` requires a new key beyond the tree's maximum, checked
/// before attempting the leaf write: failed replacements can remove that key.
#[allow(clippy::too_many_arguments)]
fn split_leaf_with_insert(
    pages: &mut impl MutablePageMap,
    alloc: &mut PageAllocator,
    txn_id: TxnId,
    leaf_id: PageId,
    key: &[u8],
    val_type: ValueType,
    value: &[u8],
    append_rightmost: bool,
) -> Result<(Vec<u8>, PageId)> {
    if append_rightmost
        && leaf_node::cell_size(key.len(), value.len()) + 2 <= citadel_core::constants::USABLE_SIZE
    {
        // Sequential appends will fill this new right edge. Keep the completed
        // left leaf intact instead of copying half its cells into the new page
        // and leaving every historical leaf half full.
        let right_id = alloc.allocate()?;
        let mut right_page = Page::new_for_write(right_id, PageType::Leaf, txn_id);
        assert!(leaf_node::insert_append_direct(
            &mut right_page,
            key,
            val_type,
            value,
        ));
        pages.insert_page(right_id, right_page);
        return Ok((key.to_vec(), right_id));
    }

    let new_raw = leaf_node::build_cell(key, val_type, value);
    let mut cells: Vec<(Vec<u8>, Vec<u8>)> = {
        let page = pages.get_page(&leaf_id).unwrap();
        let n = page.num_cells() as usize;
        (0..n)
            .map(|i| {
                let cell = leaf_node::read_cell(page, i as u16);
                let raw = leaf_node::read_cell_bytes(page, i as u16);
                (cell.key.to_vec(), raw)
            })
            .collect()
    };

    match cells.binary_search_by(|(k, _)| k.as_slice().cmp(key)) {
        Ok(idx) => cells[idx] = (key.to_vec(), new_raw),
        Err(idx) => cells.insert(idx, (key.to_vec(), new_raw)),
    }

    let total = cells.len();

    let usable = citadel_core::constants::USABLE_SIZE;
    let mut cum: Vec<usize> = Vec::with_capacity(total + 1);
    cum.push(0);
    for (_, raw) in &cells {
        cum.push(cum.last().unwrap() + raw.len());
    }
    let left_fits = |sp: usize| cum[sp] + sp * 2 <= usable;
    let right_fits = |sp: usize| (cum[total] - cum[sp]) + (total - sp) * 2 <= usable;

    let mut split_point = total / 2;
    if !left_fits(split_point) || !right_fits(split_point) {
        split_point = 1;
        for sp in 1..total {
            if left_fits(sp) && right_fits(sp) {
                split_point = sp;
                if sp >= total / 2 {
                    break;
                }
            }
        }
    }

    let sep_key = cells[split_point].0.clone();
    let right_id = alloc.allocate()?;

    {
        let left_refs: Vec<&[u8]> = cells[..split_point]
            .iter()
            .map(|(_, raw)| raw.as_slice())
            .collect();
        let page = pages.get_page_mut(&leaf_id).unwrap();
        page.rebuild_cells(&left_refs);
    }

    {
        let mut right_page = Page::new(right_id, PageType::Leaf, txn_id);
        let right_refs: Vec<&[u8]> = cells[split_point..]
            .iter()
            .map(|(_, raw)| raw.as_slice())
            .collect();
        right_page.rebuild_cells(&right_refs);
        pages.insert_page(right_id, right_page);
    }

    Ok((sep_key, right_id))
}

/// Propagate a split, optionally retaining the path to its new rightmost leaf.
/// `retain_rightmost` requires that the input path follows every right child.
#[allow(clippy::too_many_arguments)]
fn propagate_split_up(
    pages: &mut impl MutablePageMap,
    alloc: &mut PageAllocator,
    txn_id: TxnId,
    path: &mut Vec<(PageId, usize)>,
    mut left_child: PageId,
    initial_sep: &[u8],
    mut right_child: PageId,
    depth: &mut u16,
    retain_rightmost: bool,
) -> Result<PageId> {
    let mut sep_key = initial_sep.to_vec();
    let mut pending_split = true;

    for i in (0..path.len()).rev() {
        let (ancestor_id, child_idx) = path[i];
        let new_ancestor = cow_page(pages, alloc, ancestor_id, txn_id)?;

        if pending_split {
            let ok = {
                let page = pages.get_page_mut(&new_ancestor).unwrap();
                branch_node::insert_separator(page, child_idx, left_child, &sep_key, right_child)
            };

            if ok {
                if retain_rightmost {
                    path[i] = (new_ancestor, child_idx + 1);
                }
                pending_split = false;
                left_child = new_ancestor;
            } else {
                let (new_sep, new_right) = split_branch_with_insert(
                    pages,
                    alloc,
                    txn_id,
                    new_ancestor,
                    child_idx,
                    left_child,
                    &sep_key,
                    right_child,
                )?;
                if retain_rightmost {
                    let right_index = pages.get_page(&new_right).unwrap().num_cells() as usize;
                    path[i] = (new_right, right_index);
                }
                left_child = new_ancestor;
                sep_key = new_sep;
                right_child = new_right;
            }
        } else {
            let page = pages.get_page_mut(&new_ancestor).unwrap();
            update_branch_child(page, child_idx, left_child);
            if retain_rightmost {
                path[i] = (new_ancestor, child_idx);
            }
            left_child = new_ancestor;
        }
    }

    if pending_split {
        let new_root_id = alloc.allocate()?;
        let mut new_root = Page::new(new_root_id, PageType::Branch, txn_id);
        let cell = branch_node::build_cell(left_child, &sep_key);
        new_root.write_cell(&cell).unwrap();
        new_root.set_right_child(right_child);
        pages.insert_page(new_root_id, new_root);
        *depth += 1;
        if retain_rightmost {
            path.insert(0, (new_root_id, 1));
        }
        Ok(new_root_id)
    } else {
        Ok(left_child)
    }
}

#[allow(clippy::too_many_arguments)]
fn split_branch_with_insert(
    pages: &mut impl MutablePageMap,
    alloc: &mut PageAllocator,
    txn_id: TxnId,
    branch_id: PageId,
    child_idx: usize,
    new_left: PageId,
    sep_key: &[u8],
    new_right: PageId,
) -> Result<(Vec<u8>, PageId)> {
    let (new_cells, final_right_child) = {
        let page = pages.get_page(&branch_id).unwrap();
        let n = page.num_cells() as usize;
        let cells: Vec<(PageId, Vec<u8>)> = (0..n)
            .map(|i| {
                let cell = branch_node::read_cell(page, i as u16);
                (cell.child, cell.key.to_vec())
            })
            .collect();
        let old_rc = page.right_child();

        if child_idx < n {
            let old_key = cells[child_idx].1.clone();
            let mut result = Vec::with_capacity(n + 1);
            for (i, (child, key)) in cells.into_iter().enumerate() {
                if i == child_idx {
                    result.push((new_left, sep_key.to_vec()));
                    result.push((new_right, old_key.clone()));
                } else {
                    result.push((child, key));
                }
            }
            (result, old_rc)
        } else {
            let mut result = cells;
            result.push((new_left, sep_key.to_vec()));
            (result, new_right)
        }
    };

    let total = new_cells.len();
    let usable = citadel_core::constants::USABLE_SIZE;
    let raw_sizes: Vec<usize> = new_cells.iter().map(|(_, key)| 6 + key.len()).collect();
    let mut cum: Vec<usize> = Vec::with_capacity(total + 1);
    cum.push(0);
    for &sz in &raw_sizes {
        cum.push(cum.last().unwrap() + sz);
    }
    let left_fits = |sp: usize| cum[sp] + sp * 2 <= usable;
    let right_fits = |sp: usize| {
        let right_count = total - sp - 1;
        (cum[total] - cum[sp + 1]) + right_count * 2 <= usable
    };

    let mut split_point = total / 2;
    if !left_fits(split_point) || !right_fits(split_point) {
        split_point = 1;
        for sp in 1..total.saturating_sub(1) {
            if left_fits(sp) && right_fits(sp) {
                split_point = sp;
                if sp >= total / 2 {
                    break;
                }
            }
        }
    }

    let promoted_sep = new_cells[split_point].1.clone();
    let promoted_child = new_cells[split_point].0;
    let right_branch_id = alloc.allocate()?;

    {
        let left_raw: Vec<Vec<u8>> = new_cells[..split_point]
            .iter()
            .map(|(child, key)| branch_node::build_cell(*child, key))
            .collect();
        let left_refs: Vec<&[u8]> = left_raw.iter().map(|c| c.as_slice()).collect();
        let page = pages.get_page_mut(&branch_id).unwrap();
        page.rebuild_cells(&left_refs);
        page.set_right_child(promoted_child);
    }

    {
        let mut right_page = Page::new(right_branch_id, PageType::Branch, txn_id);
        let right_raw: Vec<Vec<u8>> = new_cells[split_point + 1..]
            .iter()
            .map(|(child, key)| branch_node::build_cell(*child, key))
            .collect();
        let right_refs: Vec<&[u8]> = right_raw.iter().map(|c| c.as_slice()).collect();
        right_page.rebuild_cells(&right_refs);
        right_page.set_right_child(final_right_child);
        pages.insert_page(right_branch_id, right_page);
    }

    Ok((promoted_sep, right_branch_id))
}

fn remove_child_from_branch(page: &mut Page, child_idx: usize) {
    let n = page.num_cells() as usize;
    if child_idx < n {
        let cell_sz = branch_node::get_cell_size(page, child_idx as u16);
        page.delete_cell_at(child_idx as u16, cell_sz);
    } else {
        assert!(n > 0, "cannot remove right_child from branch with 0 cells");
        let last_child = branch_node::read_cell(page, (n - 1) as u16).child;
        let cell_sz = branch_node::get_cell_size(page, (n - 1) as u16);
        page.delete_cell_at((n - 1) as u16, cell_sz);
        page.set_right_child(last_child);
    }
}

fn propagate_remove_up(
    pages: &mut impl MutablePageMap,
    alloc: &mut PageAllocator,
    txn_id: TxnId,
    path: &mut [(PageId, usize)],
    depth: &mut u16,
) -> Result<PageId> {
    let mut level = path.len();
    let mut need_remove_at_level = true;
    let mut new_child = PageId(0);

    while level > 0 && need_remove_at_level {
        level -= 1;
        let (ancestor_id, child_idx) = path[level];
        let new_ancestor = cow_page(pages, alloc, ancestor_id, txn_id)?;

        {
            let page = pages.get_page_mut(&new_ancestor).unwrap();
            remove_child_from_branch(page, child_idx);
        }

        let num_cells = pages.get_page(&new_ancestor).unwrap().num_cells();

        if num_cells > 0 || level == 0 {
            if num_cells == 0 && level == 0 {
                let only_child = pages.get_page(&new_ancestor).unwrap().right_child();
                alloc.free(new_ancestor);
                pages.remove_page(&new_ancestor);
                // Only a root collapse shrinks global depth (a walk-capacity
                // bound that must stay >= true height, hence >= 1).
                *depth = (*depth).saturating_sub(1).max(1);
                return Ok(only_child);
            }
            new_child = new_ancestor;
            need_remove_at_level = false;
        } else {
            // Non-root branch drained: splice its only child up. Global depth
            // unchanged - other subtrees keep the full height.
            let only_child = pages.get_page(&new_ancestor).unwrap().right_child();
            alloc.free(new_ancestor);
            pages.remove_page(&new_ancestor);

            new_child = only_child;
            need_remove_at_level = false;
        }
    }

    if level > 0 {
        let remaining_path = &mut path[..level];
        new_child = propagate_cow_up(pages, alloc, txn_id, remaining_path, new_child)?;
    }

    Ok(new_child)
}

#[cfg(test)]
#[path = "btree_tests.rs"]
mod tests;
