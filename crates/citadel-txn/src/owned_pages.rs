//! Page owners retained by a writer, with static map access for tree kernels.

use std::sync::Arc;

use citadel_buffer::cursor::{MutablePageMap, PageMap};
use citadel_core::PageId;
use citadel_page::page::Page;
use rustc_hash::FxHashMap;

use crate::undo_map::UndoMap;

/// Writer page references plus reusable pointer buckets. Mutable access isolates
/// shared allocations, but does not allocate a new physical page ID: callers
/// must retain the existing transaction-ID CoW rule before changing a page.
///
/// A mark keeps the version that each page has when it is set. Only pages that
/// change afterwards are copied.
#[derive(Default)]
pub(crate) struct OwnedPages {
    pages: UndoMap<PageId, Arc<Page>>,
}

impl PageMap for OwnedPages {
    #[inline]
    fn get_page(&self, id: &PageId) -> Option<&Page> {
        self.pages.get(id).map(Arc::as_ref)
    }
}

impl MutablePageMap for OwnedPages {
    #[inline]
    fn get_page_mut(&mut self, id: &PageId) -> Option<&mut Page> {
        self.pages.get_mut(id).map(Arc::make_mut)
    }

    #[inline]
    fn insert_page(&mut self, id: PageId, page: Page) {
        self.pages.insert(id, Arc::new(page));
    }

    #[inline]
    fn remove_page(&mut self, id: &PageId) {
        self.pages.remove(id);
    }
}

impl OwnedPages {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        let pages = FxHashMap::with_capacity_and_hasher(capacity, Default::default());
        Self {
            pages: pages.into(),
        }
    }

    /// The marks of the pages, see [`UndoMap::mark`].
    pub(crate) fn mark(&mut self) {
        self.pages.mark();
    }

    pub(crate) fn go_back(&mut self, mark: usize) {
        self.pages.go_back(mark);
    }

    pub(crate) fn forget(&mut self, mark: usize) {
        self.pages.forget(mark);
    }

    #[cfg(test)]
    pub(crate) fn insert_shared(&mut self, id: PageId, page: Arc<Page>) {
        self.pages.insert(id, page);
    }

    #[cfg(test)]
    pub(crate) fn get_shared(&self, id: &PageId) -> Option<&Arc<Page>> {
        self.pages.get(id)
    }

    /// A loader error leaves an absent entry absent. The loader is responsible
    /// for authentication, validation, identity and snapshot bounds as today.
    #[inline]
    pub(crate) fn get_or_try_insert_shared<E>(
        &mut self,
        id: PageId,
        load: impl FnOnce() -> Result<Arc<Page>, E>,
    ) -> Result<&Page, E> {
        self.pages.get_or_try_load(id, load).map(Arc::as_ref)
    }

    /// Transfer a complete immutable allocation to the committed pool without
    /// copying its body. This is deliberately separate from discard removal.
    #[inline]
    pub(crate) fn remove_shared(&mut self, id: &PageId) -> Option<Arc<Page>> {
        self.pages.remove(id)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&PageId, &Page)> {
        self.pages.iter().map(|(id, page)| (id, page.as_ref()))
    }

    pub(crate) fn len(&self) -> usize {
        self.pages.len()
    }

    /// Retain immutable page versions without copying their bodies. Later
    /// writer access goes through `Arc::make_mut`, including for pages whose
    /// physical ID and transaction ID do not change.
    pub(crate) fn snapshot(&self) -> FxHashMap<PageId, Arc<Page>> {
        FxHashMap::clone(&self.pages)
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.pages.capacity()
    }

    /// Release every page reference before parking only the bucket allocation.
    pub(crate) fn clear(&mut self) {
        self.pages.clear();
    }
}

#[cfg(test)]
#[path = "owned_pages_tests.rs"]
mod tests;
