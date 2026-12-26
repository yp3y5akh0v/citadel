//! A map that can go back to what it held when a mark was set.

use std::borrow::Borrow;
use std::hash::Hash;
use std::ops::Deref;

use rustc_hash::FxHashMap;

type Changes<K, V> = FxHashMap<K, Option<V>>;

/// Reads go to the map itself. A change also records what was there before, once for each key,
/// if a mark is set.
pub(crate) struct UndoMap<K, V> {
    entries: FxHashMap<K, V>,
    /// For each mark, oldest first: what was there then under the keys changed since.
    /// An unchanged mark needs no map. It may acquire one when a nested mark is released.
    marks: Vec<Option<Changes<K, V>>>,
}

impl<K, V> Default for UndoMap<K, V> {
    fn default() -> Self {
        Self::from(FxHashMap::default())
    }
}

impl<K, V> From<FxHashMap<K, V>> for UndoMap<K, V> {
    fn from(entries: FxHashMap<K, V>) -> Self {
        Self {
            entries,
            marks: Vec::new(),
        }
    }
}

impl<K, V> Deref for UndoMap<K, V> {
    type Target = FxHashMap<K, V>;

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

impl<K: Eq + Hash + Clone, V: Clone> UndoMap<K, V> {
    #[inline]
    pub(crate) fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ToOwned<Owned = K> + ?Sized,
    {
        let value = self.entries.get_mut(key)?;
        if let Some(mark) = self.marks.last_mut() {
            let mark = mark.get_or_insert_default();
            if !mark.contains_key(key) {
                mark.insert(key.to_owned(), Some(value.clone()));
            }
        }
        Some(value)
    }

    #[inline]
    pub(crate) fn insert(&mut self, key: K, value: V) {
        let Some(mark) = self.marks.last_mut() else {
            self.entries.insert(key, value);
            return;
        };
        let before = self.entries.insert(key.clone(), value);
        mark.get_or_insert_default().entry(key).or_insert(before);
    }

    pub(crate) fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let (key, value) = self.entries.remove_entry(key)?;
        if let Some(mark) = self.marks.last_mut() {
            mark.get_or_insert_default()
                .entry(key)
                .or_insert_with(|| Some(value.clone()));
        }
        Some(value)
    }

    /// The entry of a key, which `load` makes if it is not there. That is no change: a loaded
    /// entry holds what the key has always stood for.
    #[inline]
    pub(crate) fn get_or_try_load<E>(
        &mut self,
        key: K,
        load: impl FnOnce() -> Result<V, E>,
    ) -> Result<&V, E> {
        use std::collections::hash_map::Entry;
        Ok(match self.entries.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(load()?),
        })
    }

    /// Sets a mark. Those that are set are numbered from 0, oldest first.
    pub(crate) fn mark(&mut self) {
        self.marks.push(None);
    }

    /// Takes back every change since a mark, which stays set. Later marks are forgotten.
    pub(crate) fn go_back(&mut self, mark: usize) {
        for changed in self.marks.drain(mark..).rev().flatten() {
            for (key, before) in changed {
                match before {
                    Some(value) => self.entries.insert(key, value),
                    None => self.entries.remove(&key),
                };
            }
        }
        self.mark();
    }

    /// Forgets a mark and those set later. What has changed since then has changed since the
    /// mark before it.
    pub(crate) fn forget(&mut self, mark: usize) {
        let (kept, forgotten) = self.marks.split_at_mut(mark);
        if let Some(earlier) = kept.last_mut() {
            for changes in forgotten.iter_mut().filter_map(Option::take) {
                if let Some(map) = earlier {
                    for (key, before) in changes {
                        map.entry(key).or_insert(before);
                    }
                } else {
                    *earlier = Some(changes);
                }
            }
        }
        self.marks.truncate(mark);
    }

    /// Forgets all entries and marks, but keeps the memory of the map.
    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.marks.clear();
    }
}

#[cfg(test)]
#[path = "undo_map_tests.rs"]
mod tests;
