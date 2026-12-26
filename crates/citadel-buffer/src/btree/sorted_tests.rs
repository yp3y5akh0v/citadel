use std::collections::BTreeMap;

use citadel_core::types::PageType;
use citadel_core::Error;
use citadel_page::page::Page;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use rustc_hash::{FxHashMap, FxHashSet};

use super::*;

type Pages = FxHashMap<PageId, Page>;
type Model = BTreeMap<Vec<u8>, (ValueType, Vec<u8>)>;

/// A key of one of many lengths. Keys drawn from one `spread` often repeat and share prefixes.
fn key(rng: &mut StdRng, spread: u32) -> Vec<u8> {
    let number = rng.gen_range(0..spread);
    let mut key = number.to_be_bytes().to_vec();
    key.resize(4 + (number as usize * 37) % 90, b'k');
    key
}

/// An inline value, or a reference to an overflow chain that no test follows.
fn value(rng: &mut StdRng) -> (ValueType, Vec<u8>) {
    if rng.gen_ratio(1, 12) {
        let chain = leaf_node::OverflowRef {
            first_page: PageId(rng.gen_range(1_000_000..2_000_000)),
            total_len: 9_000,
        };
        return (ValueType::Overflow, chain.to_bytes().to_vec());
    }
    let length = rng.gen_range(0..300);
    (ValueType::Inline, vec![rng.gen(); length])
}

fn first_page(held: Option<&(ValueType, Vec<u8>)>) -> Option<OldValue> {
    held.map(|(kind, bytes)| OldValue {
        overflow: (*kind == ValueType::Overflow)
            .then(|| leaf_node::OverflowRef::from_bytes(bytes).first_page),
    })
}

/// Every entry in key order, and every page the tree reaches.
fn contents(tree: &BTree, pages: &Pages) -> (Model, FxHashSet<PageId>) {
    let mut entries = Model::new();
    let mut reached = FxHashSet::default();
    let mut pending = vec![(tree.root, None::<Vec<u8>>, None::<Vec<u8>>)];
    while let Some((id, from, end)) = pending.pop() {
        assert!(reached.insert(id), "page {id:?} is reached twice");
        let page = &pages[&id];
        if page.page_type() == Some(PageType::Leaf) {
            assert!(page.num_cells() > 0 || id == tree.root, "{id:?} is empty");
            for i in 0..page.num_cells() {
                let cell = leaf_node::read_cell(page, i);
                assert!(from.as_deref().is_none_or(|from| cell.key >= from));
                assert!(end.as_deref().is_none_or(|end| cell.key < end));
                let entry = (cell.val_type, cell.value.to_vec());
                assert!(entries.insert(cell.key.to_vec(), entry).is_none());
            }
            continue;
        }
        let mut from = from;
        for i in 0..page.num_cells() {
            let cell = branch_node::read_cell(page, i);
            let separator = Some(cell.key.to_vec());
            pending.push((cell.child, from, separator.clone()));
            from = separator;
        }
        pending.push((page.right_child(), from, end));
    }
    (entries, reached)
}

fn walk(tree_depth: u16) -> impl FnMut(&mut Pages, PageId, &[u8]) -> Result<(LeafPath, PageId)> {
    move |pages, root, key| BTree::from_existing(root, tree_depth, 0).walk_to_leaf(pages, key)
}

struct Fixture {
    pages: Pages,
    alloc: PageAllocator,
    tree: BTree,
    model: Model,
}

impl Fixture {
    fn new(rng: &mut StdRng, entries: usize, spread: u32) -> Self {
        let mut pages = Pages::default();
        let mut alloc = PageAllocator::new(0);
        let tree = BTree::new(&mut pages, &mut alloc, TxnId(1)).unwrap();
        let mut fixture = Self {
            pages,
            alloc,
            tree,
            model: Model::new(),
        };
        for _ in 0..entries {
            let (key, (kind, bytes)) = (key(rng, spread), value(rng));
            fixture
                .tree
                .insert(
                    &mut fixture.pages,
                    &mut fixture.alloc,
                    TxnId(1),
                    &key,
                    kind,
                    &bytes,
                )
                .unwrap();
            fixture.model.insert(key, (kind, bytes));
        }
        fixture
    }

    fn check(&self, shape: &str) {
        let (entries, reached) = contents(&self.tree, &self.pages);
        assert_eq!(entries, self.model, "{shape}");
        assert_eq!(self.tree.entry_count, self.model.len() as u64, "{shape}");
        let freed: FxHashSet<PageId> = self.alloc.freed_this_txn().iter().copied().collect();
        for id in self.alloc.allocated_this_txn() {
            let (used, free) = (reached.contains(id), freed.contains(id));
            assert!(used != free, "{shape}: {id:?} used {used}, free {free}");
        }
    }
}

#[test]
fn sorted_writes_leave_what_the_same_writes_leave_one_by_one() {
    for seed in 0..60 {
        let mut rng = StdRng::seed_from_u64(seed);
        let spread = [40, 600, 6_000, 40_000][rng.gen_range(0..4)];
        let entries = [0, 5, 300, 2_500][rng.gen_range(0..4)];
        let mut fixture = Fixture::new(&mut rng, entries, spread);
        for batch in 0..6 {
            let shape = format!("seed {seed}, batch {batch}");
            let txn = TxnId(2 + batch);
            let before = fixture.tree.clone();
            let held = fixture.model.clone();
            let mut keys: Vec<Vec<u8>> = (0..rng.gen_range(0..1_500))
                .map(|_| key(&mut rng, spread))
                .collect();
            keys.sort();
            keys.dedup();
            let deletes = rng.gen_range(0..3);
            let depth = fixture.tree.depth;
            let root = fixture.tree.root;
            let start = keys
                .first()
                .filter(|_| rng.gen())
                .map(|first| walk(depth)(&mut fixture.pages, root, first).unwrap());
            let mut writer = SortedWriter::new(
                &mut fixture.tree,
                &mut fixture.pages,
                &mut fixture.alloc,
                txn,
                walk(depth),
            );
            if let Some((path, leaf)) = start {
                writer = writer.starting_at(path, leaf);
            }
            for key in keys {
                // Batches that only delete, that only store, and mixed ones.
                if deletes == 0 || (deletes == 1 && rng.gen()) {
                    let old = writer.delete(&key).unwrap();
                    let removed = fixture.model.remove(&key);
                    assert_eq!(old, first_page(removed.as_ref()), "{shape}");
                } else {
                    let (kind, bytes) = value(&mut rng);
                    let old = writer.put(&key, kind, &bytes).unwrap();
                    let replaced = fixture.model.insert(key, (kind, bytes));
                    assert_eq!(old, first_page(replaced.as_ref()), "{shape}");
                }
            }
            fixture.check(&shape);
            // The pages of the tree as it was are still its pages: a reader may hold them.
            if batch == 0 || rng.gen_ratio(1, 3) {
                let (entries, _) = contents(&before, &fixture.pages);
                assert_eq!(entries, held, "{shape}: the tree before the batch");
            }
        }
    }
}

#[test]
fn a_run_of_keys_behind_all_others_fills_its_leaves() {
    let mut pages = Pages::default();
    let mut alloc = PageAllocator::new(0);
    let mut tree = BTree::new(&mut pages, &mut alloc, TxnId(1)).unwrap();
    let mut walks = 0;
    let count = |pages: &mut Pages, root, key: &[u8]| {
        walks += 1;
        walk(8)(pages, root, key)
    };
    let mut writer = SortedWriter::new(&mut tree, &mut pages, &mut alloc, TxnId(1), count);
    for number in 0..20_000_u32 {
        let old = writer.put(&number.to_be_bytes(), ValueType::Inline, &[7; 20]);
        assert_eq!(old.unwrap(), None);
    }
    assert_eq!(walks, 1);
    let (entries, reached) = contents(&tree, &pages);
    assert_eq!(entries.len(), 20_000);
    let cell = leaf_node::cell_size(4, 20) + 2;
    let full = 20_000 * cell / citadel_core::constants::USABLE_SIZE;
    assert!(
        reached.len() <= full + full / 20 + 4,
        "{} pages for {full} full ones",
        reached.len()
    );
}

/// Only behind the last leaf of the tree is a key the start of a longer run.
#[test]
fn a_key_behind_a_full_leaf_in_the_middle_splits_it_in_halves() {
    let mut pages = Pages::default();
    let mut alloc = PageAllocator::new(0);
    let mut tree = BTree::new(&mut pages, &mut alloc, TxnId(1)).unwrap();
    let mut writer = SortedWriter::new(&mut tree, &mut pages, &mut alloc, TxnId(1), walk(8));
    for number in 0..2_000_u32 {
        let key = (number * 2).to_be_bytes();
        writer.put(&key, ValueType::Inline, &[7; 20]).unwrap();
    }
    let (_, first) = walk(8)(&mut pages, tree.root, b"").unwrap();
    let full = pages[&first].num_cells();
    let mut behind = leaf_node::read_key(&pages[&first], full - 1).to_vec();
    behind.push(0);

    let mut writer = SortedWriter::new(&mut tree, &mut pages, &mut alloc, TxnId(1), walk(8));
    writer.put(&behind, ValueType::Inline, &[7; 20]).unwrap();
    for key in [b"".as_slice(), behind.as_slice()] {
        let (_, half) = walk(8)(&mut pages, tree.root, key).unwrap();
        let cells = pages[&half].num_cells();
        assert!(cells > full / 3, "{cells} of {full} cells");
    }
}

#[test]
fn a_batch_walks_once_to_each_leaf_behind_the_one_it_starts_at() {
    let mut rng = StdRng::seed_from_u64(13);
    let mut fixture = Fixture::new(&mut rng, 2_000, 5_000);
    let (_, reached) = contents(&fixture.tree, &fixture.pages);
    let is_leaf = |id: &&PageId| fixture.pages[id].page_type() == Some(PageType::Leaf);
    let leaves = reached.iter().filter(is_leaf).count();
    let (root, depth) = (fixture.tree.root, fixture.tree.depth);
    let (path, leaf) = walk(depth)(&mut fixture.pages, root, b"").unwrap();
    let mut walks = 0;
    let mut writer = SortedWriter::new(
        &mut fixture.tree,
        &mut fixture.pages,
        &mut fixture.alloc,
        TxnId(2),
        |pages: &mut Pages, root, key: &[u8]| {
            walks += 1;
            walk(depth)(pages, root, key)
        },
    )
    .starting_at(path, leaf);
    for (key, held) in &mut fixture.model {
        writer.put(key, ValueType::Inline, b"").unwrap();
        *held = (ValueType::Inline, Vec::new());
    }
    assert!(leaves > 10);
    assert_eq!(walks, leaves - 1);
    fixture.check("every value emptied");
}

#[test]
fn a_key_that_is_not_there_copies_no_page() {
    let mut rng = StdRng::seed_from_u64(7);
    let mut fixture = Fixture::new(&mut rng, 2_000, 5_000);
    let root = fixture.tree.root;
    let depth = fixture.tree.depth;
    let mut writer = SortedWriter::new(
        &mut fixture.tree,
        &mut fixture.pages,
        &mut fixture.alloc,
        TxnId(2),
        walk(depth),
    );
    for number in 0..5_000_u32 {
        let missing = [&number.to_be_bytes()[..], b"!"].concat();
        assert_eq!(writer.delete(&missing).unwrap(), None);
    }
    assert_eq!(fixture.tree.root, root);
    fixture.check("nothing deleted");
}

#[test]
fn a_page_that_cannot_be_loaded_ends_the_batch() {
    let mut rng = StdRng::seed_from_u64(11);
    let mut fixture = Fixture::new(&mut rng, 2_000, 5_000);
    let depth = fixture.tree.depth;
    let mut walks = 0;
    let mut writer = SortedWriter::new(
        &mut fixture.tree,
        &mut fixture.pages,
        &mut fixture.alloc,
        TxnId(2),
        |pages: &mut Pages, root, key: &[u8]| {
            walks += 1;
            if walks == 3 {
                return Err(Error::PageOutOfBounds(PageId(9)));
            }
            walk(depth)(pages, root, key)
        },
    );
    let outcome = (0..5_000_u32).try_for_each(|number| {
        let key = number.to_be_bytes();
        writer.put(&key, ValueType::Inline, b"v").map(|_| ())
    });
    assert!(matches!(outcome, Err(Error::PageOutOfBounds(PageId(9)))));
}

#[test]
fn decreasing_keys_revisit_an_earlier_leaf_after_appending() {
    let mut pages = Pages::default();
    let mut alloc = PageAllocator::new(0);
    let mut tree = BTree::new(&mut pages, &mut alloc, TxnId(1)).unwrap();
    let mut writer = SortedWriter::new(&mut tree, &mut pages, &mut alloc, TxnId(1), walk(8));
    for n in 0..300_u32 {
        writer
            .put(&n.to_be_bytes(), ValueType::Inline, &[7; 120])
            .unwrap();
    }
    // The cached leaf came from a split. Going back must replace the
    // first entry, not create an unreachable second copy of it.
    let first = 0u32.to_be_bytes();
    assert!(writer
        .put(&first, ValueType::Inline, b"changed")
        .unwrap()
        .is_some());
    let (entries, _) = contents(&tree, &pages);
    assert_eq!(entries.len(), 300);
    assert_eq!(entries[first.as_slice()].1, b"changed");

    // Reaching a leaf by an ordinary walk must establish the same bounds.
    let mut writer = SortedWriter::new(&mut tree, &mut pages, &mut alloc, TxnId(2), walk(8));
    assert!(!writer
        .insert(&299u32.to_be_bytes(), ValueType::Inline, b"x")
        .unwrap());
    assert!(!writer.insert(&first, ValueType::Inline, b"x").unwrap());
    assert!(writer.delete(&299u32.to_be_bytes()).unwrap().is_some());
    assert!(writer.delete(&first).unwrap().is_some());
    let (entries, _) = contents(&tree, &pages);
    assert_eq!(entries.len(), 298);
}

#[test]
fn decreasing_keys_in_mixed_batches_preserve_the_old_tree() {
    for seed in 0..8 {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut fixture = Fixture::new(&mut rng, 600, 1_000);
        let initial = fixture.tree.clone();
        let held = fixture.model.clone();
        let mut writer = SortedWriter::new(
            &mut fixture.tree,
            &mut fixture.pages,
            &mut fixture.alloc,
            TxnId(2),
            walk(8),
        );
        for _ in 0..2_000 {
            let key = key(&mut rng, 1_000);
            match rng.gen_range(0..3) {
                0 => {
                    let removed = fixture.model.remove(&key);
                    assert_eq!(writer.delete(&key).unwrap(), first_page(removed.as_ref()));
                }
                1 => {
                    let (kind, bytes) = value(&mut rng);
                    let inserted = writer.insert(&key, kind, &bytes).unwrap();
                    assert_eq!(inserted, !fixture.model.contains_key(&key));
                    fixture.model.entry(key).or_insert((kind, bytes));
                }
                _ => {
                    let (kind, bytes) = value(&mut rng);
                    let old = writer.put(&key, kind, &bytes).unwrap();
                    let replaced = fixture.model.insert(key, (kind, bytes));
                    assert_eq!(old, first_page(replaced.as_ref()));
                }
            }
        }
        fixture.check("mixed writes");
        assert_eq!(contents(&initial, &fixture.pages).0, held);
    }
}
