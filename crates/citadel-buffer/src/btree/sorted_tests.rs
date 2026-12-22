use std::collections::BTreeMap;

use citadel_core::types::PageType;
use citadel_core::Error;
use citadel_page::page::Page;
use rustc_hash::{FxHashMap, FxHashSet};

use super::*;

type Pages = FxHashMap<PageId, Page>;
type Model = BTreeMap<Vec<u8>, (ValueType, Vec<u8>)>;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
}

/// A key of one of many lengths. Keys drawn from one `spread` often repeat and share prefixes.
fn key(rng: &mut Rng, spread: usize) -> Vec<u8> {
    let number = rng.below(spread) as u32;
    let mut key = number.to_be_bytes().to_vec();
    key.resize(4 + (number as usize * 37) % 90, b'k');
    key
}

/// An inline value, or a reference to an overflow chain that no test follows.
fn value(rng: &mut Rng) -> (ValueType, Vec<u8>) {
    if rng.below(12) == 0 {
        let chain = leaf_node::OverflowRef {
            first_page: PageId(1_000_000 + rng.below(1_000_000) as u32),
            total_len: 9_000,
        };
        return (ValueType::Overflow, chain.to_bytes().to_vec());
    }
    let length = rng.below(300);
    (ValueType::Inline, vec![rng.below(256) as u8; length])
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
    fn new(rng: &mut Rng, entries: usize, spread: usize) -> Self {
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
        let mut rng = Rng(seed);
        let spread = [40, 600, 6_000, 40_000][rng.below(4)];
        let entries = [0, 5, 300, 2_500][rng.below(4)];
        let mut fixture = Fixture::new(&mut rng, entries, spread);
        for batch in 0..6 {
            let shape = format!("seed {seed}, batch {batch}");
            let txn = TxnId(2 + batch);
            let before = fixture.tree.clone();
            let held = fixture.model.clone();
            let mut keys: Vec<Vec<u8>> = (0..rng.below(1_500))
                .map(|_| key(&mut rng, spread))
                .collect();
            keys.sort();
            keys.dedup();
            let deletes = rng.below(3);
            let depth = fixture.tree.depth;
            let root = fixture.tree.root;
            let start = keys
                .first()
                .filter(|_| rng.below(2) == 0)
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
                if deletes == 0 || (deletes == 1 && rng.below(2) == 0) {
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
            if batch == 0 || rng.below(3) == 0 {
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
    let mut rng = Rng(13);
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
    let mut rng = Rng(7);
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
    let mut rng = Rng(11);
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
