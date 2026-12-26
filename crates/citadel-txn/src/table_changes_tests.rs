use std::collections::{BTreeMap, BTreeSet};

use citadel_core::{CancelToken, MAX_INLINE_VALUE_SIZE};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use rustc_hash::{FxHashMap, FxHashSet};

use super::*;
use crate::manager::tests::create_test_manager;
use crate::manager::TxnManager;
use crate::write_txn::WriteTxn;

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;
type Change = (Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>);

/// A value, one in twenty too long for its leaf. Equal ones are drawn again and again.
fn value(rng: &mut StdRng) -> Vec<u8> {
    let length = match rng.gen_range(0..20) {
        0 => MAX_INLINE_VALUE_SIZE + 1 + rng.gen_range(0..2) * 9_000,
        _ => rng.gen_range(0..40),
    };
    vec![rng.gen_range(0..4); length]
}

/// The key with a number, of between four and `longest` bytes.
fn key(number: usize, longest: usize) -> Vec<u8> {
    let mut key = (number as u32).to_be_bytes().to_vec();
    key.resize(4 + (number * 37) % (longest - 3), b'k');
    key
}

fn table() -> TxnManager {
    let manager = create_test_manager();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"t").unwrap();
    writer.commit().unwrap();
    manager
}

fn put(writer: &mut WriteTxn<'_>, rows: &mut Rows, key: Vec<u8>, value: Vec<u8>) {
    writer.table_insert(b"t", &key, &value).unwrap();
    rows.insert(key, value);
}

fn delete(writer: &mut WriteTxn<'_>, rows: &mut Rows, key: &[u8]) {
    writer.table_delete(b"t", key).unwrap();
    rows.remove(key);
}

/// A page and the keys it can hold: from one on, up to another.
type Page = (PageId, Option<Vec<u8>>, Option<Vec<u8>>);

/// A snapshot, the rows it has to hold, and its leaves with the number of rows in each.
struct Taken<'m> {
    txn: ReadTxn<'m>,
    rows: Rows,
    leaves: FxHashMap<Page, u64>,
}

impl<'m> Taken<'m> {
    fn new(manager: &'m TxnManager, rows: &Rows) -> Self {
        let mut txn = manager.begin_read();
        let root = txn.root_of(b"t").unwrap().unwrap();
        let mut leaves = FxHashMap::default();
        let mut open: Vec<Page> = vec![(root, None, None)];
        while let Some((id, mut from, end)) = open.pop() {
            let page = txn.fetch_snapshot_page(id).unwrap();
            if page.page_type() == Some(PageType::Leaf) {
                leaves.insert((id, from, end), page.num_cells().into());
                continue;
            }
            for cell in 0..page.num_cells() {
                let branch = branch_node::read_cell(&page, cell);
                let separator = Some(branch.key.to_vec());
                open.push((branch.child, from, separator.clone()));
                from = separator;
            }
            open.push((page.right_child(), from, end));
        }
        Self {
            txn,
            rows: rows.clone(),
            leaves,
        }
    }

    /// The pages that a walk comes to, with the keys it takes them to hold.
    fn walked(&mut self) -> FxHashSet<Page> {
        let root = self.txn.root_of(b"t").unwrap();
        let mut walk = Walk::new(&self.txn, root);
        let mut pages = FxHashSet::default();
        while let Some(next) = &walk.next {
            if let Next::Subtree(Subtree { root, extent }) = next {
                let bound = |key: Option<&[u8]>| key.map(<[u8]>::to_vec);
                pages.insert((*root, bound(extent.from()), bound(extent.end().1)));
            }
            walk.step().unwrap();
        }
        pages
    }

    fn rows_missing_in(&self, other: &Taken<'_>) -> u64 {
        let leaves = self.leaves.iter();
        let missing = leaves.filter(|(leaf, _)| !other.leaves.contains_key(*leaf));
        missing.map(|(_, rows)| rows).sum()
    }
}

/// What `new` holds differently from `old`, and how many rows were read to find it.
fn collect(new: &mut ReadTxn<'_>, old: &mut ReadTxn<'_>, table: &[u8]) -> (Vec<Change>, u64) {
    let measurement = new.measure_scans();
    let mut changes = Vec::new();
    new.table_changes_since(old, table, |row| {
        let owned = |value: Option<&[u8]>| value.map(<[u8]>::to_vec);
        changes.push((row.key.to_vec(), owned(row.old), owned(row.new)));
        Ok(true)
    })
    .unwrap();
    (changes, measurement.rows_scanned())
}

fn full_comparison(old: &Rows, new: &Rows) -> Vec<Change> {
    let keys: BTreeSet<_> = old.keys().chain(new.keys()).collect();
    keys.into_iter()
        .filter(|key| old.get(*key) != new.get(*key))
        .map(|key| (key.clone(), old.get(key).cloned(), new.get(key).cloned()))
        .collect()
}

/// Two snapshots differ, either way, in what a full comparison finds. To find it, no row is read
/// from a leaf that both have.
fn check(a: &mut Taken<'_>, b: &mut Taken<'_>, shape: &str) {
    let unshared = a.rows_missing_in(b) + b.rows_missing_in(a);
    let one_way = |new: &mut Taken<'_>, old: &mut Taken<'_>| {
        let (changes, read) = collect(&mut new.txn, &mut old.txn, b"t");
        assert_eq!(changes, full_comparison(&old.rows, &new.rows), "{shape}");
        assert!(read <= unshared, "{shape}: {read} of {unshared} rows read");
    };
    one_way(a, b);
    one_way(b, a);
}

#[test]
fn two_snapshots_differ_in_what_a_full_comparison_finds() {
    for seed in 0..9 {
        let mut rng = StdRng::seed_from_u64(seed);
        // The longest keys leave room for a few in a page, and make the tree deep.
        let (spread, longest) = [(60, 60), (1_500, 60), (300, 1_900)][seed as usize % 3];
        let manager = table();
        let mut rows = Rows::new();
        let mut taken: Vec<Taken> = Vec::new();
        for commit in 0..12 {
            let mut writer = manager.begin_write().unwrap();
            let (count, deletes) = match commit {
                0 => (spread, 0),
                _ => ([1, 3, 20, 100][rng.gen_range(0..4)], rng.gen_range(0..5)),
            };
            // Keys from everywhere, or neighbours.
            let run = rng.gen_ratio(2, 3).then(|| rng.gen_range(0..spread));
            for at in 0..count {
                let number = match run {
                    Some(start) => (start + at) % spread,
                    None => rng.gen_range(0..spread),
                };
                let key = key(number, longest);
                if rng.gen_range(0..4) < deletes {
                    delete(&mut writer, &mut rows, &key);
                    continue;
                }
                let value = match rows.get(&key) {
                    Some(held) if rng.gen_ratio(1, 4) => held.clone(),
                    _ => value(&mut rng),
                };
                put(&mut writer, &mut rows, key, value);
            }
            writer.commit().unwrap();
            let mut now = Taken::new(&manager, &rows);
            for then in &mut taken {
                check(&mut now, then, &format!("seed {seed}, commit {commit}"));
            }
            if rng.gen() {
                taken.push(now);
            }
            if taken.len() > 3 {
                taken.remove(rng.gen_range(0..3));
            }
        }
    }
}

#[test]
fn pages_behind_those_that_come_or_go_are_passed_over() {
    let manager = table();
    let mut rows = Rows::new();
    let mut taken: Vec<Taken> = Vec::new();
    for (arrive, numbers) in [
        (true, 0..100),
        (true, 200..300),
        (true, 100..200),
        (false, 80..220),
        (true, 140..150),
        (false, 0..40),
        (false, 260..300),
    ] {
        let mut writer = manager.begin_write().unwrap();
        for number in numbers.clone() {
            let key = key(number, 1_900);
            if arrive {
                put(&mut writer, &mut rows, key, vec![7; 20]);
            } else {
                delete(&mut writer, &mut rows, &key);
            }
        }
        writer.commit().unwrap();
        let mut now = Taken::new(&manager, &rows);
        let walked = now.walked();
        assert!(now.leaves.keys().all(|leaf| walked.contains(leaf)));
        for (at, then) in taken.iter_mut().enumerate() {
            check(&mut now, then, &format!("{arrive} {numbers:?}, since {at}"));
        }
        taken.push(now);
    }
}

fn filled(rows: u32) -> TxnManager {
    let manager = table();
    let mut writer = manager.begin_write().unwrap();
    for number in 0..rows {
        writer
            .table_insert(b"t", &number.to_be_bytes(), &[7; 30])
            .unwrap();
    }
    writer.commit().unwrap();
    manager
}

#[test]
fn matching_page_numbers_in_different_databases_do_not_hide_changes() {
    fn sample(byte: u8) -> (TxnManager, Rows) {
        let manager = table();
        let mut writer = manager.begin_write().unwrap();
        let mut rows = Rows::new();
        let large = MAX_INLINE_VALUE_SIZE + 100;
        put(&mut writer, &mut rows, b"a".to_vec(), vec![byte; 8]);
        put(&mut writer, &mut rows, b"b".to_vec(), vec![byte; large]);
        put(&mut writer, &mut rows, b"c".to_vec(), vec![7; large]);
        writer.commit().unwrap();
        (manager, rows)
    }

    let (left, before) = sample(1);
    let (right, after) = sample(2);
    let mut old = left.begin_read();
    let mut new = right.begin_read();
    assert_eq!(old.root_of(b"t").unwrap(), new.root_of(b"t").unwrap());
    let changes = collect(&mut new, &mut old, b"t").0;
    assert_eq!(changes.len(), 2);
    assert_eq!(changes, full_comparison(&before, &after));
    assert_eq!(
        collect(&mut old, &mut new, b"t").0,
        full_comparison(&after, &before)
    );
}

#[test]
fn a_small_change_of_a_large_table_reads_few_rows() {
    let manager = filled(10_000);
    let mut then = manager.begin_read();
    let mut writer = manager.begin_write().unwrap();
    writer
        .table_insert(b"t", &5_000_u32.to_be_bytes(), b"changed")
        .unwrap();
    writer.table_delete(b"t", &9_999_u32.to_be_bytes()).unwrap();
    writer.commit().unwrap();
    let mut now = manager.begin_read();
    let (changes, read) = collect(&mut now, &mut then, b"t");
    assert_eq!(changes.len(), 2);
    assert!((3..1_200).contains(&read), "{read} rows read");
    let mut same = manager.begin_read();
    assert_eq!(collect(&mut now, &mut same, b"t"), (vec![], 0));
}

#[test]
fn a_table_that_only_one_snapshot_knows_arrives_or_leaves_as_a_whole() {
    let manager = filled(3);
    let mut before = manager.begin_read();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"fresh").unwrap();
    writer.table_insert(b"fresh", b"a", b"1").unwrap();
    writer.drop_table(b"t").unwrap();
    writer.commit().unwrap();
    let mut after = manager.begin_read();
    let arrived = (b"a".to_vec(), None, Some(b"1".to_vec()));
    assert_eq!(collect(&mut after, &mut before, b"fresh").0, [arrived]);
    let row = |number: u32| (number.to_be_bytes().to_vec(), Some(vec![7; 30]), None);
    assert_eq!(collect(&mut after, &mut before, b"t").0, [0, 1, 2].map(row));
    let unknown = after.table_changes_since(&mut before, b"neither", |_| Ok(true));
    assert!(matches!(unknown, Err(Error::TableNotFound(name)) if name == "neither"));
}

#[test]
fn a_comparison_ends_when_it_is_told_to() {
    let manager = filled(5_000);
    let mut before = manager.begin_read();
    let mut writer = manager.begin_write().unwrap();
    writer.table_truncate(b"t").unwrap();
    writer.commit().unwrap();
    let mut after = manager.begin_read();
    let mut seen = 0;
    after
        .table_changes_since(&mut before, b"t", |_| {
            seen += 1;
            Ok(seen < 10)
        })
        .unwrap();
    assert_eq!(seen, 10);

    let token = CancelToken::new();
    before.set_cancel(Some(token.clone()));
    let stopped = after.table_changes_since(&mut before, b"t", |_| {
        token.cancel();
        Ok(true)
    });
    assert!(matches!(stopped, Err(Error::Interrupted)));
}
