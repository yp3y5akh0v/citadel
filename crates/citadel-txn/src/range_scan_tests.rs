use super::*;
use citadel_buffer::allocator::PageAllocator;
use citadel_buffer::btree::BTree;
use citadel_buffer::cursor::PageMap;
use citadel_core::{Error, PageType, TxnId};
use citadel_page::overflow;
use rustc_hash::{FxHashMap, FxHashSet};
use std::cell::Cell;
use std::sync::Arc;

struct TestPages {
    source: FxHashMap<PageId, Arc<Page>>,
    loaded: FxHashMap<PageId, Arc<Page>>,
    lookups: Cell<usize>,
    leaf_loads: Vec<PageId>,
    fail_on: Option<PageId>,
}

impl PageMap for TestPages {
    fn get_page(&self, id: &PageId) -> Option<&Page> {
        self.lookups.set(self.lookups.get() + 1);
        self.loaded.get(id).map(AsRef::as_ref)
    }
}

impl PageLoader for TestPages {
    fn ensure_loaded(&mut self, id: PageId) -> Result<()> {
        if self.fail_on == Some(id) {
            return Err(Error::PageOutOfBounds(id));
        }
        if !self.loaded.contains_key(&id) {
            let Some(page) = self.source.get(&id) else {
                return Err(Error::PageOutOfBounds(id));
            };
            self.loaded.insert(id, Arc::clone(page));
        }
        Ok(())
    }
}

impl LeafLoader for TestPages {
    type Leaf = Arc<Page>;

    fn load_leaf(&mut self, id: PageId) -> Result<Self::Leaf> {
        self.ensure_loaded(id)?;
        self.leaf_loads.push(id);
        Ok(Arc::clone(&self.loaded[&id]))
    }

    fn read_overflow(
        &mut self,
        reference: &OverflowRef,
        cancel: Option<&CancelToken>,
        budget: Option<&ReadBudget>,
    ) -> Result<Vec<u8>> {
        crate::overflow_io::read_chain_value_with_budget(self, reference, cancel, budget)
    }
}

type Rows = Vec<(Vec<u8>, Vec<u8>)>;

/// How many entries the fixture holds under `a`, tombstones included.
const FIXTURE_ENTRIES: u16 = 300;

/// The key of the fixture's entry `index`.
fn fixture_key(index: u16) -> [u8; 3] {
    let [high, low] = index.to_be_bytes();
    [b'a', high, low]
}

/// Every place a bound can take among the fixture's keys: before them all, at each one, just
/// after each one, and at the entry that follows them all.
fn fixture_bounds() -> Vec<Vec<u8>> {
    let around = (0..FIXTURE_ENTRIES).flat_map(|index| {
        let key = fixture_key(index);
        [key.to_vec(), [&key[..], &[0]].concat()]
    });
    [b"a".to_vec()]
        .into_iter()
        .chain(around)
        .chain([b"b".to_vec()])
        .collect()
}

/// The leaves of `view`'s tree in key order, each as its first key, its id and how many
/// cells it holds.
fn leaves_in_key_order(view: &TestPages) -> Vec<(Vec<u8>, PageId, u16)> {
    let mut leaves: Vec<_> = view
        .source
        .values()
        .filter(|page| page.page_type() == Some(PageType::Leaf))
        .map(|page| {
            (
                leaf_node::read_cell(page, 0).key.to_vec(),
                page.page_id(),
                page.num_cells(),
            )
        })
        .collect();
    leaves.sort_by(|left, right| left.0.cmp(&right.0));
    leaves
}

fn fixture() -> (TestPages, PageId, Rows) {
    let mut pages = FxHashMap::default();
    let mut alloc = PageAllocator::new(1);
    let txn = TxnId(1);
    let mut tree = BTree::new(&mut pages, &mut alloc, txn).unwrap();
    let mut expected = Vec::new();
    for index in 0..FIXTURE_ENTRIES {
        let key = fixture_key(index);
        if index % 13 == 0 {
            tree.insert(&mut pages, &mut alloc, txn, &key, ValueType::Tombstone, &[])
                .unwrap();
            continue;
        }
        let value = vec![index as u8; if matches!(index, 17 | 89) { 9_000 } else { 128 }];
        if value.len() > citadel_core::MAX_INLINE_VALUE_SIZE {
            let head = overflow::write_chain(
                &value,
                txn,
                || alloc.allocate_nonzero(),
                |id, page| {
                    pages.insert(id, page);
                },
            )
            .unwrap();
            let reference = OverflowRef {
                first_page: head,
                total_len: value.len() as u32,
            };
            tree.insert(
                &mut pages,
                &mut alloc,
                txn,
                &key,
                ValueType::Overflow,
                &reference.to_bytes(),
            )
            .unwrap();
        } else {
            tree.insert(&mut pages, &mut alloc, txn, &key, ValueType::Inline, &value)
                .unwrap();
        }
        expected.push((key.to_vec(), value));
    }
    // This value past every range of the tests would fail if materialized. Its reference
    // must not consume budget, increment telemetry, or enter the overflow loader.
    let outside = OverflowRef {
        first_page: PageId(999_999),
        total_len: 20_000,
    };
    tree.insert(
        &mut pages,
        &mut alloc,
        txn,
        b"b",
        ValueType::Overflow,
        &outside.to_bytes(),
    )
    .unwrap();
    (
        TestPages {
            source: pages
                .into_iter()
                .map(|(id, page)| (id, Arc::new(page)))
                .collect(),
            loaded: FxHashMap::default(),
            lookups: Cell::new(0),
            leaf_loads: Vec::new(),
            fail_on: None,
        },
        tree.root,
        expected,
    )
}

#[test]
fn point_batches_visit_only_hits_in_caller_order_and_charge_each_hit() {
    let (mut view, root, stored) = fixture();
    let keys = [
        fixture_key(221),
        fixture_key(89),
        fixture_key(3),
        fixture_key(3),
        fixture_key(17),
        fixture_key(0),
        fixture_key(299),
        fixture_key(318),
        fixture_key(2),
    ];
    // Two overflow hits, three tombstones, a miss and a repeated inline hit.
    let expected: Rows = keys
        .iter()
        .filter_map(|key| stored.iter().find(|(k, _)| k.as_slice() == key).cloned())
        .collect();
    assert_eq!(expected.len(), 5);
    let total = expected.iter().map(|(_, value)| value.len()).sum();
    let budget = ReadBudget::new(9_000, total);
    let mut seen = Vec::new();
    visit_keys(
        &mut view,
        root,
        keys.iter().map(<[u8; 3]>::as_slice),
        None,
        Some(&budget),
        |key, value| {
            seen.push((key.to_vec(), value.to_vec()));
            Ok(true)
        },
    )
    .unwrap();
    assert_eq!(seen, expected);
    assert_eq!(budget.remaining(), 0);
}

#[test]
fn a_point_batch_encodes_owned_keys_only_until_the_visitor_stops() {
    let (mut view, root, _) = fixture();
    let mut encoded = 0;
    let keys = [1, 17].into_iter().map(|i| {
        encoded += 1;
        fixture_key(i).to_vec()
    });
    let mut hits = 0;
    visit_keys(&mut view, root, keys, None, None, |key, _| {
        assert_eq!(key, fixture_key(1));
        hits += 1;
        Ok(false)
    })
    .unwrap();
    assert_eq!((encoded, hits), (1, 1));
}

#[test]
fn point_batches_load_each_leaf_once_for_consecutive_keys_in_either_direction() {
    for reverse in [false, true] {
        let (mut view, root, mut expected) = fixture();
        let mut keys: Vec<_> = (0..FIXTURE_ENTRIES).map(fixture_key).collect();
        let mut leaves: Vec<_> = leaves_in_key_order(&view)
            .into_iter()
            .filter(|(first, _, _)| first.as_slice() < b"b".as_slice())
            .map(|(_, id, _)| id)
            .collect();
        if reverse {
            keys.reverse();
            leaves.reverse();
            expected.reverse();
        }
        assert!(leaves.len() > 1);
        let mut actual = Vec::new();
        visit_keys(
            &mut view,
            root,
            keys.iter().map(<[u8; 3]>::as_slice),
            None,
            None,
            |key, value| {
                actual.push((key.to_vec(), value.to_vec()));
                Ok(true)
            },
        )
        .unwrap();
        assert_eq!(actual, expected);
        assert_eq!(view.leaf_loads, leaves);
    }
}

#[test]
fn point_batches_leave_later_values_unread_on_stop_error_cancellation_or_budget_failure() {
    for outcome in ["stop", "error", "cancel", "budget"] {
        let (mut view, root, _) = fixture();
        let token = CancelToken::new();
        let budget = ReadBudget::new(128, 128);
        let keys = [fixture_key(1), fixture_key(17)];
        let mut called = 0;
        let result = visit_keys(
            &mut view,
            root,
            keys.iter().map(<[u8; 3]>::as_slice),
            Some(&token),
            Some(&budget),
            |_, _| {
                called += 1;
                match outcome {
                    "stop" => Ok(false),
                    "error" => Err(Error::DatabaseCorrupted),
                    "cancel" => {
                        token.cancel();
                        Ok(true)
                    }
                    _ => Ok(true),
                }
            },
        );
        assert_eq!(called, 1);
        assert_eq!(budget.remaining(), 0);
        match outcome {
            "stop" => result.unwrap(),
            "error" => assert!(matches!(result, Err(Error::DatabaseCorrupted))),
            "cancel" => assert!(matches!(result, Err(Error::Interrupted))),
            _ => assert!(matches!(
                result,
                Err(Error::ReadBudgetExceeded { size: 9000, .. })
            )),
        }
    }
}

#[test]
fn a_point_batch_preserves_descent_and_page_failures() {
    let (mut view, root, _) = fixture();
    view.fail_on = Some(root);
    let read = |pages: &mut TestPages| {
        visit_keys(pages, root, [b"k".as_slice()], None, None, |_, _| {
            panic!("unreachable")
        })
    };
    assert!(matches!(read(&mut view), Err(Error::PageOutOfBounds(id)) if id == root));
    view.fail_on = None;
    let mut cycle = Page::new(root, PageType::Branch, TxnId(1));
    cycle.set_right_child(root);
    view.source.insert(root, Arc::new(cycle));
    assert!(matches!(read(&mut view), Err(Error::DatabaseCorrupted)));
}

#[test]
fn point_batches_follow_the_read_snapshot_and_the_writers_current_root() {
    let manager = crate::manager::tests::create_test_manager();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"t").unwrap();
    writer.table_insert(b"t", b"a", b"a").unwrap();
    writer.table_insert(b"t", b"b", b"b").unwrap();
    writer.commit().unwrap();
    let mut reader = manager.begin_read();
    let mut writer = manager.begin_write().unwrap();
    let snapshot = writer.begin_savepoint().unwrap();
    writer.table_delete(b"t", b"a").unwrap();
    writer.table_insert(b"t", b"c", b"c").unwrap();
    let keys: [&[u8]; 5] = [b"b", b"c", b"a", b"x", b"b"];
    let observe = |values: &mut Vec<u8>, value: &[u8]| {
        values.extend_from_slice(value);
        Ok(true)
    };
    let mut seen = Vec::new();
    writer
        .table_visit_keys(b"t", keys, |_, v| observe(&mut seen, v))
        .unwrap();
    assert_eq!(seen, b"bcb");
    writer.restore_snapshot(snapshot).unwrap();
    seen.clear();
    writer
        .table_visit_keys(b"t", keys, |_, v| observe(&mut seen, v))
        .unwrap();
    assert_eq!(seen, b"bab");
    writer.table_delete(b"t", b"b").unwrap();
    writer.commit().unwrap();
    seen.clear();
    reader
        .table_visit_keys(b"t", keys, |_, v| observe(&mut seen, v))
        .unwrap();
    assert_eq!(seen, b"bab");
    seen.clear();
    manager
        .begin_read()
        .view()
        .table_visit_keys(b"t", keys, |_, v| observe(&mut seen, v))
        .unwrap();
    assert_eq!(seen, b"a");
}

#[test]
fn range_leaf_handles_cover_seek_overflow_tombstones_end_and_exact_budget() {
    let (mut view, root, expected) = fixture();
    let start = [b'a', 0, 5];
    let expected: Rows = expected
        .into_iter()
        .filter(|(key, _)| key.as_slice() >= start.as_slice())
        .collect();
    let total = expected.iter().map(|(_, value)| value.len()).sum();
    let budget = ReadBudget::new(9_000, total);
    let mut scanned = 0;
    let mut rows = Vec::new();
    scan_from::<true, _, _>(
        &mut view,
        root,
        &start,
        Some(b"b"),
        None,
        Some(&budget),
        &mut scanned,
        |key, value| {
            rows.push((key.to_vec(), value.to_vec()));
            Ok(true)
        },
    )
    .unwrap();
    assert_eq!(rows, expected);
    assert_eq!(
        scanned, 295,
        "tombstones count; the entry at the end does not"
    );
    assert_eq!(budget.remaining(), 0);
    assert!(!view.loaded.contains_key(&PageId(999_999)));
    assert!(view.leaf_loads.len() > 1);
    assert_eq!(
        view.leaf_loads
            .iter()
            .copied()
            .collect::<FxHashSet<_>>()
            .len(),
        view.leaf_loads.len()
    );
    assert!(
        view.lookups.get() < 100,
        "page-map work must not repeat per row: {}",
        view.lookups.get()
    );
}

#[test]
fn range_stop_error_and_budget_failure_keep_reached_row_counts() {
    for outcome in ["stop", "callback error", "budget"] {
        let (mut view, root, _) = fixture();
        let budget = ReadBudget::new(128, if outcome == "budget" { 127 } else { 128 });
        let mut scanned = 0;
        let mut called = 0;
        let result = scan_from::<true, _, _>(
            &mut view,
            root,
            b"a",
            Some(b"b"),
            None,
            Some(&budget),
            &mut scanned,
            |_, _| {
                called += 1;
                if outcome == "callback error" {
                    Err(Error::TransactionFailed)
                } else {
                    Ok(false)
                }
            },
        );
        match outcome {
            "stop" => assert!(result.is_ok()),
            "callback error" => assert!(matches!(result, Err(Error::TransactionFailed))),
            "budget" => assert!(matches!(
                result,
                Err(Error::ReadBudgetExceeded {
                    size: 128,
                    remaining: 127,
                    ..
                })
            )),
            _ => unreachable!(),
        }
        assert_eq!(called, usize::from(outcome != "budget"));
        assert_eq!(
            scanned, 2,
            "the initial tombstone and first live row were reached"
        );
        assert_eq!(view.leaf_loads.len(), 1);
        assert_eq!(
            view.loaded
                .values()
                .filter(|page| page.page_type() == Some(PageType::Leaf))
                .count(),
            1
        );
    }
}

#[test]
fn range_next_leaf_load_error_preserves_the_completed_prefix() {
    let (mut view, root, _) = fixture();
    let leaves = leaves_in_key_order(&view);
    let failed = leaves[1].1;
    view.fail_on = Some(failed);
    let mut scanned = 0;
    let result = scan_from::<true, _, _>(
        &mut view,
        root,
        b"a",
        Some(b"b"),
        None,
        None,
        &mut scanned,
        |_, _| Ok(true),
    );
    assert!(matches!(result, Err(Error::PageOutOfBounds(id)) if id == failed));
    assert_eq!(scanned, u64::from(leaves[0].2));
    assert_eq!(view.leaf_loads, [leaves[0].1]);
}

#[test]
fn backward_range_covers_seek_overflow_tombstones_floor_and_exact_budget() {
    let (mut view, root, expected) = fixture();
    // The entry just under the floor holds an overflow value, which must not be read.
    let floor = [b'a', 0, 18];
    let end = [b'a', 0, 200];
    let expected: Rows = expected
        .into_iter()
        .rev()
        .filter(|(key, _)| (floor.as_slice()..end.as_slice()).contains(&key.as_slice()))
        .collect();
    let total = expected.iter().map(|(_, value)| value.len()).sum();
    let budget = ReadBudget::new(9_000, total);
    let mut scanned = 0;
    let mut rows = Vec::new();
    scan_back_from(
        &mut view,
        root,
        &floor,
        Some(&end),
        None,
        Some(&budget),
        &mut scanned,
        |key, value| {
            rows.push((key.to_vec(), value.to_vec()));
            Ok(true)
        },
    )
    .unwrap();
    assert_eq!(rows, expected);
    assert_eq!(
        scanned, 182,
        "tombstones count; the entry under the floor does not"
    );
    assert_eq!(budget.remaining(), 0);
    assert!(!view.loaded.contains_key(&PageId(999_999)));
    assert!(view.leaf_loads.len() > 1);
    assert_eq!(
        view.leaf_loads
            .iter()
            .copied()
            .collect::<FxHashSet<_>>()
            .len(),
        view.leaf_loads.len()
    );
    assert!(
        view.lookups.get() < 100,
        "page-map work must not repeat per row: {}",
        view.lookups.get()
    );
}

#[test]
fn backward_stop_error_and_budget_failure_keep_reached_row_counts() {
    for outcome in ["stop", "callback error", "budget"] {
        let (mut view, root, _) = fixture();
        let budget = ReadBudget::new(128, if outcome == "budget" { 127 } else { 128 });
        let mut scanned = 0;
        let mut called = 0;
        let result = scan_back_from(
            &mut view,
            root,
            b"a",
            Some(&[b'a', 1, 5]),
            None,
            Some(&budget),
            &mut scanned,
            |_, _| {
                called += 1;
                if outcome == "callback error" {
                    Err(Error::TransactionFailed)
                } else {
                    Ok(false)
                }
            },
        );
        match outcome {
            "stop" => assert!(result.is_ok()),
            "callback error" => assert!(matches!(result, Err(Error::TransactionFailed))),
            "budget" => assert!(matches!(
                result,
                Err(Error::ReadBudgetExceeded {
                    size: 128,
                    remaining: 127,
                    ..
                })
            )),
            _ => unreachable!(),
        }
        assert_eq!(called, usize::from(outcome != "budget"));
        assert_eq!(
            scanned, 2,
            "the tombstone before the end and the live row before it were reached"
        );
    }
}

#[test]
fn backward_previous_leaf_load_error_preserves_the_completed_part() {
    let (mut view, root, _) = fixture();
    let leaves = leaves_in_key_order(&view);
    let (_, last, cells) = leaves[leaves.len() - 1].clone();
    let failed = leaves[leaves.len() - 2].1;
    view.fail_on = Some(failed);
    let mut scanned = 0;
    let result = scan_back_from(
        &mut view,
        root,
        b"a",
        Some(b"b"),
        None,
        None,
        &mut scanned,
        |_, _| Ok(true),
    );
    assert!(matches!(result, Err(Error::PageOutOfBounds(id)) if id == failed));
    assert_eq!(
        scanned,
        u64::from(cells) - 1,
        "every cell of the last leaf but the one at the end"
    );
    assert_eq!(view.leaf_loads, [last]);
}

#[test]
fn backward_entry_points_read_a_table_down_from_its_end_or_from_a_key() {
    let manager = crate::manager::tests::create_test_manager();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"range").unwrap();
    for key in [b"aa", b"ab", b"ac"] {
        writer.table_insert(b"range", key, b"v").unwrap();
    }
    writer.commit().unwrap();
    /// A floor and an end, and the keys between them from the last one down, joined.
    type Range = (&'static [u8], Option<&'static [u8]>, &'static [u8]);
    let ranges: [Range; 5] = [
        (b"", None, b"acabaa"),
        (b"", Some(b"ac"), b"abaa"),
        (b"ab", None, b"acab"),
        (b"ab", Some(b"ab"), b""),
        (b"", Some(b"a"), b""),
    ];
    for (floor, end, expected) in ranges {
        for mode in ["read", "view", "write"] {
            let mut keys = Vec::new();
            let visit = |key: &[u8], _: &[u8]| {
                keys.extend_from_slice(key);
                Ok(true)
            };
            match mode {
                "read" => {
                    let mut reader = manager.begin_read();
                    reader.table_scan_back_from(b"range", floor, end, visit)
                }
                "view" => {
                    let mut reader = manager.begin_read();
                    let mut view = reader.view();
                    view.table_scan_back_from(b"range", floor, end, visit)
                }
                _ => {
                    let mut writer = manager.begin_write().unwrap();
                    writer.table_scan_back_from(b"range", floor, end, visit)
                }
            }
            .unwrap();
            assert_eq!(keys, expected, "{mode}, {floor:?}..{end:?}");
        }
    }
}

#[test]
fn range_entry_points_preserve_row_and_leaf_cancellation_cadence() {
    let manager = crate::manager::tests::create_test_manager();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"range").unwrap();
    for key in [b"aa", b"ab", b"ac"] {
        writer.table_insert(b"range", key, b"v").unwrap();
    }
    writer.commit().unwrap();
    for mode in [
        "read",
        "read fast",
        "write",
        "read prefix",
        "write prefix",
        "read range",
        "write range",
    ] {
        for keep_scanning in [false, true] {
            let token = CancelToken::new();
            let mut called = 0;
            let before = manager.rows_scanned();
            let mut visit = |_: &[u8], _: &[u8]| {
                called += 1;
                token.cancel();
                Ok(keep_scanning)
            };
            let result = if mode.starts_with("write") {
                let mut writer = manager.begin_write().unwrap();
                writer.set_cancel(Some(token.clone()));
                let result = match mode {
                    "write prefix" => writer.table_scan_prefix(b"range", b"a", &mut visit),
                    "write range" => writer.table_scan_range(b"range", b"", Some(b"b"), &mut visit),
                    _ => writer.table_scan_from(b"range", b"", &mut visit),
                };
                assert!(
                    !writer.is_poisoned(),
                    "read-only cancellation must not poison"
                );
                result
            } else {
                let mut reader = manager.begin_read();
                reader.set_cancel(Some(token.clone()));
                match mode {
                    "read fast" => reader.table_scan_from_fast(b"range", b"", &mut visit),
                    "read prefix" => reader.table_scan_prefix(b"range", b"a", &mut visit),
                    "read range" => reader.table_scan_range(b"range", b"", Some(b"b"), &mut visit),
                    _ => reader.table_scan_from(b"range", b"", &mut visit),
                }
            };
            let finishes_leaf = mode == "read fast" && keep_scanning;
            let expected = if finishes_leaf { 3 } else { 1 };
            assert_eq!(called, expected, "{mode}");
            assert_eq!(manager.rows_scanned() - before, expected as u64, "{mode}");
            if finishes_leaf {
                assert!(
                    result.is_ok(),
                    "the fast scan checks only before another leaf"
                );
            } else if keep_scanning {
                assert!(matches!(result, Err(Error::Interrupted)), "{mode}");
            } else {
                assert!(
                    result.is_ok(),
                    "callback stop ends the scan before a next-row check"
                );
            }
        }
    }
}

#[test]
fn a_range_read_either_way_takes_its_start_and_stops_short_of_its_end() {
    let (mut view, root, live) = fixture();
    let keys: Vec<_> = (0..FIXTURE_ENTRIES).map(fixture_key).collect();
    let bounds = fixture_bounds();
    // Seven bounds spread over the tree, at keys and between them: each as a start against
    // every end, and as an end against every start.
    let spread = || bounds.iter().step_by(97);
    let ranges = spread()
        .flat_map(|start| bounds.iter().map(move |end| (start, end)))
        .chain(spread().flat_map(|end| bounds.iter().map(move |start| (start, end))));
    for (start, end) in ranges {
        let range = start.as_slice()..end.as_slice();
        let held: Rows = live
            .iter()
            .filter(|(key, _)| range.contains(&key.as_slice()))
            .cloned()
            .collect();
        let entries = keys
            .iter()
            .filter(|key| range.contains(&key.as_slice()))
            .count();
        let total = held.iter().map(|(_, value)| value.len()).sum();
        for order in ["forward", "backward"] {
            let budget = ReadBudget::new(9_000, total);
            let mut scanned = 0;
            let mut rows = Vec::new();
            let visit = |key: &[u8], value: &[u8]| {
                rows.push((key.to_vec(), value.to_vec()));
                Ok(true)
            };
            if order == "forward" {
                scan_from::<true, _, _>(
                    &mut view,
                    root,
                    range.start,
                    Some(range.end),
                    None,
                    Some(&budget),
                    &mut scanned,
                    visit,
                )
                .unwrap();
            } else {
                scan_back_from(
                    &mut view,
                    root,
                    range.start,
                    Some(range.end),
                    None,
                    Some(&budget),
                    &mut scanned,
                    visit,
                )
                .unwrap();
                rows.reverse();
            }
            assert!(rows == held, "{order}, {range:?}");
            assert_eq!(scanned, entries as u64, "{order}, {range:?}");
            assert_eq!(budget.remaining(), 0, "{order}, {range:?}");
        }
    }
    assert!(!view.loaded.contains_key(&PageId(999_999)));
}

#[test]
fn a_range_bounded_inside_a_leaf_loads_no_leaf_beyond_its_bound() {
    for order in ["forward", "backward"] {
        let (mut view, root, _) = fixture();
        let leaves = leaves_in_key_order(&view);
        let mut scanned = 0;
        let visit = |_: &[u8], _: &[u8]| Ok(true);
        // The bound lies just after the first key of the leaf the scan starts in: the first
        // leaf forward, and backward the second, from its last entry.
        let leaf = if order == "forward" {
            let (first_key, first, _) = &leaves[0];
            let end = [first_key.as_slice(), &[0]].concat();
            scan_from::<true, _, _>(
                &mut view,
                root,
                b"a",
                Some(&end),
                None,
                None,
                &mut scanned,
                visit,
            )
            .unwrap();
            *first
        } else {
            let (first_key, second, _) = &leaves[1];
            let floor = [first_key.as_slice(), &[0]].concat();
            scan_back_from(
                &mut view,
                root,
                &floor,
                Some(leaves[2].0.as_slice()),
                None,
                None,
                &mut scanned,
                visit,
            )
            .unwrap();
            *second
        };
        assert_eq!(view.leaf_loads, [leaf], "{order}");
    }
}

#[test]
fn range_entry_points_read_a_table_from_a_key_to_just_before_an_end() {
    let manager = crate::manager::tests::create_test_manager();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"range").unwrap();
    for key in [b"aa", b"ab", b"ac"] {
        writer.table_insert(b"range", key, b"v").unwrap();
    }
    writer.commit().unwrap();
    /// A start and an end, and the keys between them, joined.
    type Range = (&'static [u8], Option<&'static [u8]>, &'static [u8]);
    let ranges: [Range; 6] = [
        (b"", None, b"aaabac"),
        (b"", Some(b"ac"), b"aaab"),
        (b"ab", None, b"abac"),
        (b"ab", Some(b"ac"), b"ab"),
        (b"ab", Some(b"ab"), b""),
        (b"ac", Some(b"ab"), b""),
    ];
    for (start, end, expected) in ranges {
        for mode in ["read", "view", "write"] {
            let mut keys = Vec::new();
            let visit = |key: &[u8], _: &[u8]| {
                keys.extend_from_slice(key);
                Ok(true)
            };
            let before = manager.rows_scanned();
            match mode {
                "read" => {
                    let mut reader = manager.begin_read();
                    reader.table_scan_range(b"range", start, end, visit)
                }
                "view" => {
                    let mut reader = manager.begin_read();
                    let mut view = reader.view();
                    view.table_scan_range(b"range", start, end, visit)
                }
                _ => {
                    let mut writer = manager.begin_write().unwrap();
                    writer.table_scan_range(b"range", start, end, visit)
                }
            }
            .unwrap();
            assert_eq!(keys, expected, "{mode}, {start:?}..{end:?}");
            assert_eq!(
                manager.rows_scanned() - before,
                expected.len() as u64 / 2,
                "{mode}, {start:?}..{end:?}: the entry at the end is not counted"
            );
        }
    }
}
