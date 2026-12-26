use std::sync::Arc;

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use super::*;

#[test]
fn going_back_brings_back_what_was_there_when_the_mark_was_set() {
    let mut went_back = 0;
    for seed in 0..200 {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut map = UndoMap::default();
        // What the map held when each mark that is set was set.
        let mut held: Vec<FxHashMap<u8, u32>> = Vec::new();
        for step in 0..300 {
            let key = rng.gen_range(0..12);
            match rng.gen_range(0..12) {
                0..=2 => map.insert(key, step),
                3..=5 => {
                    if let Some(value) = map.get_mut(&key) {
                        *value = step;
                    }
                }
                6 | 7 => assert_eq!(map.get(&key).copied(), map.remove(&key)),
                8 | 9 => {
                    map.mark();
                    held.push(map.deref().clone());
                }
                _ if held.is_empty() => {}
                10 => {
                    let mark = rng.gen_range(0..held.len());
                    map.go_back(mark);
                    held.truncate(mark + 1);
                    assert_eq!(*map, held[mark], "seed {seed}, step {step}");
                    went_back += 1;
                }
                _ => {
                    let mark = rng.gen_range(0..held.len());
                    let now = map.deref().clone();
                    map.forget(mark);
                    held.truncate(mark);
                    assert_eq!(*map, now, "seed {seed}, step {step}");
                }
            }
        }
    }
    assert!(went_back > 1_000, "went back {went_back} times");
}

#[test]
fn a_loaded_entry_is_no_change() {
    let mut map = UndoMap::<u8, u32>::default();
    map.mark();
    assert_eq!(map.get_or_try_load(1, || Err("missing")), Err("missing"));
    assert!(map.is_empty());
    assert_eq!(map.get_or_try_load(1, || Ok::<_, ()>(10)), Ok(&10));
    assert_eq!(map.get_or_try_load(1, || Err(())), Ok(&10));

    *map.get_mut(&1).unwrap() = 11;
    map.go_back(0);
    assert_eq!(map[&1], 10);
}

/// A value behind an `Arc` is copied for the first change after a mark and for no other one.
#[test]
fn a_mark_keeps_one_version_of_a_value() {
    let mut map = UndoMap::default();
    map.insert(1, Arc::new([0; 64]));
    let change = |map: &mut UndoMap<u8, Arc<[u8; 64]>>| {
        let value = Arc::make_mut(map.get_mut(&1).unwrap());
        value[0] += 1;
        value.as_ptr()
    };
    let alone = change(&mut map);
    assert_eq!(change(&mut map), alone);
    for _ in 0..2 {
        map.mark();
        let copied = change(&mut map);
        assert_ne!(copied, alone);
        assert_eq!(change(&mut map), copied);
    }
    // The version between both marks goes, the one before the first stays.
    map.forget(1);
    map.go_back(0);
    assert_eq!(map[&1].as_ptr(), alone);
    map.forget(0);
    assert_eq!(change(&mut map), alone);
}

#[test]
fn clearing_forgets_the_marks_too() {
    let mut map = UndoMap::default();
    map.insert(1, 1);
    map.mark();
    map.insert(2, 2);
    map.clear();
    assert!(map.is_empty());
    map.insert(3, 3);
    map.mark();
    map.insert(4, 4);
    map.go_back(0);
    assert_eq!(*map, FxHashMap::from_iter([(3, 3)]));
}

#[test]
fn nested_savepoints_preserve_the_first_change_when_released_together() {
    let mut rows = UndoMap::default();
    rows.insert(1, "original");
    rows.mark();
    rows.mark();
    rows.mark();
    rows.insert(1, "first");
    rows.insert(2, "added");
    rows.mark();
    rows.remove(&1);
    rows.insert(2, "second");
    rows.forget(1);
    assert_eq!(rows.get(&1), None);
    assert_eq!(rows.get(&2), Some(&"second"));
    rows.go_back(0);
    assert_eq!(rows.get(&1), Some(&"original"));
    assert_eq!(rows.get(&2), None);
    rows.insert(2, "again");
    rows.go_back(0);
    assert_eq!(rows.get(&2), None);
}
