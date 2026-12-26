use std::collections::BTreeMap;

use citadel_core::MAX_INLINE_VALUE_SIZE;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use super::*;
use crate::manager::tests::create_test_manager;

type Model = BTreeMap<Vec<u8>, Vec<u8>>;
type Write = (Vec<u8>, BatchWrite<Vec<u8>>);

/// A value, one in ten too long for its leaf.
fn value(rng: &mut StdRng) -> Vec<u8> {
    let length = match rng.gen_range(0..10) {
        0 => MAX_INLINE_VALUE_SIZE + rng.gen_range(0..9_000),
        _ => rng.gen_range(0..80),
    };
    vec![rng.gen(); length]
}

/// A batch of writes to keys that the table holds or not. A few of its inserts name a key that
/// is there.
fn batch(rng: &mut StdRng, held: &Model) -> Vec<Write> {
    let mut keys: Vec<Vec<u8>> = (0..500)
        .map(|_| rng.gen_range(0..3_000_u32).to_be_bytes().to_vec())
        .collect();
    keys.sort();
    keys.dedup();
    let mut writes = Vec::new();
    for key in keys {
        let free = !held.contains_key(&key) || rng.gen_ratio(1, 300);
        match rng.gen_range(0..5) {
            0 | 1 => writes.push((key, BatchWrite::Delete)),
            2 => writes.push((key, BatchWrite::Put(value(rng)))),
            3 if free => writes.push((key, BatchWrite::Insert(value(rng)))),
            _ => {
                writes.push((key.clone(), BatchWrite::Delete));
                writes.push((key, BatchWrite::Insert(value(rng))));
            }
        }
    }
    writes
}

/// Makes the writes of a batch, up to an insert whose key is there.
fn make(model: &mut Model, writes: &[Write]) -> Option<usize> {
    for (at, (key, write)) in writes.iter().enumerate() {
        let value = match write {
            BatchWrite::Delete => {
                model.remove(key);
                continue;
            }
            BatchWrite::Insert(_) if model.contains_key(key) => return Some(at),
            BatchWrite::Insert(value) | BatchWrite::Put(value) => value,
        };
        model.insert(key.clone(), value.clone());
    }
    None
}

fn stored(manager: &TxnManager) -> Model {
    let mut rows = Model::new();
    manager
        .begin_read()
        .table_for_each(b"t", |key, value| {
            rows.insert(key.to_vec(), value.to_vec());
            Ok(())
        })
        .unwrap();
    rows
}

#[test]
fn batches_leave_what_their_writes_leave_one_by_one_and_no_lost_page() {
    let mut ended_early = 0;
    for seed in 0..5 {
        let mut rng = StdRng::seed_from_u64(seed);
        let manager = create_test_manager();
        let mut setup = manager.begin_write().unwrap();
        setup.create_table(b"t").unwrap();
        setup.commit().unwrap();
        let mut model = Model::new();
        for round in 0..6 {
            let shape = format!("seed {seed}, round {round}");
            let mut writer = manager.begin_write().unwrap();
            for _ in 0..3 {
                let writes = batch(&mut rng, &model);
                let taken = writer.table_write_sorted(b"t", &writes).unwrap();
                assert_eq!(taken, make(&mut model, &writes), "{shape}");
                ended_early += usize::from(taken.is_some());
            }
            if round % 3 == 2 {
                writer.abort();
                model = stored(&manager);
            } else {
                writer.commit().unwrap();
            }
            assert_eq!(stored(&manager), model, "{shape}");
            let mut reader = manager.begin_read();
            let entries = reader.table_entry_count(b"t").unwrap();
            assert_eq!(entries, model.len() as u64, "{shape}");
        }
        let report = manager.integrity_check().unwrap();
        assert!(report.is_ok(), "seed {seed}: {:?}", report.errors);
    }
    assert!((5..50).contains(&ended_early), "{ended_early} of 90");
}

/// A single write keeps the last leaf at hand for the next one. A batch puts leaves behind it.
#[test]
fn single_writes_and_batches_take_turns_at_the_end_of_a_table() {
    let manager = create_test_manager();
    let keys: Vec<[u8; 4]> = (0..3_000_u32).map(u32::to_be_bytes).collect();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"t").unwrap();
    for (turn, keys) in keys.chunks(150).enumerate() {
        if turn % 2 == 0 {
            for key in keys {
                writer.table_insert(b"t", key, &[7; 60]).unwrap();
            }
        } else {
            let puts: Vec<_> = keys.iter().map(|k| (k, BatchWrite::Put([7; 60]))).collect();
            writer.table_write_sorted(b"t", &puts).unwrap();
        }
    }
    writer.commit().unwrap();
    let mut read = Vec::new();
    manager
        .begin_read()
        .table_for_each(b"t", |key, _| {
            read.push(key.to_vec());
            Ok(())
        })
        .unwrap();
    assert!(read.iter().eq(&keys));
}

#[test]
fn a_batch_that_changes_nothing_leaves_no_mark() {
    let manager = create_test_manager();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"t").unwrap();
    writer.table_insert(b"t", b"held", b"1").unwrap();
    let marker = writer.mutation_marker();
    let nothing: [Write; 0] = [];
    let absent = [(b"absent", BatchWrite::<&[u8]>::Delete)];
    let taken = [
        (&b"gone"[..], BatchWrite::Delete),
        (b"held", BatchWrite::Insert(&b"2"[..])),
        (b"later", BatchWrite::Put(b"3")),
    ];
    assert_eq!(writer.table_write_sorted(b"none", &nothing).unwrap(), None);
    assert_eq!(writer.table_write_sorted(b"t", &absent).unwrap(), None);
    assert_eq!(writer.table_write_sorted(b"t", &taken).unwrap(), Some(1));
    assert!(!writer.mutated_since(marker));
    for write in [
        BatchWrite::Put(b"2"),
        BatchWrite::Delete,
        BatchWrite::Insert(b"3"),
    ] {
        let marker = writer.mutation_marker();
        let writes = [(b"held", write)];
        assert_eq!(writer.table_write_sorted(b"t", &writes).unwrap(), None);
        assert!(writer.mutated_since(marker), "{write:?}");
    }
    writer.commit().unwrap();
    let rows = Model::from([(b"held".to_vec(), b"3".to_vec())]);
    assert_eq!(stored(&manager), rows);
}

#[test]
fn batches_over_the_same_rows_use_the_same_pages_again() {
    let manager = create_test_manager();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"t").unwrap();
    writer.commit().unwrap();
    let mut pages = Vec::new();
    for round in 0..40_u8 {
        let long = vec![round; 3 * MAX_INLINE_VALUE_SIZE];
        let mut writer = manager.begin_write().unwrap();
        let replaced = [
            (b"a", BatchWrite::Put(&long)),
            (b"b", BatchWrite::Delete),
            (b"b", BatchWrite::Insert(&long)),
        ];
        assert_eq!(writer.table_write_sorted(b"t", &replaced).unwrap(), None);
        let refused = [
            (b"a", BatchWrite::Insert(&long)),
            (b"c", BatchWrite::Put(&long)),
        ];
        assert_eq!(writer.table_write_sorted(b"t", &refused).unwrap(), Some(0));
        writer.commit().unwrap();
        pages.push(manager.current_slot().high_water_mark);
    }
    assert_eq!(pages[10], pages[39], "{pages:?}");
}

#[test]
fn decreasing_keys_are_rejected_before_sorted_writes() {
    let manager = create_test_manager();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"t").unwrap();
    let large = vec![b'v'; MAX_INLINE_VALUE_SIZE + 1];
    let writes = [
        (b"z", BatchWrite::Put(large.as_slice())),
        (b"a", BatchWrite::Put(b"last")),
    ];
    let before = writer.alloc.allocated_this_txn().len();
    let result = writer.table_write_sorted(b"t", &writes);
    assert!(matches!(result, Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::InvalidInput));
    assert_eq!(writer.alloc.allocated_this_txn().len(), before);
    assert_eq!(writer.table_entry_count(b"t").unwrap(), 0);
    assert_eq!(writer.table_write_sorted(b"t", &writes[..1]).unwrap(), None);
    writer.commit().unwrap();
}

#[test]
fn decreasing_keys_are_rejected_before_sorted_updates() {
    let manager = create_test_manager();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"t").unwrap();
    writer.table_insert(b"t", b"a", b"first").unwrap();
    writer.table_insert(b"t", b"z", b"last").unwrap();

    let updates: &[(&[u8], &[u8])] = &[(b"z", b"1"), (b"a", b"2")];
    let result = writer.table_update_sorted(b"t", updates);
    assert!(matches!(result, Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::InvalidInput));
    assert_eq!(writer.table_get(b"t", b"z").unwrap().unwrap(), b"last");
    assert_eq!(writer.table_get(b"t", b"a").unwrap().unwrap(), b"first");
    assert_eq!(writer.table_update_sorted(b"t", &updates[..1]).unwrap(), 1);
    writer.commit().unwrap();
}

#[test]
fn an_invalid_key_after_an_overflow_value_never_stages_a_chain() {
    let manager = create_test_manager();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"t").unwrap();
    let large = vec![b'v'; MAX_INLINE_VALUE_SIZE + 1];
    let invalid = vec![b'z'; MAX_KEY_SIZE + 1];
    let batch: &[(&[u8], BatchWrite<&[u8]>)] = &[
        (b"a", BatchWrite::Put(&large)),
        (&invalid, BatchWrite::Delete),
    ];
    let before = writer.alloc.allocated_this_txn().len();
    assert!(matches!(
        writer.table_write_sorted(b"t", batch),
        Err(Error::KeyTooLarge { .. })
    ));
    assert_eq!(writer.alloc.allocated_this_txn().len(), before);
    assert!(!writer.is_poisoned());
    assert_eq!(writer.table_write_sorted(b"t", &batch[..1]).unwrap(), None);
    writer.commit().unwrap();
    assert_eq!(stored(&manager)[b"a".as_slice()], large);
}

#[test]
fn a_batch_refused_at_the_door_leaves_the_writer_usable() {
    let manager = create_test_manager();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"t").unwrap();
    let long = vec![b'k'; MAX_KEY_SIZE + 1];
    let good = [(&b"a"[..], BatchWrite::Put(b"1"))];
    let with_long_key = [good[0], (&long, BatchWrite::Put(b"2"))];
    for refused in [
        writer.table_write_sorted(b"none", &good).err(),
        writer.table_write_sorted(b"t", &with_long_key).err(),
    ] {
        assert!(matches!(
            refused,
            Some(Error::TableNotFound(_) | Error::KeyTooLarge { .. })
        ));
    }
    let token = CancelToken::new();
    token.cancel();
    writer.set_cancel(Some(token));
    assert!(matches!(
        writer.table_write_sorted(b"t", &good),
        Err(Error::Interrupted)
    ));
    writer.set_cancel(None);
    assert!(!writer.is_poisoned());
    assert_eq!(writer.table_write_sorted(b"t", &good).unwrap(), None);
    writer.commit().unwrap();
    let rows = Model::from([(b"a".to_vec(), b"1".to_vec())]);
    assert_eq!(stored(&manager), rows);
}

#[test]
fn a_batch_that_fails_on_the_way_cannot_be_committed() {
    let manager = create_test_manager();
    let keys: Vec<[u8; 4]> = (0..2_000_u32).map(u32::to_be_bytes).collect();
    let mut writer = manager.begin_write().unwrap();
    writer.create_table(b"t").unwrap();
    let puts: Vec<_> = keys.iter().map(|k| (k, BatchWrite::Put([7; 60]))).collect();
    writer.table_write_sorted(b"t", &puts).unwrap();
    writer.commit().unwrap();

    let mut writer = manager.begin_write().unwrap();
    writer.alloc = PageAllocator::new(u32::MAX - 6);
    let deletes: Vec<_> = keys
        .iter()
        .map(|k| (k, BatchWrite::<&[u8]>::Delete))
        .collect();
    assert!(matches!(
        writer.table_write_sorted(b"t", &deletes),
        Err(Error::PageIdExhausted)
    ));
    assert!(writer.is_poisoned());
    assert!(matches!(writer.commit(), Err(Error::TransactionFailed)));
    assert_eq!(stored(&manager).len(), 2_000);
}
