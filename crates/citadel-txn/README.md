# citadeldb-txn

Snapshot isolation, shadow paging and deferred page reclamation for
[Citadel](https://crates.io/crates/citadeldb).

## Snapshots

`WriteTxn::read_snapshot()` returns `Result<StatementReadTxn>`. The snapshot
captures pending data and catalog changes. It remains stable through later
writes, savepoint restores, commit or abort and can outlive the writer.

`ReadTxn::view()` and `StatementReadTxn::view()` expose the data-only `ReadView`
API. `ReadView::cache_generation()` returns `Some` for committed snapshots and
`None` for pending snapshots. Pending views must not read or populate shared
caches keyed by a committed generation.

## Comparing committed snapshots

Call `newer.table_changes_since(&mut older, table, visit)` on two `ReadTxn`
snapshots. The visitor receives one `ChangedRow` per difference in key
order. Each row borrows its key and any old and new value bytes. Return
`Ok(true)` to continue or `Ok(false)` to stop.

| Change | `old` | `new` |
| --- | --- | --- |
| Insert | `None` | New bytes |
| Update | Previous bytes | New bytes |
| Delete | Previous bytes | `None` |

A table present in only one snapshot contributes all its rows. If neither
contains the table, the comparison fails with `Error::TableNotFound`. Snapshots
from the same database can skip shared subtrees. Comparing two databases
requires reading both tables.

To wait for a commit, pass the snapshot’s `commit_generation()` and a timeout
to `TxnManager::wait_for_commit`. The returned generation can be unchanged
after a timeout. If it differs, open a new snapshot to compare the rows.
Intermediate commits can cancel each other out. Drop old snapshots promptly
to allow page reclamation.

## Bounded reads and updates

- `table_visit_keys` visits hits in input order, including repeated keys.
  It skips missing keys and charges each hit as a point read. Return
  `Ok(true)` from the visitor to continue or `Ok(false)` to stop.
- `WriteTxn::table_update_key_range` starts at the supplied key and stops
  before its optional exclusive upper bound. It neither materializes nor
  charges values at or beyond that bound. Return `Ok(Some(true))` from the
  callback after modifying a value, `Ok(Some(false))` to leave it unchanged
  or `Ok(None)` to stop.

## Sorted writes

`WriteTxn::table_write_sorted` takes a table name and a slice of
`(key, BatchWrite)` pairs in ascending byte order. Equal keys are allowed.
For example, place `Delete` before `Insert(value)` to reuse a key.
`Put(value)` inserts or replaces a value. An out-of-order batch fails
before the first write.

A complete batch returns `Ok(None)`. If an `Insert` encounters an existing
key, the method returns `Ok(Some(index))` with its zero-based position.
Earlier writes remain pending. The conflicting insert and later writes
are skipped.

For an all-or-nothing batch within a larger transaction, call
`begin_savepoint()` first. On a conflict or error, `restore_snapshot` rolls
back to that savepoint and discards later ones. On success, `release_savepoint`
keeps the writes and discards the savepoint and any nested ones. An earlier
savepoint can still undo the writes.

## Commit and recovery

If a commit's final sync fails in `SyncMode::Full`, its durability is uncertain.
Further write transactions return `Error::ReopenRequired` until the database is
reopened and recovery selects a valid commit. Transaction ID exhaustion
returns `Error::TxnIdExhausted`. IDs are never reused.

## Parallel encryption

The optional `parallel` feature enables parallel page encryption for commits
with at least 128 dirty pages when the current Rayon pool has multiple workers.
Smaller commits and single-worker pools encrypt on the caller thread. Parallel
batches contain up to 256 pages (about 2 MiB). Serial batches use at most 64 pages.
The page format, authentication, and commit protocol are unchanged.
Parallel encryption can reduce large-commit latency at the cost of additional
worker CPU. Rayon's current pool, or `RAYON_NUM_THREADS` for its default pool,
controls the worker count. The feature is disabled by default.

## License

Apache-2.0
