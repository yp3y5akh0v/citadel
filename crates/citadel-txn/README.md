# citadeldb-txn

Snapshot isolation, shadow paging and deferred page reclamation for
[Citadel](https://crates.io/crates/citadeldb).

## Snapshots

`WriteTxn::read_snapshot()` captures pending data and catalog changes in a
`StatementReadTxn`. The snapshot remains stable through later writes, savepoint
restores, commit, or abort, and can outlive the writer.

`ReadTxn::view()` and `StatementReadTxn::view()` expose the data-only `ReadView`
API. `ReadView::cache_generation()` returns `Some` for committed snapshots and
`None` for pending snapshots. Pending views must not read or populate shared
caches keyed by a committed generation.

## Bounded reads and updates

- `table_visit_keys` visits hits in input order, including repeated keys.
  It skips missing keys and charges each hit as a point read. Return
  `false` from the visitor to stop immediately.
- `WriteTxn::table_update_key_range` starts at the supplied key and stops
  before its optional exclusive upper bound. It neither materializes nor
  charges values at or beyond that bound. A callback returns `Some(true)`
  for a modified value, `Some(false)` for an unchanged value and `None` to
  stop.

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
