# citadeldb-buffer

Buffer pool, SIEVE eviction and copy-on-write B+ tree operations for
[`citadeldb`](https://crates.io/crates/citadeldb). The pool handles encryption and decryption between
in-memory pages and disk.

## Allocation and cursors

`PageAllocator::allocate` and `allocate_nonzero` return `Result<PageId>`.
`BTree::new`, `btree::cow_page` and `btree::propagate_cow_up` propagate
allocation failures, including `Error::PageIdExhausted`.

`Cursor::current_ref_lazy` returns `Result<Option<LeafCell>>`. An invalid
cursor yields `Ok(None)`. A page load failure yields `Err` and must
propagate to the caller.

## Sorted writes

Use `btree::SortedWriter` to reuse a leaf across adjacent writes in key
order. Pass a loader to `SortedWriter::new` that loads the search path into
the page map and returns `Result<(LeafPath, PageId)>`. If you already walked
the tree for the first key, pass that path and leaf ID to `starting_at`.

- `insert` returns `Ok(true)` for a new key. For an existing key it returns
  `Ok(false)` and leaves the value unchanged.
- `put` replaces or inserts a value. `delete` removes a key. Both return
  `Ok(Some(old))` if a value existed or `Ok(None)` if the key was absent.
- The returned `OldValue` has an `overflow` field. When present, it identifies
  the first page of a chain the caller must account for when reclaiming pages.

For transaction-level writes, use
[`WriteTxn::table_write_sorted`](https://github.com/yp3y5akh0v/citadel/tree/HEAD/crates/citadel-txn#sorted-writes).

## License

Apache-2.0
