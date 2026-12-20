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

## License

Apache-2.0
