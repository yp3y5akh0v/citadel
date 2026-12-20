# citadeldb-page

B+ tree page layout, serialization and checksums for [`citadeldb`](https://crates.io/crates/citadeldb).
Branch pages point to children. Leaf pages store entries. Large values
continue on overflow pages.

## Overflow allocation

`overflow::write_chain` and `write_chain_with_cancel` return `Result<PageId>`.
Their allocation callbacks must also return `Result<PageId>`. Propagate
allocation errors, including `Error::PageIdExhausted`, to the transaction
owner.

## License

Apache-2.0
