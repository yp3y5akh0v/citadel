# citadeldb-io

Page I/O, file locking and storage backends for [`citadeldb`](https://crates.io/crates/citadeldb).

## Page access

`traits::PageIO` takes byte offsets. `read_page` and `write_page` operate on
8,208-byte pages. Use `read_at` and `write_at` for arbitrary byte ranges and
`fsync` to flush pending writes.

| Backend | Use |
| --- | --- |
| `MemoryPageIO` | In-memory storage |
| `MmapPageIO` | Memory-mapped files on native targets |
| `UringPageIO` | Linux with the `io-uring` feature |

## License

Apache-2.0
