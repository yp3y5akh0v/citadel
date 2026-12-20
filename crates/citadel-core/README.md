# citadeldb-core

Shared types, constants and errors for [`citadeldb`](https://crates.io/crates/citadeldb).

## Write errors

| Error | Action |
| --- | --- |
| `Error::PageIdExhausted` | Page allocation failed because no new page ID is available. Propagate the error. |
| `Error::TxnIdExhausted` | The transaction ID space is exhausted. Writes fail without reusing IDs. |
| `Error::ReopenRequired` | The final sync failed. Reopen the database and check the recovered state before retrying a write. |

## License

Apache-2.0
