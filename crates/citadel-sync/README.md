# citadeldb-sync

Peer synchronization for [`citadeldb`](https://crates.io/crates/citadeldb).

| Component | Role |
| --- | --- |
| `merkle_diff` | Compare tree digests and identify changed entries |
| `CrdtMeta`, `HlcTimestamp` | Track version and hybrid logical clock metadata |
| `SyncPatch` | Represent changes for application to a tree or table |
| `SyncSession` | Coordinate an exchange over a `SyncTransport` |
| `NoiseTransport` | Protect the transport with Noise and a shared `SyncKey` |

## License

Apache-2.0
