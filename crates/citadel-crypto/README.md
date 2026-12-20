# citadeldb-crypto

Page encryption, authentication, key derivation and key wrapping for
[`citadeldb`](https://crates.io/crates/citadeldb). Pages and blobs use AES-256-CTR with HMAC-SHA256.
Citadel verifies authentication before decryption. AES Key Wrap protects
wrapped keys.

## Key files and backups

The following limits apply when creating or opening key files and backups.

| Parameter | Minimum | Maximum |
| --- | ---: | ---: |
| Argon2id time cost | 1 | 16 |
| PBKDF2-HMAC-SHA256 iterations | 600,000 | 10,000,000 |

New files encode AES-256-CTR as `0`. Readers also accept the authenticated
legacy identifier `1` for the same cipher.

## License

Apache-2.0
