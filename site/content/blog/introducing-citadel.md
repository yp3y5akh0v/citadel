+++
title = "Introducing Citadel"
date = 2026-06-07
description = "SQL, vector search and agent memory share a local, encrypted storage layer."
authors = ["Yuriy Peysakhov"]

[taxonomies]
tags = ["announcement"]
+++

Citadel embeds SQL, key-value storage, vector search and agent memory in
one database. It encrypts data pages before writing them to disk.

## Why encryption first

The storage layer handles page encryption for tables, indexes and memory.
Applications supply a passphrase when they create or reopen a database.

## How it works

1. Argon2id derives a master key from the passphrase. The FIPS-oriented
   storage profile uses PBKDF2.
2. The master key unwraps a root key with AES Key Wrap.
3. HKDF derives separate data and authentication keys from the root key.

Each 8,208-byte page contains a 16-byte IV, 8,160 bytes of AES-256-CTR
ciphertext and a 32-byte HMAC-SHA256 tag. Citadel verifies the tag before
decryption. The [integrity boundary](https://github.com/yp3y5akh0v/citadel#integrity-boundary)
describes the limits of local rollback detection.

## No WAL

Citadel uses shadow paging. A writer stores changed pages at new locations,
writes the inactive commit slot and switches the active selector. Existing
readers retain their snapshots.

## Benchmarks vs unencrypted SQLite

The [recorded benchmarks](https://github.com/yp3y5akh0v/citadel#speed-benchmarks)
include {{ benchmarks() }} SQLite comparisons. The tables separate queries
executed on each iteration from cached reads of unchanged data.

## The memory engine

- Regions hold typed records called atoms and the edges between them.
- Recall combines [PRISM](https://github.com/yp3y5akh0v/prism) vector search,
  keyword matches and configurable ranking signals. Reranking is optional.
- `citadeldb-mcp` exposes {{ mcp_tools() }} memory tools over stdio.
- In encrypted regions, forgetting an atom destroys its key in the live
  vault. Previously exported data and keys in backups remain outside that
  operation.

Recorded encrypted-region runs scored {{ locomo() }}% on LoCoMo with a
`gpt-4o-mini` reader and {{ longmemeval() }}% on LongMemEval_S with a
`gpt-4o` reader. The [evaluation report](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-membench/RESULTS.md)
lists the datasets, judges and limitations.

## What it supports

- [SQL](/#sql) with joins, recursive CTEs, JSON, full-text search, windows,
  triggers and materialized views
- `VECTOR(N)` columns and filtered nearest-neighbor indexes
- Snapshot isolation, concurrent readers and encrypted peer synchronization
- Rust, Python, WebAssembly, a C API and the SQL shell

[Open the playground](@/demo/_index.md) · [Source code](https://github.com/yp3y5akh0v/citadel)
