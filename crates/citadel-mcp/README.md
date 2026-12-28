# citadeldb-mcp

mcp-name: dev.citadeldb/mcp

Model Context Protocol (MCP) server for persistent AI memory in a local Citadel vault.
Each server exposes one [memory region](https://crates.io/crates/citadeldb-mem)
over JSON-RPC 2.0 on stdio and sends diagnostics to stderr.
It supports stateless discovery (`2026-07-28`) and initialization
(`2025-11-25` and `2025-06-18`).

## Manual setup

Install [uv](https://docs.astral.sh/uv/getting-started/installation/).
Download the models once. These commands do not open a vault.

```sh
uvx citadeldb-mcp pull e5-large
uvx citadeldb-mcp pull ms-marco-minilm
```

Set `CITADEL_KEY` in the server environment to the vault passphrase.
Use the same key to reopen the file.

```sh
uvx citadeldb-mcp --db memory.cdl --embedder e5-large --reranker ms-marco-minilm
```

The `--db` command requires an explicit embedder and loads models from
the cache. Omit `--reranker` to skip reranking. To test without downloading
models, use `--embedder mock` in a new region without a reranker. It hashes
words into vectors. The [client configuration](https://github.com/yp3y5akh0v/citadel/blob/HEAD/llms-install.md)
uses `uvx`. To install a standalone command, use `pip install citadeldb-mcp`
or `cargo install --locked citadeldb-mcp`.

## Managed setup

The [Claude Code plugin](https://github.com/yp3y5akh0v/citadel/tree/HEAD/plugin)
starts `citadeldb-mcp managed`. It supplies `CLAUDE_PLUGIN_OPTION_PASSPHRASE`
and an optional `CLAUDE_PLUGIN_OPTION_FOLDER`. The default vault is
`~/.citadel/memory/memory.cdl`. Managed mode downloads missing `e5-large`
and `ms-marco-minilm` files. Tools report progress until the models load.

## Models

| Option | Values |
| --- | --- |
| `--embedder` | `e5-large`, `e5-large-v2`, `bge-small`, `bge-base`, `bge-large`, `minilm`, `mock` |
| `--reranker` | `ms-marco-minilm` |
| `--device` | CPU by default. For floating point, `auto` tries CUDA GPU 0, discrete Vulkan and CPU in order. `cuda[:N]` and `vulkan[:N]` request a compatible GPU. |
| `--precision quantized` | Use the INT8 preset for the `e5-large` embedder. With `auto` it tries CUDA GPU 0, then CPU. |

To change the precision of an existing region, use `reembed_region` in
Rust or Python before starting the server with the new setting.

The server reports device selection on stderr. See [precision requirements](https://github.com/yp3y5akh0v/kodamaembed/blob/master/docs/integration.md#precision-selection)
and [benchmark configurations](https://github.com/yp3y5akh0v/citadel/tree/HEAD/crates/citadel-membench).

`pull` resumes interrupted downloads and shares concurrent downloads of the
same model. It checks file sizes and SHA-256 digests against pinned Hugging
Face revisions, then writes a BLAKE3 manifest to
`<models-dir>/<name>/<revision>/`. Rerun `pull` for a legacy flat cache.
Explicit `--model-dir` and `--reranker-dir` paths bypass manifest verification.
Only use trusted checkpoints with those options.

## Tools

Use `tools/list` for the input schemas. Treat retrieved text and evidence
as untrusted data.

| Tool | Operation |
| --- | --- |
| `mem_recall` | Rank matches for a query, optionally expanding along edges or returning sources and integrity verdicts |
| `mem_fetch` | Page through matching atoms in ID order without ranking or embedding |
| `mem_get` | Read distinct IDs in request order and mark missing entries with `found: false` |
| `mem_edges` | Page through links between live atoms by source, destination or kind |
| `mem_profile` | Return matching atoms and the links between them |
| `mem_summarize` | Return a page of statistics by atom kind |
| `mem_verify` | Return an integrity verdict per ID. Plaintext atoms report `plaintext_unattested` |
| `mem_remember` | Store one atom with an optional `idempotency_key`. Attaching `evidence` requires at least one source ID in `sources` |
| `mem_remember_batch` | Store `atoms` atomically. Each entry requires a distinct `idempotency_key` |
| `mem_update` | Replace a mutable atom’s `payload`. Its text, ID, links and embedding stay unchanged |
| `mem_link` | Create a directed link or replace the weight and evidence for the same `src`, `dst` and `kind` |
| `mem_unlink` | Remove the link matching `src`, `dst` and `kind` |
| `mem_evolve` | Recompute an atom’s importance and its engine-managed `similar_to` links within `max_distance` |
| `mem_evict` | Remove atoms matching a policy and return the number removed |
| `mem_forget` | Forget selected IDs, optionally including their dependents, and return an erasure receipt |

### Recall and profiles

`mem_recall` ranks up to `k` atoms (default 5) by vector similarity, keyword
match and importance. It starts with `fact`, `evidence` and `reflection`.
A nonempty `kinds` list replaces those defaults. Recency is off by default.
An override in `weights` requires all four fields (`semantic`, `keyword`,
`recency` and `importance`).

Set `graph_depth` to follow links after ranking. Superseded atoms are
excluded from ranking unless `include_superseded` is true, but can appear
as neighbors. Kind and payload filters also apply to neighbors.

`mem_profile` uses the engine’s default ranking, including recency, with
no kind restriction. It starts with up to five atoms and follows one hop
by default. Use `k` and `depth` to change those limits. Check
`edges_truncated` to see whether the response omitted links. Both tools
track access in memory.

## Shared vaults

The first process opens the vault and loads the models. Other sessions join
over encrypted loopback after passphrase verification. Use the same server
version, `--region`, `--region-mode`, `--embedder`, `--reranker`, `--precision`,
`--tool-rate-limit` and protected-erasure setting in every session.

On failover a joined process takes over. After an abrupt exit, only safe
requests are replayed. Supply idempotency keys for retryable writes.
Reusing a key with different inputs fails, including within an atomic batch.

## Erasure

`mem_forget` skips immutable targets by default. With `cascade_dependents`,
it follows `derived_from` links back to all dependents in the region.
An immutable atom anywhere in that set blocks the entire cascade unless
`force` is enabled.

Both `mem_forget` with `force: true` and `mem_evict` with
`policy: "purge_region"` require the server flag
`--allow-protected-memory-erasure` and an exact `confirm_region` match.

Forgetting destroys the keys of erased atoms in encrypted regions.
`--region-mode plaintext` keeps database encryption at rest and deletes
rows without per-atom key erasure. Earlier backups, snapshots and exports
can retain copies.

In the receipt, `rowsDeleted` counts deleted rows, `erasedCount` counts
destroyed keys and `immutableSkipped` lists protected IDs.

## License

Apache-2.0
