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
the cache. Omit `--reranker` to skip reranking. For keyword-only recall,
use `--embedder mock` without a reranker. The [client configuration](https://github.com/yp3y5akh0v/citadel/blob/HEAD/llms-install.md)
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
| `--device` | CPU by default. `auto` tries CUDA, discrete Vulkan and CPU in order. `cuda[:N]` and `vulkan[:N]` require a compatible GPU. |
| `--precision quantized` | INT8 preset for `e5-large`. A change to an existing region's precision requires `reembed_region`. |

The server reports device selection on stderr. See [precision requirements](https://github.com/yp3y5akh0v/kodamaembed/blob/master/docs/integration.md#precision-selection)
and [benchmark configurations](https://github.com/yp3y5akh0v/citadel/tree/HEAD/crates/citadel-membench).

`pull` resumes interrupted downloads and shares concurrent downloads of the
same model. It checks file sizes and SHA-256 digests against pinned Hugging
Face revisions, then writes a BLAKE3 manifest to
`<models-dir>/<name>/<revision>/`. Rerun `pull` for a legacy flat cache.
Explicit `--model-dir` and `--reranker-dir` paths bypass manifest verification.
Only use trusted checkpoints with those options.

## Tools

| Tool | Operation |
| --- | --- |
| `mem_remember` | Store an atom with optional sources, evidence and a retry key |
| `mem_remember_batch` | Store an ordered batch atomically with distinct idempotency keys |
| `mem_recall` | Rank by vectors, keywords and importance, with optional graph expansion, provenance, attestations and resource links |
| `mem_fetch` | Page through matching atoms in ID order without embedding |
| `mem_get` | Fetch unique IDs in request order and mark missing entries |
| `mem_update` | Replace the payload while preserving the ID, edges and embedding |
| `mem_link`, `mem_unlink` | Add or remove an exact typed edge |
| `mem_edges` | Page through typed edges |
| `mem_evolve` | Recompute an atom's neighbor links and importance |
| `mem_profile`, `mem_summarize` | Inspect a query neighborhood or a per-kind region summary |
| `mem_verify` | Authenticate stored atoms and return a verdict per atom |
| `mem_evict` | Apply a selective forgetting policy |
| `mem_forget` | Erase IDs, optionally including region-local derivatives, and return a receipt |

`mem_recall` ranks up to `k` results (default 5) before graph expansion.
It selects `fact`, `evidence` and `reflection` by default. Use `kinds` to
replace that list and `weights` to enable recency. Ranked results exclude
superseded atoms unless `include_superseded` is true. Graph neighbors can
still include them.

## Shared vaults

The first process opens the vault and loads the models. Other sessions join
over encrypted loopback after passphrase verification. Use the same server
version, `--region`, `--region-mode`, `--embedder`, `--reranker`, `--precision`,
`--tool-rate-limit` and protected-erasure setting in every session.

On failover a joined process takes over. After an abrupt exit, only safe
requests are replayed. Supply idempotency keys for retryable writes.
Reusing a key with different inputs fails, including within an atomic batch.

## Erasure

Encrypted regions seal and authenticate each atom. Forgetting destroys the
corresponding keys. Immutable atoms require `--allow-protected-memory-erasure`.
`--region-mode plaintext` keeps database encryption at rest but disables
per-atom encryption and key erasure. Erasure cannot revoke exported plaintext
or keys in earlier backups or snapshots.

In the receipt, `rowsDeleted` counts deleted rows, `erasedCount` counts
destroyed keys and `immutableSkipped` lists protected IDs.

## License

Apache-2.0
