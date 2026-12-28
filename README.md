<p align="center">
  <img src="https://raw.githubusercontent.com/yp3y5akh0v/citadel/HEAD/.github/banner.png" alt="Citadel — The local-first data ecosystem" width="800">
</p>

<p align="center">
  <a href="https://crates.io/crates/citadeldb"><img src="https://badgen.net/crates/v/citadeldb" alt="crates.io"></a>
  <a href="https://www.npmjs.com/package/@citadeldb/wasm"><img src="https://img.shields.io/npm/v/@citadeldb/wasm" alt="npm"></a>
  <a href="https://pypi.org/project/citadeldb/"><img src="https://img.shields.io/pypi/v/citadeldb?label=pypi%20citadeldb" alt="PyPI citadeldb"></a>
  <a href="https://pypi.org/project/citadeldb-mcp/"><img src="https://img.shields.io/pypi/v/citadeldb-mcp?label=pypi%20citadeldb-mcp" alt="PyPI citadeldb-mcp"></a>
  <a href="https://registry.modelcontextprotocol.io/v0/servers?search=dev.citadeldb/mcp"><img src="https://img.shields.io/badge/MCP-dev.citadeldb%2Fmcp-blue" alt="MCP registry: dev.citadeldb/mcp"></a>
  <br>
  <a href="https://github.com/yp3y5akh0v/citadel/actions/workflows/ci.yml"><img src="https://github.com/yp3y5akh0v/citadel/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/yp3y5akh0v/citadel#license"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License"></a>
</p>

# Citadel

Citadel is a local-first data ecosystem that brings SQL, key-value storage,
vector search and AI memory together in one encrypted database. The database
runs inside your application. Inspect a vault in Citadel Studio or sync changes
directly between peers.

[Quick start](#quick-start) · [Docs](https://citadeldb.dev/docs/) ·
[Playground](https://citadeldb.dev/demo/) · [Downloads](https://citadeldb.dev/download/) ·
[SQL](#sql) · [Memory](#encrypted-memory-engine) · [Bindings](#language-bindings) ·
[Benchmarks](#speed-benchmarks) · [Building](#building) · [Security](#security)

## Quick start

| Use | Install | Guide |
| --- | --- | --- |
| SQL shell | `cargo install --locked citadeldb-cli` | [CLI](https://github.com/yp3y5akh0v/citadel/blob/HEAD/citadel-cli/README.md) |
| Desktop | [Download Citadel Studio](https://citadeldb.dev/download/#studio) | [Studio](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-studio/README.md) |
| Python | `pip install citadeldb` | [Python API](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md) |
| Rust | `cargo add citadeldb citadeldb-sql` | [SQL and key-value](#sql-and-key-value) |
| C / C++ | [Download native libraries](https://citadeldb.dev/download/#archives) | [C API](#c--c) |
| Browser or Node.js | `npm install @citadeldb/wasm` | [WebAssembly](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-wasm/README.md) |
| MCP client | [Install uv](https://docs.astral.sh/uv/getting-started/installation/) | [MCP](#mcp) |
| Claude Code | [Install the plugin](https://github.com/yp3y5akh0v/citadel/blob/HEAD/plugin/README.md) | [Claude Code](#claude-code) |

### CLI

```sh
citadel --create my.db
```

Enter the passphrase at the prompt. Run the following statements in the shell.

```sql
CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
INSERT INTO users (id, name) VALUES (1, 'Alice'), (2, 'Bob');
SELECT id, name FROM users ORDER BY id;
```

Use `.help` for commands, `.verify` to check the vault and `.backup mydb.bak`
to create a backup. Keep the companion `.citadel-keys` file with its vault.

### Citadel Studio

[Citadel Studio](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-studio/README.md) runs on Windows, macOS and
Linux. Choose **Try a demo vault** to explore linked memories, plot vectors
or [watch a query](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-studio/README.md#live-queries) while you
update a row. The demo resets when you close it.

### SQL and key-value

The examples read the passphrase from `CITADEL_KEY`. Call `create()` with
a new path. Use `open()` for an existing database.

```rust
use citadel::DatabaseBuilder;
use citadel_sql::Connection;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = std::env::var("CITADEL_KEY")?;
    let db = DatabaseBuilder::new("users.cdl")
        .passphrase(key.as_bytes())
        .create()?;
    let conn = Connection::open(&db)?;
    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")?;
    conn.execute("INSERT INTO users VALUES (1, 'Alice')")?;
    let result = conn.query("SELECT name FROM users WHERE id = 1")?;
    assert_eq!(result.rows.len(), 1);

    let mut tx = db.begin_write()?;
    tx.insert(b"last-user", b"1")?;
    tx.commit()?;
    assert_eq!(db.begin_read().get(b"last-user")?.as_deref(), Some(&b"1"[..]));
    Ok(())
}
```

For an in-memory database, call `DatabaseBuilder::new("")` and finish with
`create_in_memory()`. Named key-value tables use `create_table`,
`table_insert` and `table_get`.

### Memory (Python)

The [Python guide](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#memory) covers writing, recalling and
paging through atoms. Use the bundled `KodamaEmbedder` and `CrossEncoder`
with local model files or implement [the embedder protocol](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#semantic-embeddings).

### Memory (Rust)

Add `citadeldb` and `citadeldb-mem`. Enable `kodama-embed` on the memory
crate. Set `E5_DIR` to the local `e5-large` model directory.

```rust
use std::sync::Arc;
use citadel::DatabaseBuilder;
use citadel_mem::{AtomInput, KodamaEmbedder, MemoryEngine, RecallQuery};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = std::env::var("CITADEL_KEY")?;
    let db = DatabaseBuilder::new("chat.cdl")
        .passphrase(key.as_bytes())
        .enable_region_keys(true)
        .create()?;
    let memory = MemoryEngine::open(Arc::new(db))?;
    let embedder = KodamaEmbedder::e5_large(std::env::var("E5_DIR")?)?;
    memory.create_encrypted_region("chat", Arc::new(embedder))?;
    let id = memory.remember("chat", AtomInput::new("fact", "Alice lives in Berlin"))?;
    let hits = memory.recall("chat", RecallQuery::by_text("Where does Alice live?", 5))?;
    for hit in hits {
        println!("{}", hit.text);
    }
    memory.forget_atom("chat", id)?;
    Ok(())
}
```

### MCP

The manual server uses stdio. Pull the local models once, then supply the
vault passphrase through `CITADEL_KEY` in the server environment.

```sh
uvx citadeldb-mcp pull e5-large
uvx citadeldb-mcp pull ms-marco-minilm
uvx citadeldb-mcp --db memory.cdl --embedder e5-large --reranker ms-marco-minilm
```

The reranker is optional. See [client configuration](https://github.com/yp3y5akh0v/citadel/blob/HEAD/llms-install.md) and
the [MCP tool reference](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-mcp/README.md).

### Claude Code

```text
/plugin install citadeldb --marketplace yp3y5akh0v/citadel
```

The [plugin](https://github.com/yp3y5akh0v/citadel/blob/HEAD/plugin/README.md) starts the server in managed mode. Configure
the passphrase and memory folder in Claude Code. The server downloads
missing models on first use.

### Agent frameworks

[Package setup](https://github.com/yp3y5akh0v/citadel/blob/HEAD/packaging/README.md) covers embedding requirements and
sharing a database across adapters on one thread.

| Framework | Package | Implements |
| --- | --- | --- |
| [LangGraph](https://github.com/yp3y5akh0v/citadel/tree/HEAD/packaging/citadeldb-langgraph) | [`citadeldb-langgraph`](https://pypi.org/project/citadeldb-langgraph/) | `BaseStore` |
| [CrewAI](https://github.com/yp3y5akh0v/citadel/tree/HEAD/packaging/citadeldb-crewai) | [`citadeldb-crewai`](https://pypi.org/project/citadeldb-crewai/) | `StorageBackend` |
| [OpenAI Agents SDK](https://github.com/yp3y5akh0v/citadel/tree/HEAD/packaging/citadeldb-openai-agents) | [`citadeldb-openai-agents`](https://pypi.org/project/citadeldb-openai-agents/) | `Session` |
| [Google ADK](https://github.com/yp3y5akh0v/citadel/tree/HEAD/packaging/citadeldb-google-adk) | [`citadeldb-google-adk`](https://pypi.org/project/citadeldb-google-adk/) | `BaseMemoryService` |
| [LlamaIndex](https://github.com/yp3y5akh0v/citadel/tree/HEAD/packaging/citadeldb-llamaindex) | [`citadeldb-llamaindex`](https://pypi.org/project/citadeldb-llamaindex/) | `BasePydanticVectorStore` |
| [LangChain](https://github.com/yp3y5akh0v/citadel/tree/HEAD/packaging/citadeldb-langchain) | [`citadeldb-langchain`](https://pypi.org/project/citadeldb-langchain/) | `VectorStore`, `BaseChatMessageHistory` |
| [Haystack](https://github.com/yp3y5akh0v/citadel/tree/HEAD/packaging/citadeldb-haystack) | [`citadeldb-haystack`](https://pypi.org/project/citadeldb-haystack/) | `DocumentStore` |
| [Microsoft Agent Framework](https://github.com/yp3y5akh0v/citadel/tree/HEAD/packaging/citadeldb-ms-agent-framework) | [`citadeldb-ms-agent-framework`](https://pypi.org/project/citadeldb-ms-agent-framework/) | `HistoryProvider`, `ContextProvider` |
| [Strands Agents](https://github.com/yp3y5akh0v/citadel/tree/HEAD/packaging/citadeldb-strands-agents) | [`citadeldb-strands-agents`](https://pypi.org/project/citadeldb-strands-agents/) | `SessionRepository` |

## Encrypted memory engine

[Memory regions](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-mem/README.md) store typed records called
atoms and the edges between them. By default, `MemoryEngine::recall` ranks
text matches by vector similarity, keyword match, recency and importance.
`fetch_range` reads atoms in ID order without ranking. `MemoryMaintenance`
can inspect records without an embedder.

The [MCP server](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-mcp/README.md#tools) exposes one region.
Its `mem_recall` tool disables recency by default. `mem_profile` uses the
engine’s default ranking and returns links between the retrieved atoms.

### Zero-LLM memory path

Storage and retrieval require no generative model.
[KodamaEmbed](https://github.com/yp3y5akh0v/kodamaembed) runs embeddings and
optional reranking locally. A custom backend may send data to its provider.

Encrypted regions support per-atom key erasure. Earlier backups, exported
content and copied keys remain outside that operation.

## Agent runtime

| Crate | Purpose |
| --- | --- |
| [citadeldb-llm](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-llm/README.md) | Claude, OpenAI, Ollama and Gemini clients |
| [citadeldb-ai](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-ai/README.md) | Tool execution, budget limits and persistent memory |

## Features

| Area | Capabilities |
| --- | --- |
| Storage | Copy-on-write B+ trees, snapshot isolation, hot backups and values up to 1 GiB |
| [SQL](#sql) | Transactions, joins, JSON, full-text search, views, triggers and prepared statements |
| [Vectors](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-vector/README.md) | `VECTOR(N)`, distance operators and filtered [PRISM](https://github.com/yp3y5akh0v/prism) indexes |
| [Security](#security) | Authenticated encrypted pages, passphrase rotation, audit logs and encrypted peer sync |

## Historical memory benchmarks

| Dataset | Reader | Judge | Recorded result |
| --- | --- | --- | ---: |
| LoCoMo, 1,540 questions | `gpt-4o-mini` | `gpt-4o-mini` | 87.2% ± 0.3 across three runs |
| LongMemEval-S, 500 questions | `gpt-4o` | `gpt-4o-2024-08-06` | 86.2% overall |

These scores apply only to the recorded configurations.
[Configurations, per-task results and limitations](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-membench/RESULTS.md)
include the retrieval inputs, prompts and judging protocols.

## Speed benchmarks

The [recorded data](https://github.com/yp3y5akh0v/citadel/blob/HEAD/site/data/sql-benchmarks.json) covers 59 head-to-head
cases plus Citadel-only and index comparisons. The runs used an Intel Core
i9-12900HX on Windows 11 Pro, Rust 1.98.0 and SQLite 3.51.3 on September 13,
20 and 27, 2026. Each engine used one logical processor, 4,096 cache pages
and disabled durability.

Each time averages two or four run medians of 30 samples. The ratio divides
SQLite time by Citadel time before rounding. A value above 1 favors Citadel.
Sixteen cases were refreshed at `0dbe126c` on September 27. Other rows retain
their recorded revisions.

### Execution speed

37 comparisons of writes and reads that execute each iteration, including rotating-parameter queries. Fixture resets are excluded unless the case description says otherwise.

<details>
<summary>37 execution comparisons</summary>

```text
Benchmark                     Citadel        SQLite         Ratio
----------------------------------------------------------------------
join_param                    2.6 us         51.2 us        19.7x
fts_rank_first_execution      6.86 ms        64.5 ms        9.4x
insert_returning              80.8 us        351 us         4.34x
update_returning              65.7 us        232 us         3.53x
window_agg                    33.6 ms        108 ms         3.2x
upsert_returning              124 us         363 us         2.94x
sort_paginate_pk              9.13 us        26.1 us        2.86x
delete_returning              97.2 us        269 us         2.76x
window_rank                   69.2 ms        182 ms         2.63x
fts_phrase                    5.66 ms        14.6 ms        2.58x
fts_match                     4.94 ms        12.1 ms        2.44x
json_extract                  22.6 ms        49 ms          2.17x
scan                          6.31 ms        13.2 ms        2.09x
insert                        25.5 us        51.8 us        2.03x
insert_gen_virtual            36.4 us        66.4 us        1.82x
wide_proj_full                6.83 ms        12.1 ms        1.77x
insert_gen_stored             37.3 us        65.7 us        1.76x
upsert_all_new                36.2 us        63.5 us        1.76x
wide_proj_pk                  416 us         728 us         1.75x
truncate                      57.6 us        101 us         1.75x
upsert_dedup                  31.9 us        53.7 us        1.68x
savepoint_rollback            2.08 ms        3.22 ms        1.55x
delete                        75.1 us        116 us         1.54x
wide_proj_2col                651 us         998 us         1.53x
covered_count                 377 us         561 us         1.49x
wide_proj_3col                1.28 ms        1.89 ms        1.47x
savepoint_nested              232 us         322 us         1.39x
update                        36.1 us        45.8 us        1.27x
insert_select                 171 us         214 us         1.25x
with_dml                      122 us         147 us         1.21x
fk_cascade_delete_only        52.4 us        63.2 us        1.2x
fk_cascade                    122 us         144 us         1.18x
savepoint_create              916 ns         1.07 us        1.16x
upsert_mixed                  56.1 us        64.7 us        1.15x
covered_range                 105 us         119 us         1.14x
update_gen_propagate          65.7 us        70.8 us        1.08x
upsert_counter                79.1 us        82.7 us        1.05x
```

</details>

### Cached repeat reads

22 comparisons of identical reads against unchanged data. Citadel reuses cached results. `union` reuses projected branch rows and reconstructs UNION ALL output. SQLite executes the query again. These timings do not represent the first query after a write.

<details>
<summary>22 cached read comparisons</summary>

```text
Benchmark                     Citadel        SQLite         Ratio
----------------------------------------------------------------------
correlated_in                 242 ns         2.78 s         11500000x
fts_rank                      534 ns         63.8 ms        120000x
correlated_exists             239 ns         9.61 ms        40200x
jsonb_contains                1.81 us        40.5 ms        22400x
sort_nocase                   446 ns         4.71 ms        10600x
cte                           1.46 us        9.29 ms        6350x
sort                          674 ns         4.03 ms        5990x
group_by                      2.47 us        14.5 ms        5860x
sum                           529 ns         2.74 ms        5180x
distinct                      1.82 us        5.94 ms        3260x
full_outer_join               25.4 us        31.7 ms        1250x
correlated_scalar             23.6 us        28.1 ms        1190x
recursive_cte                 267 ns         175 us         654x
partial_index_point           269 ns         22.6 us        84.1x
view_point                    300 ns         22.8 us        75.9x
point                         302 ns         22.6 us        74.9x
filter                        38.6 us        2.74 ms        70.9x
view_filter                   38.6 us        2.65 ms        68.8x
count                         855 ns         37.4 us        43.7x
select_gen_virtual            2.21 us        34.5 us        15.6x
join                          24.7 us        147 us         5.94x
union                         50.6 us        230 us         4.54x
```

</details>

### Citadel-only

No SQLite comparison is reported for these seven cases. `json_table` executes each iteration. The other six measure cached repeat reads.

<details>
<summary>7 Citadel workloads</summary>

```text
Benchmark                     Citadel        SQLite         Ratio
----------------------------------------------------------------------
json_table                    7.42 ms        -              -
lateral                       2.63 us        -              -
date_sort                     1.81 us        -              -
date_extract                  848 ns         -              -
date_groupby                  576 ns         -              -
date_arith                    260 ns         -              -
date_range_scan               257 ns         -              -
```

</details>

### Index comparisons

The same query within Citadel, with and without its index. Ratios are unindexed / indexed time. `json_gin` rotates unique JSON ID probes. `fts_index` repeats a fixed query on a TEXT column. Both execute each iteration.

<details>
<summary>2 index comparisons</summary>

```text
Benchmark                     Without index  With index     Ratio
----------------------------------------------------------------------
json_gin                      8.26 ms        5.77 us        1430x
fts_index                     1.95 s         4.76 ms        409x
```

</details>

<details>
<summary>Methodology</summary>

Exact queries, schemas, input sizes, and timed boundaries are in the
[H2H implementations](https://github.com/yp3y5akh0v/citadel/tree/HEAD/crates/citadel-sql/benches/h2h/). Shared database settings and
result collection are in [common.rs](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-sql/benches/h2h/common.rs).

- SQLite uses `page_size=8192, journal_mode=MEMORY, synchronous=OFF, cache_size=4096`.
  Citadel uses `SyncMode::Off` and `cache_size=4096`. Its 8,208-byte stored pages
  contain an 8,160-byte decrypted body. The caches have equal entry counts and different byte sizes.
  These runs do not measure durable commit latency.
- Result rows, including RETURNING output, are fully collected. Most read cases
  reuse a prepared statement. Dataset creation is outside the timer.
- `insert_select` includes creating the destination table and copying 1K rows
  into it, each as a separate autocommit statement. Dropping it is excluded.
- `fts_rank_first_execution` uses a fresh prepared statement each iteration.
  The timer excludes preparation and disposal. Disk caches may be warm.
  `fts_rank` reuses the prepared result. Citadel TS_RANK and SQLite BM25 are
  different ranking algorithms.
- `fk_cascade` includes inserting one parent and 100 children, committing, then
  deleting the parent. `fk_cascade_delete_only` times only the cascading delete.
- `savepoint_create` includes BEGIN, SAVEPOINT, RELEASE, and COMMIT.
  `savepoint_nested` creates ten nested savepoints with 100 inserts at each level,
  rolls back to the sixth, releases the remaining savepoints, and commits.
  `savepoint_rollback` inserts 1K rows before a savepoint and 10K after it,
  rolls back the latter, and commits.
- Criterion uses 30 samples per arm. September 13 cohorts use a 1-second warmup
  and a 2-second measurement target. September 20 and 27 cohorts use 3 and 8
  seconds. Slow cases run longer to complete all samples. Runs are serial on
  logical processor 0, with no concurrent builds.
- September 27 cohorts use one source build and eight jobs in the order
  Citadel/SQLite/SQLite/Citadel, then SQLite/Citadel/Citadel/SQLite. Every one
  of the four medians per engine contributes. Earlier source-comparison
  cohorts retain their recorded candidate runs and matching SQLite controls.
- Per-run 95% median intervals and chronological drift are retained in the
  data. Range or drift above 5% is flagged for refreshed rows. Flagged runs
  remain included. Intervals are not pooled, and ratios do not establish a
  universal speedup or measure change from a previous release.

To reproduce the refreshed UPDATE cases, use this filter at the recorded
revision. Replace `citadel` with `sqlite` to measure the other engine.

```sh
cargo bench --locked -p citadeldb-sql --bench h2h_bench -- \
  '^(update|update_gen_propagate|update_returning)/citadel/$' \
  --sample-size 30 --warm-up-time 3 --measurement-time 8 --noplot
```

Preserve the built executable, use a fresh `CRITERION_HOME` per job, and run the
recorded eight-job engine order with fixed CPU affinity. The command above
runs the current checkout. Reproducing a row requires its recorded source
revision and cohort. Exact Criterion IDs, executable hashes, all per-run
medians, intervals and evidence hashes are in
[sql-benchmarks.json](https://github.com/yp3y5akh0v/citadel/blob/HEAD/site/data/sql-benchmarks.json).

</details>

## SQL

| Operation | Supported forms |
| --- | --- |
| Define | Tables, temporary tables, generated columns, constraints, partial and expression indexes, views and materialized views |
| Query | Joins including `LATERAL`, subqueries, recursive CTEs, set operations, aggregates, windows and ordered pages |
| Watch | Follow a read-only `SELECT` in [Rust](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-sql/README.md#live-queries), [Python](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#live-queries) or [Studio](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-studio/README.md#live-queries) |
| Write | `INSERT`, `ON CONFLICT`, `UPDATE`, `DELETE`, `TRUNCATE`, `RETURNING`, triggers and data-modifying CTEs |
| Transact | Read-only and read-write transactions, savepoints and transactional time zones |
| Search | JSON/JSONB, SQL/JSON paths, full-text search and vector distance |
| Inspect | `EXPLAIN`, `information_schema`, `pg_matviews`, `SHOW TRIGGERS` and `SHOW MATERIALIZED VIEWS` |

Use `$1`, `$2` and subsequent positions for bound parameters.
`Connection::execute_script` returns completed results and an optional error.
The [SQL reference](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-sql/README.md) covers index selection,
supported expressions, collations and limits.

A live query returns the current result, then reports changes after commits.
Several commits can produce one update. For a stable row order, end
`ORDER BY` with a unique key.

## Security

- Citadel encrypts database pages and verifies each page before decryption.
- The companion `{dbname}.citadel-keys` file holds wrapped key material.
  Keep it with the vault and protect key backups separately.
- Rekeying changes the wrapping of the root encryption key without rewriting
  every data page.
- The [sync protocol](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-sync/README.md) uses Noise with a
  pre-shared key.

See [integrity limits](#integrity-boundary) and [private reporting](https://github.com/yp3y5akh0v/citadel/blob/HEAD/SECURITY.md).

## Architecture

| Layer | Components |
| --- | --- |
| Applications | [CLI](https://github.com/yp3y5akh0v/citadel/blob/HEAD/citadel-cli/README.md), [Studio](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-studio/README.md), [MCP](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-mcp/README.md) |
| Bindings | [C](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-ffi/README.md), [Python](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md), [WebAssembly](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-wasm/README.md) |
| Agents and memory | [AI](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-ai/README.md), [LLM clients](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-llm/README.md), [memory](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-mem/README.md), [vectors](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-vector/README.md) |
| Queries | [SQL](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-sql/README.md), [JSON path](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/sql-json-path/README.md) |
| Database | [Public API](https://github.com/yp3y5akh0v/citadel/tree/HEAD/citadel/), [transactions](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-txn/README.md), [sync](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-sync/README.md), [cryptography](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-crypto/README.md) |
| Storage | [Buffer pool](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-buffer/README.md), [pages](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-page/README.md), [I/O](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-io/README.md), [core](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-core/README.md) |
| Evaluation | [Memory](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-membench/README.md), [coding tasks](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-swe/swe-tasks/README.md) |

### Page layout (8,208 bytes)

| IV | Ciphertext | Authentication tag |
| ---: | ---: | ---: |
| 16 bytes | 8,160 bytes | 32 bytes |

### Commit protocol

Shadow paging commits a transaction in four steps.

1. Write changed pages to new locations.
2. Compute Merkle hashes from the leaves up.
3. Write the inactive commit slot.
4. Switch the active slot selector.

`SyncMode::Full` flushes the pages and commit slot before the flip, then flushes
the selector before returning success. If that final flush fails, the commit's
durability is uncertain and further writes return `Error::ReopenRequired`.
Close and reopen the database before writing again.

### Integrity boundary

- **Page authentication.** A page HMAC covers the epoch, page ID, IV and
  ciphertext. The commit generation is outside that check. An older valid
  image of the same page and epoch can still authenticate.
- **Commit slots.** V1 slots use a truncated HMAC-SHA256 over all fields
  except the MAC. Legacy slots use a keyless checksum over a prefix. Once
  both slots are valid V1 and the vault records the one-way requirement,
  readers reject legacy slots and writers refuse to create them.
- **Rollback.** An older authenticated slot with its matching pages can
  pass data-file checks. A consistent earlier copy of the vault, keys and
  audit files can also pass local authentication. To detect rollback, keep
  the latest `txn_id` and Merkle root outside the vault's trust boundary and
  compare them after opening.

## Language bindings

### C / C++

[Download the native archive](https://citadeldb.dev/download/#archives) for
your platform or [build the libraries](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-ffi/README.md). Include
`citadel.h` and link against `citadel_ffi`. Set `CITADEL_KEY` before running
the example in a directory without an existing `users-c.cdl`.

```c
#include "citadel.h"
#include <stdlib.h>
#include <string.h>

int main(void) {
    const char *key = getenv("CITADEL_KEY");
    if (!key || !*key) return 1;
    struct CitadelDb *db = NULL;
    struct CitadelSqlConn *conn = NULL;
    struct CitadelSqlResult *result = NULL;
    citadel_error_t status = citadel_create(
        "users-c.cdl", (const uint8_t *)key, strlen(key), NULL, &db);
    if (status != CITADEL_ERROR_T_OK) goto cleanup;

    status = citadel_sql_open(db, &conn);
    if (status != CITADEL_ERROR_T_OK) goto cleanup;
    status = citadel_sql_execute(conn, "SELECT 1 + 1 AS value;", &result);

cleanup:
    citadel_sql_result_free(result);
    citadel_sql_close(conn);
    citadel_close(db);
    return status == CITADEL_ERROR_T_OK ? 0 : 1;
}
```

### WebAssembly

[`@citadeldb/wasm`](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-wasm/README.md) runs in browsers and
Node.js. Its in-memory databases last until `free()` or process exit.

### Python

The [Python package](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md) includes SQL, vectors, memory, the
agent runtime and type stubs. Set `CITADEL_KEY` to a passphrase and choose
a new file for this example.

```sh
pip install citadeldb
```

```python
import os

import citadeldb

with citadeldb.connect("users-python.cdl", key=os.environ["CITADEL_KEY"], create=True) as db:
    db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
    db.execute("INSERT INTO users VALUES (1, 'Alice')")
    print(db.query("SELECT id, name FROM users").to_dicts())
    # [{'id': 1, 'name': 'Alice'}]
```

## Building

Use Rust 1.98 or later. The default build excludes Studio and the Python
module. See [Contributing](https://github.com/yp3y5akh0v/citadel/blob/HEAD/CONTRIBUTING.md) for their build requirements.

```sh
git clone https://github.com/yp3y5akh0v/citadel.git
cd citadel
cargo build --locked --release
```

### Feature flags

These flags apply to `citadeldb`.

| Flag | Description |
| --- | --- |
| `audit-log` | HMAC-SHA256 audit chain, enabled by default. Requires a separate freshness anchor for rollback detection. |
| `fips` | At-rest PBKDF2 and AES-256-CTR profile. Enabling it does not certify the product. |
| `io-uring` | Linux io_uring async I/O |

## License

[Apache-2.0](https://github.com/yp3y5akh0v/citadel/blob/HEAD/LICENSE-APACHE)
