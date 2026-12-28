# citadeldb

Python bindings for [Citadel](https://citadeldb.dev), the local-first data ecosystem.
Use SQL, vector search and AI memory from Python 3.10 or later.
Keep the companion `.citadel-keys` file with its database.

[SQL](#sql-and-vector-search) · [Live queries](#live-queries) ·
[Memory](#memory) · [Local models](#local-embedding-with-kodamaembed) ·
[Agents](#agents-and-llm-clients) · [MCP](#mcp)

## Install

```sh
pip install citadeldb
```

The wheel includes `KodamaEmbedder` and `CrossEncoder` and requires NumPy. Model
files are a separate download. For a source build, activate a virtual environment
and run the following commands from the repository root with Rust 1.98 or later.

```sh
pip install maturin
maturin develop --release
```

With `--no-default-features` the two KodamaEmbed classes raise an error on
construction.

## SQL and vector search

Set `CITADEL_KEY` to a passphrase. This example opens an in-memory
database and needs no embedding model. Keep the Python session open for
the live query below.

```python
import os

import citadeldb

db = citadeldb.connect(key=os.environ["CITADEL_KEY"])
db.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)")
db.execute("INSERT INTO notes VALUES (1, $1)", ["hello"])
print(db.query("SELECT body FROM notes").to_dicts())  # [{'body': 'hello'}]
```

To keep data on disk, pass a path as the first argument to `connect`.
See the [SQL reference](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-sql/README.md)
and the [vector search example](https://citadeldb.dev/docs/#sql).

### Live queries

Use `Database.watch(sql, params)` to follow a single read-only `SELECT`.
Continue with the `notes` table above. This example updates its first row
and closes the watch on leaving the `with` block.

```python
with db.watch("SELECT body FROM notes WHERE id = $1", [1]) as note:
    assert note.answer.rows == [("hello",)]
    db.execute("UPDATE notes SET body = $1 WHERE id = 1", ["revised"])
    changed = note.poll()
    assert changed is not None and changed.rows == [("revised",)]
    assert note.poll() is None

assert note.is_closed
```

- `answer` gives the most recent result. `poll()` checks once.
  `wait(timeout=1.5)` waits up to 1.5 seconds. Either check returns the new
  result or `None` if the answer is unchanged. `wait()` has no time limit.
- Iteration yields the current answer first, then waits for changes. Several
  commits can produce one update. A rollback, or a change undone before the
  next check, can leave the result unchanged.
- A watch holds a snapshot and its own reference to the database. Poll or
  wait regularly and close the watch when finished. You can call `close()`
  more than once, including from another thread. Closing ends iteration.
  Accessing `answer`, calling `poll()` or waiting on a closed watch raises
  `citadeldb.ProgrammingError`, including a wait already in progress.

For multiple rows, finish `ORDER BY` with a unique key. See the
[SQL guide](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-sql/README.md#live-queries)
for query restrictions.

### Recovery and cancellation

If `citadeldb.OperationalError` reports that an earlier commit's durability is
unknown, close the file’s live queries, database handles, memory handles and
maintenance handles, then reconnect. Inspect the recovered state before
retrying the write. The commit may have persisted despite the sync failure.

Long SQL, integrity, and memory operations can be stopped cooperatively from
another Python thread. Tokens are one-shot. Install a fresh one for each unit of
work and clear it afterwards.

```python
token = citadeldb.CancelToken()
db.set_cancel(token)
# another thread may call token.cancel()

try:
    report = db.integrity_check(quiet=True)
    for finding in report["errors"]:
        print(finding["kind"], finding["message"], finding["tampered"])
finally:
    db.set_cancel(None)
```

## Semantic embeddings

Choose [KodamaEmbed](#local-embedding-with-kodamaembed) or supply an embedder that
implements the cancellation protocol. This CPU example uses
[Sentence Transformers](https://sbert.net/docs/package_reference/sentence_transformer/model.html).

```sh
pip install "sentence-transformers>=5.4"
```

```python
from sentence_transformers import SentenceTransformer


class SentenceTransformerEmbedder:
    metric = "cosine"

    def __init__(self):
        name = "sentence-transformers/all-MiniLM-L6-v2"
        revision = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
        self.model = SentenceTransformer(name, revision=revision, device="cpu")
        self.dim = self.model.get_embedding_dimension()
        self.model_id = f"{name}@{revision}:sentence-transformers:normalized:v1"

    def embed_with_cancel(self, texts, cancel_token):
        vectors = []
        for start in range(0, len(texts), 16):
            if cancel_token is not None:
                cancel_token.check()
            vectors.extend(self.model.encode(
                texts[start:start + 16], normalize_embeddings=True,
                show_progress_bar=False,
            ).tolist())
            if cancel_token is not None:
                cancel_token.check()
        return vectors


embedder = SentenceTransformerEmbedder()
```

The model is downloaded on first construction and runs locally. Keep the model
revision and encoding settings unchanged when reopening a region. This wrapper
checks cancellation between batches. An in-flight batch runs to completion.

Custom embedders require `dim`, `metric`, `model_id`, and
`embed_with_cancel(texts, cancel_token)`. Return one `dim`-wide vector per input
and accept `None` as the token. Asymmetric models should also implement
`embed_queries_with_cancel` for query-specific encoding. `MockEmbedder` is only a
deterministic backend for lexical tests.

## Memory

Set `CITADEL_KEY` to the vault passphrase and run the example with a new database
and the `embedder` defined above. To reopen the region later, use
`mem.attach_existing_region("chat", embedder)` in place of region creation.

```python
import os

import citadeldb

db = citadeldb.connect("memory.cdl", key=os.environ["CITADEL_KEY"], region_keys=True)
mem = db.memory()
mem.create_encrypted_region("chat", embedder)

mochi = mem.remember("chat", {"kind": "fact", "text": "Alice's cat is named Mochi"})
berlin = mem.remember("chat", {"kind": "fact", "text": "Alice lives in Berlin"})
mem.link("chat", berlin, mochi, "refines")

for hit in mem.recall("chat", text="Where does Alice live?", k=2):
    assert hit.relevance is not None
    print(f"{hit.relevance:.3f}  {hit.text}")

for edge in mem.fetch_edges("chat", src=berlin, limit=100):
    print(edge["kind"], edge["dst"])
```

By default, text recall combines vector similarity, keyword match, recency
and importance. Recall returns the original text. Higher `AtomHit.relevance`
means a better match. `distance` gives the vector distance. Either field can
be `None` for operations that do not compute it.

`mem.recall_mmr("chat", text="Alice", k=2, fetch_k=10, lambda_mult=0.5)` selects
diverse results using the stored candidate vectors, without re-embedding
documents. MMR requires a cosine region.

Both endpoints of an edge must be live in the same region. Kind summaries are
bounded pages. Pass `next_after_kind` back as `after_kind` until it is `None`.
`mem.profile(...)` returns recalled atoms together with their induced region-local
edges, and `mem.unlink(...)` removes one exact typed edge.

### Read a page

`fetch` returns live atoms of one kind in ascending ID order. Resume after the
last ID. `newest=True` selects the highest matching IDs and returns them in
ascending order. `fetch_last` returns the match with the highest ID or `None`.

```python
after = None
while page := mem.fetch("chat", "fact", limit=50, after_id=after):
    for atom in page:
        print(atom.id, atom.text)
    after = page[-1].id
```

## Local embedding with KodamaEmbed

`KodamaEmbedder` and `CrossEncoder` run models through
[KodamaEmbed](https://github.com/yp3y5akh0v/kodamaembed) inside the process.
Download the model files once. Each command prints the snapshot directory.

```python
import citadeldb

citadeldb.mcp.pull("e5-large")
citadeldb.mcp.pull("ms-marco-minilm")
```

Use the printed E5 directory to define `embedder` before running the
[memory example](#memory) with a new region.

```python
embedder = citadeldb.KodamaEmbedder("/path/to/e5-large", preset="e5-large")
```

To rerank text matches, set the optional reranker after creating or
attaching the region and before calling `recall`.

```python
mem.set_reranker(citadeldb.CrossEncoder("/path/to/ms-marco-minilm"))
```

`KodamaEmbedder.model_id` binds the model, tokenizer, configuration, preset,
precision, and embedding pipeline revision. These local directories are
user-trusted inputs.

Both classes use the CPU by default. With floating-point precision,
`device="auto"` tries CUDA GPU 0, a discrete Vulkan GPU, then the CPU.
`"cuda"`, `"cuda:N"`, `"vulkan"` and `"vulkan:N"` request a specific GPU
and fail if it cannot load the model. `device_name` reports the device in use.

`KodamaEmbedder(..., precision="quantized")` requires the supported
[INT8 checkpoint for E5-large](https://github.com/yp3y5akh0v/kodamaembed/blob/master/docs/integration.md#exact-int8-checkpoints).
In this mode, `device="auto"` tries CUDA GPU 0 and then the CPU.

## Inspection and model changes

Inspect stored memory without loading an embedder.

```python
maintenance = db.memory_maintenance()
for item in maintenance.inventory():
    print(item.region.name, item.region.model_id, item.live_atoms, item.unavailable)
```

`MemoryMaintenance` can inventory, fetch, verify, and forget existing atoms. It
cannot remember or recall.

When a model changes, `mem.reembed_region("chat", embedder)` recomputes vectors
from stored text while preserving atom IDs and authored edges. Managed similarity
edges are rebuilt. It refuses vector-bearing atoms whose original text was not
stored.

For a provenance-only repair, use
`mem.reclassify_region("chat", embedder.model_id)` and then
`mem.attach_existing_region("chat", embedder)`. Do this only if the model,
artifacts, and encoding settings are exactly those that produced the stored
vectors. Reclassification leaves those vectors unchanged and unverified.

## Forgetting

On encrypted regions, forgetting destroys the key that sealed each erased atom. It
does not erase plaintext already exported or copies of keys held in pre-erasure
backups or snapshots. Plaintext regions do not provide per-atom cryptographic
erasure. Targeted forgetting skips immutable atoms unless `force=True`. Their IDs
appear in `receipt.immutable_skipped`.

```python
receipt = mem.forget("chat", [berlin])
print(receipt.cryptographic_erasure, receipt.algorithm)
# True AES-256-KW(RFC3394)
```

Pass `cascade_dependents=True` to erase the selected atoms together with their
transitive `derived_from` dependents. Without `force=True`, an immutable atom in
that closure rejects the entire cascade. The default remains targeted deletion.

## Agents and LLM clients

### Memory tools

Use the `mem` handle and `chat` region from the [memory example](#memory).

```python
from citadeldb.agent import ToolRegistry

tools = ToolRegistry()
tools.add_mem_recall(mem, "chat")
tools.add_mem_remember(mem, "chat")
for spec in tools.specs():
    print(spec["name"], spec["input_schema"]["required"])
```

Use `tools.register(tool)` for a custom tool with a `name`, `description`,
`input_schema` and `call(args)` method. Reusing a name replaces that entry in
this registry. Passing `tools=tools` to `citadeldb.Agent` transfers the tools
to the agent and leaves the registry empty. The MCP server has its own tools.

### Usage and trace recovery

`LLMClient.complete()` returns a response dictionary whose `usage` can be `None`.
Custom clients should return both `input_tokens` and `output_tokens` as
nonnegative integer counts inside `usage`. Omitted or invalid counts mean usage is
unavailable. Explicit zero counts remain zero. `usage["cost_usd"]` is an optional
estimate. Returning only a string leaves usage unavailable. Callback request
dictionaries include `seed`, with `None` when unset. Replay hashes include this
field.

Agents do not automatically retry LLM requests. A run stops with
`terminated_by == "token_usage_unavailable"` when token accounting is unknown, or
`"cost_usage_unavailable"` when a configured cost cap cannot be checked. A
nonfinite or negative cost cap gives `"invalid_cost_limit"`.

On trace-storage failure, `AgentError.recovery` contains `usage`, `calls`, and
`confirmed_persisted`. Each call retains its request, identities, and response or
provider error. `AgentError.storage_error` holds the original storage exception.
Both attributes are `None` for other agent errors. The confirmed prefix counts
acknowledged writes. A failed write may still have persisted. Reconcile the
retained calls with stored traces before retrying persistence or making new calls.

## MCP

The
[MCP setup guide](https://github.com/yp3y5akh0v/citadel/blob/HEAD/llms-install.md)
covers manual model downloads, plugin-managed setup and client configuration.
Install `citadeldb-mcp` for the standalone server executable.

## License

Apache-2.0
