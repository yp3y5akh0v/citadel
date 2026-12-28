# citadeldb-mem

[Citadel](https://github.com/yp3y5akh0v/citadel) stores typed records (atoms)
and edges in named regions. Use `MemoryEngine` to write and retrieve atoms.
Use `MemoryMaintenance` to inspect or erase stored records without a model.

## Reading atoms

| Method | On success |
| --- | --- |
| `fetch_range` | Up to `limit` live matches in ascending atom ID order |
| `fetch_page` | A page of matches and an optional `next_after_id` |
| `MemoryMaintenance::fetch_edge_keys_between_atoms` | Source, destination and kind for live links within selected IDs in one region, up to the supplied limit |
| `MemoryEngine::fetch_last` | The atom with the highest live ID of a given kind, or `None` |
| `MemoryEngine::recall` | Ranked matches with optional reranking for text queries |
| `MemoryEngine::recall_mmr` | Diverse results from stored candidate vectors in a cosine region |

With `RecallQuery::by_text`, the default ranking combines vector similarity,
keyword match, recency and importance. `RecallQuery::by_embedding` takes a
vector directly and supplies no text for keyword scoring or reranking.
Both exclude superseded atoms from ranking by default.

Build a `FetchQuery` with a limit and optional kind, payload and creation-time
filters. Times are in microseconds. `created_from` is inclusive and
`created_before` is exclusive.

Pass `next_after_id` to `with_after_id` to resume *after* the last returned
ID. A forward page includes a cursor only if another matching atom exists.
`newest()` selects the last matches and returns them in ascending ID order.
Newest and zero-limit pages have no continuation cursor.

Opening an engine adds a missing `(region_id, id)` index to existing plain
and sealed atom tables. Allow for the initial build and additional disk space.
Payload filters can still require scanning a whole region.

Sealed reads verify the keys for the records they use. A successful page
read does not verify the entire region.

`AtomHit` reports `relevance`, `distance` and `graph_depth` separately from
stored `importance` and `confidence`.

## Embeddings and reranking

The default crate has no model runtime. Supply an `Embedder` or enable
`kodama-embed` for `KodamaEmbedder` and `CrossEncoder`. Both use local
[KodamaEmbed](https://github.com/yp3y5akh0v/kodamaembed) models. The
`citadeldb-mcp pull` command downloads verified snapshots. `MockEmbedder`
hashes words into vectors for tests. A remote backend may send text to its
provider. Retrieval requires no generative model.

`Embedder` implementations must implement `embed_with_cancel`. Asymmetric
embedders also override `embed_queries_with_cancel`. Rerankers implement
`rerank_with_cancel`. Check the optional cancellation token between bounded
units of work.

### Devices

| Selection | Runtime |
| --- | --- |
| CPU (default) | Local processor |
| `Cuda(n)` | NVIDIA GPU with compute capability 8.0 or later |
| `Vulkan(Some(n))` | Selected Vulkan 1.3 GPU |
| `Vulkan(None)` | First discrete Vulkan GPU |
| `Auto` | With floating-point precision, try CUDA GPU 0, then discrete Vulkan, then CPU |

A requested device that cannot run the model returns an error.
`device_name()` reports the active device. `Precision::Quantized` requires
the supported `intfloat/e5-large` checkpoint. With this INT8 preset, `Auto`
tries CUDA GPU 0 and then CPU. The INT8 preset cannot run on Vulkan.
See [precision and calibration](https://github.com/yp3y5akh0v/kodamaembed/blob/master/docs/integration.md#precision-selection).

### Changing models

Regions store the embedder identity, dimension and metric. The identity of
`KodamaEmbedder` includes model files, settings and precision. The device
may change. Use `reembed_region` or a new region to change the model.
Use `reclassify_region` only to correct provenance when the model and
vector pipeline are unchanged.

## Inspection and erasure

`MemoryMaintenance` can list, read, verify and forget existing records.
Writing new atoms and ranked recall require `MemoryEngine`.

Encrypted regions authenticate sealed atoms and support erasure by destroying
their keys. Plain regions lack per-atom erasure. Keys in older backups or
snapshots and previously exported plaintext remain usable.

See [memory benchmarks](https://github.com/yp3y5akh0v/citadel/tree/HEAD/crates/citadel-membench)
for the evaluation settings and recorded results.

## License

Apache-2.0
