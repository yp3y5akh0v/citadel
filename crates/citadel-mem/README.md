# citadeldb-mem

Encrypted-first memory engine, built on the
[Citadel](https://github.com/yp3y5akh0v/citadel) encrypted embedded database. Stores memory as
regions of typed atoms connected by typed edges. Retrieval combines vector ANN, keyword
matching, recency, and importance, with an optional cross-encoder reranker. Encrypted
regions seal and HMAC-authenticate each atom, support off-disk verification, and forget
atoms by destroying their keys.

Memory storage and retrieval do not require a summarizer or generative LLM. Embeddings
and reranking use the backends selected by the application; a remote backend may send
text to its provider. See [memory benchmarks](https://github.com/yp3y5akh0v/citadel/tree/HEAD/crates/citadel-membench)
for measured configurations and evaluation results.

## Embeddings and retrieval

The default crate has no model runtime. Supply an `Embedder`, or enable `kodama-embed`
for `KodamaEmbedder` and `CrossEncoder`, which run models through
[KodamaEmbed](https://github.com/yp3y5akh0v/kodamaembed). Models must be supplied
locally; the separate `citadeldb-mcp pull` command downloads verified model snapshots.
`MockEmbedder` is a lexical test backend, not semantic recall.

Both run on the processor unless their configuration names another `Device`:
`Cuda(n)` is an NVIDIA GPU of compute capability 8.0 or newer, `Vulkan(Some(n))` a
Vulkan 1.3 GPU and `Vulkan(None)` the first discrete one, and `Auto` takes CUDA GPU 0,
else a discrete Vulkan GPU, else the processor, passing over only a GPU that cannot run
the model. A named device that cannot load the model returns an error. `device_name()`
reports where a loaded model runs. `Precision::Quantized` runs the INT8 preset of
`intfloat/e5-large`, with the same vectors on the processor and on CUDA; KodamaEmbed's
[precision selection](https://github.com/yp3y5akh0v/kodamaembed/blob/master/docs/integration.md#precision-selection)
lists its hardware requirements and calibration cache.

`Embedder` requires `embed_with_cancel`, and `Reranker` requires
`rerank_with_cancel`. Implementations must poll the optional cancellation token during
bounded work. Asymmetric embedders override `embed_queries_with_cancel`.

`MemoryEngine::recall_mmr` selects diverse results from stored candidate vectors in a
cosine region, without re-embedding documents. `AtomHit` exposes optional `relevance`,
`distance`, and `graph_depth` separately from stored `importance` and `confidence`.

Regions persist the embedder's identity, dimension, and metric. Changing the model
requires `reembed_region` or a new region. `reclassify_region` updates provenance only;
use it only when the vector-producing model and pipeline are unchanged. A
`KodamaEmbedder`'s identity covers its files, settings and precision, not its device, so
a region attaches on any device.

## Inspection and erasure

`MemoryMaintenance` inventories, reads, verifies, and forgets existing records without
an embedder. It cannot remember or recall.

Cryptographic erasure applies to encrypted regions and the keys controlled by the live
store. It does not revoke exported plaintext or keys retained in pre-erasure backups or
snapshots. Plaintext regions do not provide per-atom cryptographic erasure.

This crate is part of the Citadel workspace.

## License

Apache-2.0
