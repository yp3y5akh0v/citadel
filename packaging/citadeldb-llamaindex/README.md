# citadeldb-llamaindex

Store [LlamaIndex](https://github.com/run-llama/llama_index) nodes in an encrypted
[Citadel](https://citadeldb.dev) vault. Search by vector similarity and filter
the results by metadata.

## Install

```sh
pip install citadeldb-llamaindex
```

Requires Python 3.10 or later, `citadeldb>=3.0,<4` and
`llama-index-core>=0.13.1,<0.15`. Set `CITADEL_KEY` to the vault passphrase before
running the examples.

## Vector store

Install `llama-index-embeddings-openai` and set `OPENAI_API_KEY` for this example.
The configured provider receives document and query text.

```python
import os

from llama_index.core import Document, StorageContext, VectorStoreIndex
from llama_index.embeddings.openai import OpenAIEmbedding
from citadeldb_llamaindex import CitadelVectorStore

key = os.environ["CITADEL_KEY"]

embed_model = OpenAIEmbedding(model="text-embedding-3-small")
store = CitadelVectorStore(
    "corpus.cdl",
    key=key,
    embed_model=embed_model,
    dim=1536,
)
documents = [Document(
    id_="doc-42",
    text="the deployment failed because the disk was full",
    metadata={"year": 2026},
)]

index = VectorStoreIndex.from_documents(
    documents,
    storage_context=StorageContext.from_defaults(vector_store=store),
    embed_model=embed_model,
)

index.as_retriever(similarity_top_k=1).retrieve("why did the release break?")
```

Set `dim` to the model dimension. Use 1536 for OpenAI `text-embedding-3-small`,
3072 for `text-embedding-3-large`, 1024 for `e5-large`. Models exposing
`model_id`, `model_name`, or `model` record that identity automatically, in that
order. For a custom model without any of those attributes, pass a stable
`model_id=` explicitly. Citadel refuses to guess from the Python class name.

## Filters

Metadata filters, `node_ids`, and `doc_ids` restrict candidates before final top-k
selection.

String equality under a top-level `AND` is passed to Citadel as a payload filter.
Other predicates filter ranked candidates. The search window expands until
`similarity_top_k` matches survive or the region is exhausted.

```python
from llama_index.core.vector_stores.types import (
    FilterOperator,
    MetadataFilter,
    MetadataFilters,
)

index.as_retriever(
    filters=MetadataFilters(
        filters=[
            MetadataFilter(key="year", value=2026, operator=FilterOperator.EQ),
        ]
    )
).retrieve("why did the release break?")
```

Leaf operators use LlamaIndex's filter evaluator. The adapter handles `AND`, `OR`,
and `NOT`, including `NOT` on versions whose evaluator does not implement it.

## Erasure

Every node is sealed under its own key. Deleting destroys that key and removes the
row. Pre-erasure backups or snapshots containing keys, and exported plaintext, are
outside that erasure.

```python
index.delete_ref_doc("doc-42")  # every node from this document
```

To delete the document’s nodes directly from the store and get the number
erased, use `store.forget_document("doc-42")` instead. `store.clear()`
erases the entire corpus.

## Storage and embeddings

Supplied vectors are stored as-is. Nodes without a vector use the required
`embed_model`. Pass the same model to the index and store. If the embedder
does not expose a specific `model_id`, `model_name` or `model`, pass a stable
`model_id` to `CitadelVectorStore`.

The node is stored whole, minus its text, which is kept once as the atom's
searchable content and restored on read. Metadata, relationships and node type all
round-trip.

One process owns the database file. Create adapters on the same thread with the
same path and passphrase to share it. Give different adapters separate regions.

## License

Apache-2.0
