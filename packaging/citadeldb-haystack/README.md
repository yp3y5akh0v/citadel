# citadeldb-haystack

Store [Haystack](https://github.com/deepset-ai/haystack) documents in an
encrypted [Citadel](https://citadeldb.dev) vault. This `DocumentStore`
supports vector search and metadata filters.

## Install

```sh
pip install citadeldb-haystack
```

Requires Python 3.10 or later, `citadeldb>=3.0,<4` and `haystack-ai>=2.9,<4`.

## Document store

The example uses Haystack’s [Sentence Transformers integration](https://docs.haystack.deepset.ai/docs/sentencetransformerstextembedder)
on Python 3.11 or later. The model downloads on first use and runs locally.

```sh
pip install sentence-transformers-haystack
```

Set `CITADEL_KEY` to the vault passphrase.

```python
from haystack import Document
from haystack.utils import Secret
from haystack_integrations.components.embedders.sentence_transformers import (
    SentenceTransformersTextEmbedder,
)

from citadeldb_haystack import CitadelDocumentStore

embedder = SentenceTransformersTextEmbedder(model="sentence-transformers/all-mpnet-base-v2")
store = CitadelDocumentStore(
    "corpus.cdl",
    Secret.from_env_var("CITADEL_KEY"),
    embedder=embedder,
    dim=768,
    embedding_similarity_function="cosine",
)
store.write_documents([
    Document(id="d1", content="The deployment failed because the disk was full.",
             meta={"chapter": "intro"}),
])
store.filter_documents({"field": "meta.chapter", "operator": "==", "value": "intro"})
```

`dim` defaults to 768 and must match your embedding model.
`embedding_similarity_function` is `"cosine"` or `"dot_product"` and is persisted
with the store. It defaults to Haystack's `"dot_product"`. Choose `"cosine"`
explicitly when that is what produced the supplied vectors. Embedders exposing
`model_id`, `model`, or `model_name` record that identity automatically, in that
order. For a custom component without any of those attributes, pass a stable
`model_id=` explicitly. Citadel refuses to guess from the Python class name.

`DuplicatePolicy.NONE` maps to `FAIL` and rejects duplicate IDs.

## Pipeline serialization

`Secret.from_env_var` serializes the variable name so a saved pipeline can load
the key from its environment. A literal passphrase cannot be serialized.

```python
settings = store.to_dict()
```

## Retrieval

```python
embedder.warm_up()
query_embedding = embedder.run(text="Why did the release break?")["embedding"]

store.embedding_retrieval(
    query_embedding,
    top_k=5,
    filters={"field": "meta.chapter", "operator": "==", "value": "intro"},
    scale_score=False,
    return_embedding=False,
)
```

Filters use Haystack's evaluator. Top-level `AND` string equalities, including
nested paths such as `meta.person.name`, are passed to Citadel as payload filters.
Other predicates filter ranked candidates. The search window expands until `top_k`
matches survive or the region is exhausted.

## Erasure

Every document is sealed under its own key. Deleting destroys that key and removes
the row. Pre-erasure backups or snapshots containing keys, and exported plaintext,
are outside that erasure.

```python
store.delete_documents(["d1"])
```

To erase all documents in the store, use `store.delete_all()`. It returns
the number erased.

## Storage and embeddings

The store requires a Haystack text embedder. Documents that arrive without a
vector are embedded with it, while vectors already supplied by the pipeline are
stored as-is. Pass the same model to the pipeline and store so both paths remain
in one vector space. The store warms the embedder lazily before its first model
call and includes its configuration in pipeline serialization.

One process owns the database file. Create adapters on the same thread with the
same path and passphrase to share it. Give different adapters separate regions.

## License

Apache-2.0
