# citadeldb-langgraph

Store [LangGraph](https://github.com/langchain-ai/langgraph) items in an
encrypted [Citadel](https://citadeldb.dev) vault. This `BaseStore`
implementation supports namespaces, expiration and semantic search.

## Install

```sh
pip install citadeldb-langgraph
```

Requires Python 3.10 or later, `citadeldb>=3.0,<4`, `langgraph>=0.2.32,<2` and
`langgraph-checkpoint>=2.0.19,<5`. Set `CITADEL_KEY` to the vault passphrase
before running the examples.

## Store

This example requires the local e5-large
[KodamaEmbed model files](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#local-embedding-with-kodamaembed).
Custom models must implement the
[embedder protocol](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#semantic-embeddings).

```python
import os

import citadeldb
from citadeldb_langgraph import CitadelStore

key = os.environ["CITADEL_KEY"]

store = CitadelStore(
    "memory.cdl",
    key=key,
    embedder=citadeldb.KodamaEmbedder("/path/to/e5-large", preset="e5-large"),
)

store.put(("users", "alice"), "profile", {"city": "Berlin", "pet": "Mochi"})
print(store.get(("users", "alice"), "profile").value)
# {'city': 'Berlin', 'pet': 'Mochi'}
```

Supply the store when compiling the graph.

```python
graph = builder.compile(store=store)  # `builder` is your StateGraph
```

## Search

With a query, `search` uses Citadel’s default ranking, which combines vector
similarity, keyword match, recency and importance.

Results are returned in recall order. Ranked `SearchItem.score` values preserve
Citadel's query-specific relevance. Queryless results and unindexed fallback rows
have no score.

```python
store.put(
    ("notes",), "n1", {"text": "the deployment failed because the disk was full"}
)
store.put(("notes",), "n2", {"text": "lunch plans for friday"})

for item in store.search(("notes",), query="why did the release break?", limit=1):
    print(item.key, item.value)
```

`index=False` omits a value from ranked semantic recall, though it can still
appear when filling the requested window. `index=[...]` restricts searchable text
to those JSON paths. Citadel concatenates the selected strings into one vector per
value. Unlike LangGraph's reference store, it does not embed each selected string
separately and max-pool their scores.

## Erasure

Deleting a value destroys its key in the live vault. Earlier backups, snapshots
with keys and exported plaintext remain outside that operation.

```python
store.delete(("users", "alice"), "profile")
```

To erase all non-expired values in the namespace and its subtrees instead,
use `forget_namespace`.

```python
store.forget_namespace(("users", "alice"))  # returns the number of values erased
```

## TTL

```python
store.put(("session",), "token", {"v": 1}, ttl=60.0)  # minutes
store.get(("session",), "token", refresh_ttl=True)  # extends the lifetime
```

A refresh preserves both `created_at` and `updated_at`. Expiration hides a value
from reads. It does not erase its key. Expired values are not included in
`forget_namespace`. Core `Memory.evict(region, EvictionPolicy.expired())` erases
expired, non-immutable atoms across the region, not just one namespace.

## Storage and embeddings

One process owns the database file. Create adapters on the same thread with the
same path and passphrase to share it. Give different adapters separate regions.

`embedder=` is required. A custom embedder exposes `dim`, `metric`, `model_id`,
and `embed_with_cancel(texts, cancel_token)`. `embed_queries_with_cancel` is
optional. Accept `None` as the token and poll `cancel_token.check()` between
bounded batches when present.

A region is pinned to its embedder's width and model id when created. Changing
model means re-embedding from the stored text. `Memory.reembed_region` preserves
atom ids and authored edges, and rebuilds managed similarity edges.

## License

Apache-2.0
