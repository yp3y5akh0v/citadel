# citadeldb-crewai

Store [CrewAI](https://github.com/crewAIInc/crewAI) memories in an encrypted
[Citadel](https://citadeldb.dev) vault and search them by similarity.
The backend works with both `Crew` and `Memory`.

## Install

```sh
pip install citadeldb-crewai
```

Requires Python 3.10 or later, `citadeldb>=3.0,<4` and `crewai>=1.14.7,<2`. Set
`CITADEL_KEY` to the vault passphrase before running the examples.

## Crew setup

Use the same embedding model as CrewAI. Supply `my_embeddings.embedder` from your
application using the
[Python embedder protocol](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#semantic-embeddings).
Call `use_citadel` before constructing crews that use the default backend.

```python
import os

from citadeldb_crewai import use_citadel
from my_embeddings import embedder

key = os.environ["CITADEL_KEY"]

use_citadel("crew_memory.cdl", key=key, embedder=embedder)
```

Enable memory on the crew.

```python
from crewai import Crew

crew = Crew(agents=[...], tasks=[...], memory=True)
```

`use_citadel` handles CrewAI's default storage, `storage="lancedb"`, and
`storage="citadel"`. Other backend names and LanceDB paths are left unchanged.

To configure one crew, pass the backend directly and skip `use_citadel`.

```python
from crewai import Crew
from crewai.memory.unified_memory import Memory
from citadeldb_crewai import CitadelBackend

backend = CitadelBackend("crew_memory.cdl", key=key, embedder=embedder)
crew = Crew(agents=[...], tasks=[...], memory=Memory(storage=backend))
```

## Direct use

```python
from citadeldb_crewai import CitadelBackend
from crewai.memory.storage.backend import MemoryRecord

backend = CitadelBackend("crew_memory.cdl", key=key, embedder=embedder)

backend.save(
    [
        MemoryRecord(
            content="the deploy failed because the disk was full",
            scope="/team/ops",
            categories=["incident"],
            metadata={"env": "prod"},
            importance=0.9,
        )
    ]
)

embed_query = getattr(embedder, "embed_queries_with_cancel", embedder.embed_with_cancel)
query_embedding = embed_query(["Why did the release break?"], None)[0]
hits = backend.search(query_embedding, scope_prefix="/team", limit=5)
for record, score in hits:
    print(f"{score:.3f}  {record.content}")
```

## Erasure

Deleting a record destroys its key in the live vault. Earlier backups, snapshots
with keys and exported plaintext remain outside that operation.

```python
from datetime import datetime, timedelta, timezone

cutoff = datetime.now(timezone.utc) - timedelta(days=30)

backend.delete(record_ids=["abc123"])  # one record
backend.delete(scope_prefix="/team/ops", categories=["incident"])
backend.delete(scope_prefix="/team", older_than=cutoff)
backend.reset("/users/alice")  # a whole subtree
```

`reset` on a per-user scope destroys the key of every record in that subtree.

## Importance

`MemoryRecord.importance` is retained in the record. Backend `search` returns
vector similarity. CrewAI applies its composite scoring, including importance,
after the storage call.

## Storage and embeddings

CrewAI embeds queries itself and hands the backend a vector, so `search` runs
vector recall plus the scope, category, and metadata predicates the protocol
defines.

One process owns the database file. Create adapters on the same thread with the
same path and passphrase to share it. Give different adapters separate regions.

Supplied vectors are stored as-is. Records without a vector are embedded by the
configured model. An update without a supplied vector preserves the stored vector
when the text is unchanged.

The embedder must expose `dim`, `metric`, and `model_id`, plus
`embed_with_cancel(list[str], cancel_token) -> list[list[float]]`. Asymmetric
models may also provide `embed_queries_with_cancel`. Accept `None` as the token.
Otherwise poll `cancel_token.check()` between bounded batches. Pass the same model
to CrewAI and Citadel so supplied and generated vectors share one space. A cosine
metric is required. Regions persist the model identity and dimension. Switching
models requires re-embedding or a new region.

## License

Apache-2.0
