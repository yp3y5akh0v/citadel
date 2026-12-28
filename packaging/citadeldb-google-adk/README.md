# citadeldb-google-adk

Search past [Google ADK](https://github.com/google/adk-python) sessions with
[Citadel](https://citadeldb.dev). This `BaseMemoryService` implementation
combines keyword and vector search in a local encrypted vault.

## Install

```sh
pip install citadeldb-google-adk
```

Requires Python 3.10 or later, `citadeldb>=3.0,<4` and `google-adk>=2.0,<3`. Set
`CITADEL_KEY` to the vault passphrase before running the examples. Run the `await`
calls in an async function or notebook.

## Memory service

The semantic example uses local e5-large and needs the
[KodamaEmbed model files](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#local-embedding-with-kodamaembed).
Custom models must implement the
[embedder protocol](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#semantic-embeddings).

```python
import os

import citadeldb
from google.adk.runners import Runner
from citadeldb_google_adk import CitadelMemoryService

key = os.environ["CITADEL_KEY"]

memory = CitadelMemoryService(
    "adk_memory.cdl",
    key=key,
    embedder=citadeldb.KodamaEmbedder("/path/to/e5-large", preset="e5-large"),
)

runner = Runner(
    app_name="my_app",
    agent=agent,  # your root agent
    session_service=session_service,  # your session service
    memory_service=memory,
)
```

## Search

Search combines vector similarity, keyword rank, recency, and importance.

```python
await memory.add_session_to_memory(session)  # a Session your Runner already ran

result = await memory.search_memory(
    app_name="my_app", user_id="alice", query="why did the release break?"
)
print(result)
```

## Direct writes

`add_memory` writes memories without a session.

```python
from google.adk.memory.memory_entry import MemoryEntry
from google.genai import types

entry = MemoryEntry(content=types.Content(parts=[types.Part(text="prefers dark mode")]))
await memory.add_memory(app_name="my_app", user_id="alice", memories=[entry])
```

`add_events_to_memory` stores text-bearing events without requiring a whole
session. An event with an existing id replaces that event. Anonymous events are
always appended.

## Erasure

To erase one session, pass the app name, user ID and session ID.

```python
count = memory.forget_session("my_app", "alice", "s-42")
```

To erase all of Alice’s memories in this app, use
`memory.forget_user("my_app", "alice")` instead. Both methods return the
number of records erased. Deletion destroys their keys in the live vault.
Earlier backups, snapshots with keys and exported plaintext are unaffected.

## Storage and embeddings

`add_session_to_memory` replaces the session's stored text-bearing events.
`add_events_to_memory` adds new ids and replaces existing ids.

One process owns the database file. Create adapters on the same thread with the
same path and passphrase to share it. Give different adapters separate regions.

`embedder=` is required. A custom embedder exposes `dim`, `metric`, `model_id`,
and `embed_with_cancel(texts, cancel_token)`. Asymmetric models may also provide
`embed_queries_with_cancel`. Accept `None` as the cancellation token. Otherwise
poll `cancel_token.check()` between bounded batches.

## License

Apache-2.0
