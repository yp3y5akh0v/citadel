# citadeldb-ms-agent-framework

Keep [Microsoft Agent Framework](https://github.com/microsoft/agent-framework)
chat history in an encrypted [Citadel](https://citadeldb.dev) vault and
retrieve relevant memories through a context provider.

## Install

```sh
pip install citadeldb-ms-agent-framework
```

Requires Python 3.10 or later, `citadeldb>=3.0,<4` and
`agent-framework-core>=1.13,<2`. Set `CITADEL_KEY` to the vault passphrase before
running the examples. Run the `await` calls in an async function or notebook.

## Providers

| Class | Implements | Use when |
| --- | --- | --- |
| `CitadelHistoryProvider` | `HistoryProvider` | a session must recover its complete transcript |
| `CitadelContextProvider` | `ContextProvider` | an agent should recall relevant facts across sessions |

The context provider performs semantic recall. This example uses local e5-large
and needs the
[KodamaEmbed model files](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#local-embedding-with-kodamaembed).
Custom models must implement the
[embedder protocol](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#semantic-embeddings).

```python
import os

from agent_framework import Agent
import citadeldb
from citadeldb_ms_agent_framework import CitadelContextProvider, CitadelHistoryProvider

key = os.environ["CITADEL_KEY"]

embedder = citadeldb.KodamaEmbedder("/path/to/e5-large", preset="e5-large")

agent = Agent(
    client=chat_client,  # any agent_framework chat client
    context_providers=[
        CitadelHistoryProvider("agent.cdl", key=key, embedder=embedder),
        CitadelContextProvider(
            "agent.cdl", key=key, scope="user-123", embedder=embedder
        ),
    ],
)
```

Create both providers on the same thread with the same path and passphrase to
share the vault.

## Erasure

```python
history = CitadelHistoryProvider("agent.cdl", key=key, embedder=embedder)
memory = CitadelContextProvider(
    "agent.cdl", key=key, scope="user-123", embedder=embedder
)

await history.forget("session-42")  # returns the number erased
await memory.forget()  # this provider's whole scope
```

Clearing a conversation destroys each message's own key and deletes its row.
Pre-erasure backups or snapshots containing keys, and exported plaintext, are
outside that erasure.

## History provider

Implements `get_messages` and `save_messages`. Set `load_messages=False` to store
messages without loading history before a run.

```python
CitadelHistoryProvider(
    "agent.cdl",
    key=key,
    embedder=embedder,
    load_messages=False,
)  # stores, never loads
```

Messages round-trip through the framework's own serialization, so roles, author
names, multi-part contents and `additional_properties` all survive.

## Context provider

Uses Citadel's hybrid recall. `embedder=` is required.

```python
memory = CitadelContextProvider(
    "agent.cdl", key=key, scope="user-123", limit=5, embedder=embedder
)
```

Conversations with the same `scope` can share memories. Erasure applies
within that scope.

Custom embedders expose `dim`, `metric`, `model_id`, and
`embed_with_cancel(texts, cancel_token)`. Accept `None` as the token. Otherwise
poll `cancel_token.check()` between bounded batches. Asymmetric models may also
provide `embed_queries_with_cancel`.

## License

Apache-2.0
