# citadeldb-strands-agents

Save [Strands Agents](https://strandsagents.com/) sessions, agent state and
messages in an encrypted [Citadel](https://citadeldb.dev) vault. The package
provides a session manager and a session repository.

## Install

```sh
pip install citadeldb-strands-agents
```

Requires Python 3.10 or later, `citadeldb>=3.0,<4` and `strands-agents>=1.15,<2`.
Set `CITADEL_KEY` to the vault passphrase before running the examples.

## Session manager

The manager reads sessions by key. It has no semantic-recall method. This example
uses local e5-large and needs the
[KodamaEmbed model files](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#local-embedding-with-kodamaembed).
Custom models must implement the
[embedder protocol](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#semantic-embeddings).

```python
import os

import citadeldb
from strands import Agent
from citadeldb_strands_agents import CitadelSessionManager

key = os.environ["CITADEL_KEY"]

sessions = CitadelSessionManager(
    "user-123",
    "sessions.cdl",
    key=key,
    embedder=citadeldb.KodamaEmbedder("/path/to/e5-large", preset="e5-large"),
)
agent = Agent(session_manager=sessions)
```

Implements `SessionRepository` and inherits `RepositorySessionManager`.

## Redaction

For a valid `redact_message`, the adapter destroys the original record's key and
stores the redaction as the replacement message. Ordinary updates store the
supplied message.

Redactions must include `role` and `content`. `{}` is not a valid message.

## Erasure

```python
sessions.forget_session("user-123")  # returns the number of records erased
```

Strands has no delete in its repository protocol. This destroys the session, its
agents and every message key. Pre-erasure backups or snapshots containing keys,
and exported plaintext, are outside that erasure.

## Storage and embeddings

Messages keep their conversation index when edited, so an earlier turn
stays in its original position.

One process owns the database file. Create adapters on the same thread with the
same path and passphrase to share it. Give different adapters separate regions.

`embedder=` is required. Custom embedders expose `dim`, `metric`, `model_id`, and
`embed_with_cancel(texts, cancel_token)`. Accept `None` as the token. Otherwise
poll `cancel_token.check()` between bounded batches.

## License

Apache-2.0
