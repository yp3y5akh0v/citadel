# citadeldb-langchain

Keep [LangChain](https://github.com/langchain-ai/langchain) vectors and chat
history in an encrypted [Citadel](https://citadeldb.dev) vault. Use the
vector store and chat history independently or together.

## Install

```sh
pip install citadeldb-langchain
```

Requires Python 3.10 or later, `citadeldb>=3.0,<4` and
`langchain-core>=0.3.22,<2`. Set `CITADEL_KEY` to the vault passphrase before
running the examples.

## Vector store

The example uses `langchain-openai` (`pip install langchain-openai`) and requires
`OPENAI_API_KEY`. Text is sent to the configured embedding provider. Use a local
LangChain `Embeddings` implementation to keep embedding inference local.

```python
import os

from langchain_openai import OpenAIEmbeddings
from citadeldb_langchain import CitadelVectorStore

key = os.environ["CITADEL_KEY"]

store = CitadelVectorStore(OpenAIEmbeddings(), "corpus.cdl", key=key)

store.add_texts(
    ["The deploy failed because the disk was full."],
    ids=["note-1"],
    metadatas=[{"source": "handbook.pdf"}],
)
store.similarity_search("why did the release break?", k=1)

retriever = store.as_retriever(search_kwargs={"k": 4})
```

The width is read from your embedding model on construction, so nothing has to be
configured to match it. Pass `dim=` to skip that probe. Models exposing
`model_id`, `model`, or `model_name` record that identity automatically, in that
order. For a custom embedding without any of those attributes, pass a stable
`model_id=` explicitly. Citadel refuses to guess from the Python class name.

Adding an id that is already stored replaces it, so re-indexing a document does
not duplicate it.

## Filters and MMR

```python
store.similarity_search("Why did the deploy fail?", k=4, filter={"source": "handbook.pdf"})
```

Filters narrow candidates before final top-k selection.

MMR selection runs inside Citadel over the exact vectors stored for the recalled
candidates. Stored vectors do not cross the Python boundary, and the document
embedding model is not run again during search.

```python
retriever = store.as_retriever(
    search_type="mmr",
    search_kwargs={"k": 4, "fetch_k": 20, "lambda_mult": 0.5},
)
```

## Erasure

Every document is sealed under its own key. Deleting destroys that key and removes
the row. Pre-erasure backups or snapshots containing keys, and exported plaintext,
are outside that erasure.

```python
store.delete(["note-1"])
```

`store.delete()` without IDs does nothing. To erase the entire corpus, use
`store.clear()`.

## Chat history

Chat history reads complete sessions by id. This example uses local e5-large and
needs the
[KodamaEmbed model files](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#local-embedding-with-kodamaembed).
Custom models must implement the
[embedder protocol](https://github.com/yp3y5akh0v/citadel/blob/HEAD/python/README.md#semantic-embeddings).

```python
import citadeldb
from citadeldb_langchain import CitadelChatMessageHistory

embedder = citadeldb.KodamaEmbedder("/path/to/e5-large", preset="e5-large")
history = CitadelChatMessageHistory(
    "user-123",
    "chats.cdl",
    key=key,
    embedder=embedder,
)
history.add_user_message("remember my dog is called Mochi")
history.messages
```

Messages round-trip through LangChain's own serialization, so tool calls, block
content and `additional_kwargs` all survive. `clear()` destroys each message's
key, so a cleared conversation is unreadable.

Pass the history to `RunnableWithMessageHistory`.

```python
import citadeldb
from langchain_core.runnables.history import RunnableWithMessageHistory

chain = RunnableWithMessageHistory(
    runnable,  # your chain
    lambda session_id: CitadelChatMessageHistory(
        session_id,
        "chats.cdl",
        key=key,
        embedder=embedder,
    ),
    input_messages_key="input",
    history_messages_key="history",
)
```

## Storage and embeddings

One process owns the database file. Create adapters on the same thread with the
same path and passphrase to share it. Give different adapters separate regions.

A custom chat-history embedder must expose `dim`, `metric`, `model_id`, and
`embed_with_cancel(texts, cancel_token)`. Accept `None` as the token. Otherwise
check it between bounded batches. An asymmetric model can also provide
`embed_queries_with_cancel`.

## License

Apache-2.0
