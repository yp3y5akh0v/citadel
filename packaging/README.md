# Citadel packages

## Agent framework adapters

All adapters require Python 3.10 or later and `citadeldb>=3.0,<4`. Each
package guide lists its framework dependencies and examples. Text queries
use hybrid recall where supported. Vector stores use embeddings from the
configured framework.

Deleting a record destroys its key in the live encrypted region. Copies
of keys in backups or snapshots and exported plaintext are unaffected.

| Framework | Package | Implements | Source |
| --- | --- | --- | --- |
| [LangGraph](https://github.com/langchain-ai/langgraph) | [`citadeldb-langgraph`](https://pypi.org/project/citadeldb-langgraph/) | `langgraph.store.base.BaseStore` | [`citadeldb-langgraph/`](citadeldb-langgraph) |
| [CrewAI](https://github.com/crewAIInc/crewAI) | [`citadeldb-crewai`](https://pypi.org/project/citadeldb-crewai/) | `crewai.memory.storage.backend.StorageBackend` | [`citadeldb-crewai/`](citadeldb-crewai) |
| [OpenAI Agents SDK](https://github.com/openai/openai-agents-python) | [`citadeldb-openai-agents`](https://pypi.org/project/citadeldb-openai-agents/) | `agents.memory.session.Session` | [`citadeldb-openai-agents/`](citadeldb-openai-agents) |
| [Google ADK](https://github.com/google/adk-python) | [`citadeldb-google-adk`](https://pypi.org/project/citadeldb-google-adk/) | `google.adk.memory.BaseMemoryService` | [`citadeldb-google-adk/`](citadeldb-google-adk) |
| [LlamaIndex](https://github.com/run-llama/llama_index) | [`citadeldb-llamaindex`](https://pypi.org/project/citadeldb-llamaindex/) | `llama_index.core.vector_stores.BasePydanticVectorStore` | [`citadeldb-llamaindex/`](citadeldb-llamaindex) |
| [LangChain](https://github.com/langchain-ai/langchain) | [`citadeldb-langchain`](https://pypi.org/project/citadeldb-langchain/) | `langchain_core.vectorstores.VectorStore`, `langchain_core.chat_history.BaseChatMessageHistory` | [`citadeldb-langchain/`](citadeldb-langchain) |
| [Haystack](https://github.com/deepset-ai/haystack) | [`citadeldb-haystack`](https://pypi.org/project/citadeldb-haystack/) | `haystack.document_stores.types.DocumentStore` | [`citadeldb-haystack/`](citadeldb-haystack) |
| [Microsoft Agent Framework](https://github.com/microsoft/agent-framework) | [`citadeldb-ms-agent-framework`](https://pypi.org/project/citadeldb-ms-agent-framework/) | `agent_framework.HistoryProvider`, `agent_framework.ContextProvider` | [`citadeldb-ms-agent-framework/`](citadeldb-ms-agent-framework) |
| [Strands Agents](https://github.com/strands-agents/harness-sdk) | [`citadeldb-strands-agents`](https://pypi.org/project/citadeldb-strands-agents/) | `strands.session.SessionRepository` | [`citadeldb-strands-agents/`](citadeldb-strands-agents) |

## MCP server

[`citadeldb-mcp`](https://pypi.org/project/citadeldb-mcp/) is registered as
`dev.citadeldb/mcp`. See [client setup](../llms-install.md) and the
[tool reference](../crates/citadel-mcp/README.md#tools).

## Sharing one database

Adapters constructed on the same thread can share one encrypted database through
`citadeldb.connect`. Set `CITADEL_KEY` to the shared passphrase. Use a separate region for each adapter.

```python
import os

import citadeldb
from citadeldb_langgraph import CitadelStore
from citadeldb_openai_agents import CitadelSession

PATH, KEY = "agent.cdl", os.environ["CITADEL_KEY"]
EMB = citadeldb.KodamaEmbedder("/path/to/e5-large", preset="e5-large")

store = CitadelStore(PATH, key=KEY, embedder=EMB)
session = CitadelSession(
    "user-123", db_path=PATH, key=KEY, embedder=EMB
)
```

This example needs the [KodamaEmbed model files](../python/README.md#local-embedding-with-kodamaembed).
Any other embedder works through the [embedder protocol](../python/README.md#semantic-embeddings).
Use the same model identity and encoding settings each time a region is reopened.

The default regions above are `store` and `sessions`. Regions belong to one adapter
family. Record schemas are not interchangeable. Closing one handle leaves other
holders usable. A memory engine or live query can keep the file locked after
the last database handle closes.

### Connection sharing

| Second open | Result |
| --- | --- |
| Same thread, same terms | Another handle to the same database |
| Wrong passphrase | `EncryptionError`, as on a first open |
| Different `region_keys`, any `options`, or `create=True` | `ProgrammingError` |
| Another thread, while a database handle is still open | `ProgrammingError` |
| Another thread, once every database handle has closed | The new thread can open the file |
| Another OS process | `OperationalError` |

Connections belong to their opening thread. The shared `Memory` engine can be passed
to worker threads.

## Desktop installers

Citadel Studio is packaged for Linux, macOS, and Windows.
[Download Citadel Studio](https://citadeldb.dev/download/#studio) for the current release.

| Platform | Installer | Architecture |
| --- | --- | --- |
| Linux | `.AppImage` | x86_64 |
| macOS | `.dmg` | Apple Silicon or Intel |
| Windows | `.msi` | x86_64 |

The macOS app has an ad hoc signature and lacks Developer ID signing and notarization. The DMG is unsigned.
Gatekeeper may require **Open Anyway** in **System Settings > Privacy & Security**.
The Windows installer and executable are unsigned. SmartScreen may warn or block
installation. Organization security policies may also prevent installation.

The release workflow produces `.sha256` checksum files and GitHub build-provenance attestations.
These do not replace OS publisher signing or suppress its warnings. Replace the sample filename with the downloaded installer.

```sh
gh attestation verify installer.msi --repo yp3y5akh0v/citadel
```

Installers include the project license and applicable third-party notices.
See [third-party licenses](licenses/THIRD_PARTY_LICENSES.html).
