# Citadel for coding agents

Encrypted local memory for Claude Code and other coding agents. The plugin connects the
[Citadel MCP server](../crates/citadel-mcp) and adds a skill that tells the agent when to
recall, store, correct and forget. Memory stays in an encrypted file on your machine, with
no account and no API key.

## Requirements

Install [uv](https://docs.astral.sh/uv/getting-started/installation/), which provides
`uvx`.

## Claude Code

Run inside a session:

```text
/plugin install citadeldb --marketplace yp3y5akh0v/citadel
```

Claude Code asks for two values:

| Setting | Value |
|---|---|
| Passphrase | Derives the key that encrypts the memory. Reuse the same passphrase to open it again. |
| Memory folder | Where the plugin keeps `memory.cdl` and its companion files. Empty: `.citadel/memory` in your home folder. |

`/plugin configure citadeldb@citadeldb-plugins` changes them later.

## First start

The plugin starts the `citadeldb-mcp` server from PyPI through `uvx`, at the version this
plugin release names.

The first start downloads the embedder `e5-large` and the reranker `ms-marco-minilm`, about
1.4 GB, from `huggingface.co` into `.citadel/models` in your home folder. Each file is
checked against a pinned SHA-256. The session opens at once: the memory tools report the
progress of the download and serve the memory when it finishes. An interrupted download
continues at the next start.

Sessions that use the same memory folder share it: the first session loads the models and
the others join it.

## Examples

| You say | The agent |
|---|---|
| "Remember that this project uses pnpm, not npm." | Stores the fact with `mem_remember`. |
| "What did we decide about the database migration?" | Searches the memory with `mem_recall` and answers from what it finds. |
| "The deploy day moved from Friday to Thursday." | Stores the new fact and links it to the old one as its replacement. |
| "Forget what you stored about the staging server." | Shows the matching memories and, after you confirm, erases them and their keys with `mem_forget`. |

## Other agents

The skill follows the [Agent Skills](https://agentskills.io) format:

```console
npx skills add yp3y5akh0v/citadel
```

Connect the server as the [install guide](../llms-install.md) describes.

## Privacy

Everything the plugin stores stays on your computer.

| What | Where | How long |
|---|---|---|
| The memories you ask it to keep | The memory folder, in a file encrypted with a key derived from your passphrase | Until you forget them or delete the folder |
| The model files | `.citadel/models` in your home folder | Until you delete the folder |

The plugin has no account, no telemetry and no server of its own. Its own network traffic is
two downloads: the server from PyPI (`pypi.org`, `files.pythonhosted.org`) and the model files
from Hugging Face (`huggingface.co`, `*.hf.co`). Each host sees the request for its files under
its own privacy policy.

A memory the agent recalls becomes part of your conversation with the agent, like any file the
agent reads.

Questions and security reports: [issues](https://github.com/yp3y5akh0v/citadel/issues),
[private security report](https://github.com/yp3y5akh0v/citadel/security/advisories/new).

## Update and remove

```console
claude plugin update citadeldb@citadeldb-plugins
claude plugin uninstall citadeldb@citadeldb-plugins
```

Removing the plugin leaves the memory folder and the models in place.
