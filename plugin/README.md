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

## Other agents

The skill follows the [Agent Skills](https://agentskills.io) format:

```console
npx skills add yp3y5akh0v/citadel
```

Connect the server as the [install guide](../llms-install.md) describes.

## Update and remove

```console
claude plugin update citadeldb@citadeldb-plugins
claude plugin uninstall citadeldb@citadeldb-plugins
```

Removing the plugin leaves the memory folder and the models in place.
