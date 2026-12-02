# Citadel for coding agents

Encrypted local memory for Claude Code and other coding agents. The plugin connects the
[Citadel MCP server](../crates/citadel-mcp) and adds a skill that tells the agent when to
recall, store, correct and forget. Memory stays in an encrypted file on your machine, with
no account and no API key.

## Requirements

Install [uv](https://docs.astral.sh/uv/getting-started/installation/), which provides
`uvx`, and pull the embedder and the reranker once:

```console
uvx citadeldb-mcp pull e5-large
uvx citadeldb-mcp pull ms-marco-minilm
```

## Claude Code

Run inside a session:

```text
/plugin install citadeldb --marketplace yp3y5akh0v/citadel
```

Claude Code asks for two values:

| Setting | Value |
|---|---|
| Passphrase | Derives the key that encrypts the memory. Reuse the same passphrase to open it again. |
| Memory folder | An existing folder. The plugin keeps `memory.cdl` and its companion files there. |

`/plugin configure citadeldb@citadeldb-plugins` changes them later.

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

Removing the plugin leaves the memory folder in place.
