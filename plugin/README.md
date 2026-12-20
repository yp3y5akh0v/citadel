# Citadel for Claude Code

Give Claude Code persistent memory in a local Citadel vault. The plugin starts
the [Citadel MCP server](../crates/citadel-mcp/README.md) and provides an
[encrypted memory skill](skills/encrypted-memory/SKILL.md) to recall, correct
and forget facts across sessions.

## Install

Install [uv](https://docs.astral.sh/uv/getting-started/installation/)
and run this command in Claude Code.

```text
/plugin install citadeldb --marketplace yp3y5akh0v/citadel
```

| Setting | Purpose |
| --- | --- |
| Passphrase | Required to create and reopen the vault. Keep the same passphrase for an existing vault. |
| Memory folder | Directory for `memory.cdl` and its companion files. Defaults to `~/.citadel/memory`. |

Use `/plugin configure citadeldb@citadeldb-plugins` to change the settings.

## First start

`uvx` runs the server version pinned in [the plugin configuration](.mcp.json).
Managed mode downloads missing `e5-large` and `ms-marco-minilm` files
(about 1.4 GB) to `~/.citadel/models` and checks pinned SHA-256 digests.
Memory tools report progress during setup. Downloads resume on restart.
Sessions using the same folder share the vault and loaded models.

## Storage and privacy

- The plugin requires no Citadel account or model API key. It downloads
  the server from PyPI (`pypi.org`, `files.pythonhosted.org`) and models
  from Hugging Face (`huggingface.co`, `*.hf.co`).
- Recalled content enters the agent conversation and may reach its provider.
- `mem_forget` destroys keys for selected encrypted atoms. Copies in
  conversations, exports and earlier backups may remain accessible.

## Other clients

Follow the [manual MCP setup](../llms-install.md). Clients that support
[Agent Skills](https://agentskills.io) can also install the skill.

```sh
npx skills add yp3y5akh0v/citadel
```

## Update or remove

Choose the command for the operation you need.

```sh
claude plugin update citadeldb@citadeldb-plugins
```

```sh
claude plugin uninstall citadeldb@citadeldb-plugins
```

Uninstalling leaves the vault and model files on disk.

[Issues](https://github.com/yp3y5akh0v/citadel/issues) · [Private security reports](../SECURITY.md)
