# Connect Citadel to an MCP client

Use the [Claude Code plugin](plugin/README.md) for managed setup. For a
client that starts its own stdio server, use the manual setup below.

## Prepare the server

Install [uv](https://docs.astral.sh/uv/getting-started/installation/)
and confirm the client can run `uvx`. Choose a stable absolute database
path. Supply `CITADEL_KEY` to the server through the client's secret
settings or inherited environment. Keep the passphrase for subsequent opens.

Download the embedder and optional reranker before starting a manual server.

```sh
uvx citadeldb-mcp pull e5-large
uvx citadeldb-mcp pull ms-marco-minilm
```

## Configure the client

Add the following entry to the client's MCP settings. Replace the path
with the vault location. Use escaped backslashes or forward slashes on
Windows. Clients that filter inherited variables must explicitly pass
`CITADEL_KEY` to the server process.

```json
{
  "mcpServers": {
    "citadel": {
      "command": "uvx",
      "args": [
        "citadeldb-mcp",
        "--db", "/absolute/path/to/memory.cdl",
        "--embedder", "e5-large",
        "--reranker", "ms-marco-minilm"
      ]
    }
  }
}
```

- To disable reranking, remove `--reranker` and its value.
- To test without model downloads, use `--embedder mock` in a new region
  and omit the reranker. The mock embedder hashes words into vectors.
- For shared vaults, match the [server settings](crates/citadel-mcp/README.md#shared-vaults)
  across clients.

## Verify persistence

1. In a test vault, call `mem_remember` with `{"text":"Builds use pnpm"}`.
   Save the returned `id`.
2. Reopen the same vault in a new client session. Call `mem_get` with
   `{"ids":[42]}`, replacing `42` with the saved ID. Check the text.
3. Use `mem_recall` to check ranking separately. See the [tool reference](crates/citadel-mcp/README.md#tools)
   for filtering, updates, verification and erasure.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Client cannot start `uvx` | Check the executable path in the client's environment. |
| Passphrase error | Confirm the server received a nonempty `CITADEL_KEY` for this vault. |
| Missing model | Run `uvx citadeldb-mcp pull` with the selected model name under the same account. |
| Managed tools report download progress | Keep the plugin session open until the models load. |
| Missing records after restart | Verify the absolute path, region and returned IDs. |
