# Connect an agent to Citadel

Citadel runs as a local MCP server over standard input and output. To test
persistence without downloading a model, use a fresh vault with the `mock`
embedder. This mode supports keyword search.

## Configure a client

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) and make
sure the client can run `uvx`. Supply `CITADEL_KEY` to the server through the
client's secret settings or inherited environment. Keep the passphrase out of
chat and configuration files.

For clients that use `mcpServers`, add this entry and replace the database path
with an absolute path on your machine. On Windows, forward slashes work.

```json
{
  "mcpServers": {
    "citadel": {
      "command": "uvx",
      "args": ["citadeldb-mcp", "--db", "/absolute/path/to/test.cdl", "--embedder", "mock"]
    }
  }
}
```

## Check persistence

1. Call `mem_remember` with `{"text":"Backups run on Fridays"}`. Save the returned `id`.
2. Stop and restart the server with the same vault path and passphrase.
3. Call `mem_get` with `{"ids":[42]}`, replacing `42` with the saved ID. Check that the returned text is `Backups run on Fridays`.

## Enable semantic search

Download the model under the account that runs the server.

```sh
uvx citadeldb-mcp pull e5-large
```

Use a new vault path and replace `mock` with `e5-large`. Keep the same embedding
model when reopening a region. See the [MCP setup guide](https://raw.githubusercontent.com/yp3y5akh0v/citadel/stable/llms-install.md)
for reranking and troubleshooting, or browse the [tools and Python adapters](https://citadeldb.dev/integrations/).
