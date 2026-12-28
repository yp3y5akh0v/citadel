# citadeldb-ai

ReAct and Reflexion agent loop with a tool registry, persistent memory,
plan caching and limits on steps, tokens, elapsed time and cost.

| Crate | Purpose |
| --- | --- |
| [`citadeldb-llm`](https://crates.io/crates/citadeldb-llm) | `LLMClient` and provider backends |
| [`citadeldb-mem`](https://crates.io/crates/citadeldb-mem) | Encrypted memory |
| [`citadeldb-mcp`](https://crates.io/crates/citadeldb-mcp) | Standalone memory server for MCP clients |

## Memory tools

Register `MemRecallTool` and `MemRememberTool` in a `ToolRegistry` to let
an agent search and write a region. Both take an `Arc<MemoryEngine>` and
a region name. Registering a tool under an existing name replaces that
entry in the registry. Use `ToolRegistry::specs()` for the input schemas.

The MCP server has its own definitions for `mem_recall` and `mem_remember`.
For example, the MCP schema for `mem_recall` includes a `weights` override
that the agent’s tool schema omits.

## Budgets

`AgentBudget::check` returns `Result<(), BudgetStop>`. An error distinguishes
an exceeded limit from unavailable usage or an invalid setting.
`BudgetUsage.tokens` and `cost_usd` are optional cumulative totals.

- Missing token counts stop the run with `TerminatedBy::BudgetUnavailable`.
- Missing cost stops the run when a cost limit is set. The limit must be
  finite and nonnegative.
- The agent does not automatically retry LLM requests.

## Trace recovery

If recording an LLM trace fails, `AgentError::TracePersistence` retains the
affected calls' requests, identities, responses or provider errors, cumulative
usage, and the storage error. Its `confirmed_persisted` field counts the prefix of
acknowledged writes. The failed write may also have persisted, so reconcile the
retained calls with stored traces before retrying persistence or making new calls.

## License

Apache-2.0
