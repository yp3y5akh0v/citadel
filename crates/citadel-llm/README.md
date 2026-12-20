# citadeldb-llm

[Citadel](https://github.com/yp3y5akh0v/citadel) model clients share the
`LLMClient` trait. Use `factory::from_env` for environment settings or
`factory::build` for explicit configuration.

## Features

| Feature | Provides |
| --- | --- |
| `claude`, `openai`, `ollama`, `gemini` | Native HTTP backends |
| `test-util` | Scripted, capturing and storm test clients |

## Usage and identity

`CompletionResponse.usage` is an `Option<TokenUsage>`. `None` means a full
count was unavailable. `Some` with zero counts means the provider reported
zero. The message and finish reason survive in both cases. The optional
`cost_usd` estimate can be missing even with known counts.

`ClientRequestIdentity` contains non-secret identity data. `canonical_json`
and `request_hash` include the request seed, encoded as `null` when unset.

## Environment

`factory::from_env(prefix, default_provider, default_model)` reads the
following variables.

| Variable | Applies to | Effect |
| --- | --- | --- |
| `{prefix}_PROVIDER` | all | Provider name, default `default_provider` |
| `{prefix}_MODEL` | all | Model ID, default `default_model` |
| `ANTHROPIC_API_KEY` | `claude` | Required |
| `OPENAI_API_KEY` | `openai` | Required |
| `GEMINI_API_KEY` | `gemini` | Required |
| `OPENAI_BASE_URL` | `openai` | Endpoint, default `https://api.openai.com/v1` |
| `OLLAMA_BASE_URL` | `ollama` | Endpoint, default `http://localhost:11434/v1` |
| `CITADEL_GEMINI_REASONING_EFFORT` | `gemini` | Reasoning effort, omitted when unset |
| `CITADEL_AI_LLM_TIMEOUT_SECS` | HTTP backends | Receive budget in seconds, default 120. Send and global deadlines derive from it |

`ollama` needs no key. `factory::from_env_with_timeouts` and
`factory::build_with_timeouts` take deadlines directly and ignore
`CITADEL_AI_LLM_TIMEOUT_SECS`.

## License

Apache-2.0
