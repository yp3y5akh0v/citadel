# LongMemEval runbook

Run from the repository root with PowerShell 7 or later. The examples use
the full-haystack split. Report runs with `longmemeval_oracle.json`
separately because they supply oracle context.

## Prerequisites

- Use `longmemeval_s_cleaned.json` and local e5-large files. The
  `ms-marco-minilm` reranker is optional.
- For scored runs, supply the reader's credentials. For the OpenAI example,
  set `OPENAI_KEY_FILE` to a file outside the repository. Keep credentials
  out of logs. Hosted inference sends the selected text to the provider.
- For official judging, use the LongMemEval evaluation scripts, a Python
  environment with `openai`, `backoff`, `tqdm` and `numpy`, and
  `OPENAI_API_KEY` in the evaluator environment.

## Build

```powershell
cargo build --locked --release -p citadeldb-membench --features openai --bins
```

## Validate the dataset

Replace the sample paths with local paths. Validation needs no model or API key.

```powershell
$runner = "./crates/citadel-membench/run.ps1"
$dataset = "./data/longmemeval_s_cleaned.json"
& $runner -Benchmark longmemeval -Mode dry-run -Label check -Dataset $dataset
```

## Retrieval diagnostic

```powershell
$models = @{
    Benchmark = "longmemeval"
    Dataset = $dataset
    EmbedderDir = "./models/e5-large"
    RerankDir = "./models/ms-marco-minilm"
}
& $runner @models -Mode retrieval-diag -Label retrieval
```

The diagnostic compares the default and semantic-only profiles before
reader rendering. It measures whether any or all annotated sessions
(`answer_session_ids`) and turns (`has_answer`) occur within the first
`min(10, k)`, `min(30, k)` and `k` results. The default `k` is 50. Leave
neighbor expansion disabled. This step makes no reader or judge calls.

## Generate hypotheses

Reuse the variables above. Omit `RerankDir` from the settings to disable
cross-encoder reranking when `CITADEL_RERANKER_DIR` is also unset.

```powershell
& $runner @models -Mode scored -Label baseline -Reader gpt-4o
```

The launcher creates a run directory with `hypotheses.jsonl`,
`audit.jsonl` and `run.log`. Each question has its own memory region.
The runner flushes completed predictions in completion order. The official
evaluator joins on `question_id`. Require the complete question set before
reporting a full benchmark score.

### Reader prompt

[`build_reader_prompt`](src/benchmarks/longmemeval/prompts.rs) uses a
single user message with the retrieved chats ordered by date, the question
date and the step-by-step answer instruction. Question types, gold answers
and `has_answer` stay out of the prompt. LongMemEval fixes the conversation
order. The `-ReaderOrder` option applies only to LoCoMo.

The default reader is `gpt-4o` with an 800-token output limit. Estimated
input tokens do not enforce an input cap. Retain the audit with the model,
retrieval settings, input order and usage.

## Official scoring

Set `$evaluation` to the official repository's `src/evaluation` directory
and `$out` to the generated predictions. The following commands use the
active Python environment.

```powershell
$env:PYTHONUTF8 = "1"
$evaluation = "../LongMemEval/src/evaluation"
$out = "./path/to/run/hypotheses.jsonl"
python "$evaluation/evaluate_qa.py" gpt-4o $out $dataset
python "$evaluation/print_qa_metrics.py" "$out.eval-results-gpt-4o" $dataset
```

Record the judge, per-type accuracy, task average, overall accuracy and
abstention accuracy.

## Reuse a persisted DB

Pass `-DbPath ./data/longmemeval.cdl` for a scored or retrieval run.
The first run creates the database and ingests the selected haystacks.
Subsequent runs check the live turns, encryption mode and embedder identity
before reusing vectors. Missing, changed or extra turns fail validation.
Use a new path to rebuild. Older stores without `session_occurrence`
metadata must be rebuilt to distinguish repeated session IDs.

Keep the database and all its sidecar files together. A missing region key
store can cause `RegionForgotten` on attachment. For LoCoMo, persisted
databases are supported only in scored mode.

## Direct binary configuration

These options apply to the native LongMemEval executable. Use the
[launcher parameters](run.ps1) when running through PowerShell.

| Variable | Purpose |
| --- | --- |
| `CITADEL_LONGMEMEVAL_DATASET` | Dataset path when no positional path is supplied |
| `CITADEL_LONGMEMEVAL_MODE` | `scored` (default), `retrieval-diag` or `dry-run` |
| `CITADEL_LONGMEMEVAL_MAX_SAMPLES` | Positive question limit |
| `CITADEL_LONGMEMEVAL_ONLY_QIDS` | File with one question ID per line |
| `CITADEL_EMBEDDER_DIR` | Local model directory |
| `CITADEL_LONGMEMEVAL_EMBEDDER` | `e5-large` (default), `e5-large-v2`, `bge-small`, `bge-base`, `bge-large`, `minilm`, `granite-r2`, `arctic` or `modernbert-embed` |
| `CITADEL_LONGMEMEVAL_DEVICE` | `cpu` (default), `auto`, `cuda[:N]` or `vulkan[:N]` |
| `CITADEL_LONGMEMEVAL_PRECISION` | `float` (default) or `quantized` for e5-large. A change in precision changes model identity. |
| `CITADEL_RERANKER_DIR` | Optional local cross-encoder directory |
| `CITADEL_LONGMEMEVAL_RERANK_STRATEGY` | `rrf` (default) or `replace` |
| `CITADEL_LONGMEMEVAL_TOP_K` | Recall depth, default 50 |
| `CITADEL_LONGMEMEVAL_ENCRYPTED` | Set to `true` for encrypted regions, default `false` |
| `CITADEL_LONGMEMEVAL_DB_PATH` | Database path for reuse with the same settings |
| `CITADEL_LONGMEMEVAL_READER_PROVIDER` | Provider, default `openai` |
| `CITADEL_LONGMEMEVAL_READER_MODEL` | Reader model, default `gpt-4o` |
| `CITADEL_LONGMEMEVAL_READER_CONCURRENCY` | Concurrent reader requests, default 3 |
| `CITADEL_LONGMEMEVAL_READER_TPM` | Reader tokens per minute, model-dependent default |
| `CITADEL_MEMBENCH_MAX_TOKENS` | Reader output limit, default 800 |
| `CITADEL_LONGMEMEVAL_OUT` | New prediction JSONL file |
| `CITADEL_LONGMEMEVAL_AUDIT_PATH` | Optional new audit JSONL file |

## Verification

```sh
cargo fmt --all --check
cargo clippy -p citadeldb-membench --features openai --all-targets -- -D warnings
cargo test --locked -p citadeldb-membench
```

See the [launcher and audit checks](README.md#verification) for the full test list.
