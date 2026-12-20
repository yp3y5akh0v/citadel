# citadeldb-membench

Benchmark runners for the [Citadel memory engine](../citadel-mem/README.md).

| Benchmark | Default region | Scored output |
| --- | --- | --- |
| LoCoMo | Encrypted | Answer scores from the configured reader and judge, plus per-question audits |
| LongMemEval | Plain | `hypotheses.jsonl` for external scoring with the official evaluator |

[Recorded results](RESULTS.md) · [LongMemEval runbook](RUNBOOK.md) ·
[PowerShell launcher](run.ps1)

## Build and run

Run from the repository root with PowerShell 7 or later. Set `OPENAI_KEY_FILE` to
a private key file for the hosted example. Scored runs send rendered context to
the selected provider and may incur charges.

```powershell
cargo build --locked --release -p citadeldb-membench --features openai --bins
./crates/citadel-membench/run.ps1 -Benchmark locomo -Mode scored -Label baseline `
  -Dataset ./data/locomo10.json -EmbedderDir ./models/e5-large `
  -RerankDir ./models/ms-marco-minilm
```

| Option | Effect |
| --- | --- |
| `-Mode dry-run` | Validate the dataset without loading models |
| `-Mode retrieval-diag` | Measure evidence retrieval without reader or judge calls |
| `-Device` | Use `cpu` (default), `auto`, `cuda[:N]` or `vulkan[:N]` |
| `-Precision quantized` | Select the e5-large INT8 preset |
| `-Encrypted $true` | Use an encrypted region with per-atom keys |
| `-DbPath` | Retain or validate a corpus for scored runs and LongMemEval retrieval diagnostics |

The launcher creates a separate run directory. Progress goes to stderr and
`run.log`. It saves stdout separately. Audits record the memories actually sent to
the reader. Compare retrieval coverage separately from answer accuracy.

## Temporal context

Add `-TemporalGlosses` to a scored run to enable `conservative-session-v2`
(default: off). The renderer appends calendar dates to supported English relative
expressions using the session date. A session dated 6 October 2022 renders
`Yesterday` as `Yesterday (5 October 2022)`. It preserves the original dialogue,
speaker attribution and image metadata. Stored text and retrieval are unchanged.

The policy handles literal day references, last/this/next month or year, and
counted days/weeks/months/years ago. Weeks ago use an approximate date (`around`).
Months and years retain that precision. Ambiguous periods such as `last week` and
`this weekend` remain unchanged. It skips quoted text, code and expressions after
a recognized date anchor in the same sentence. Supported expressions are assumed
to refer to their session. These lexical checks do not resolve every narrative or
reported-speech anchor. The flag and policy are recorded in the run audits.

## Requests and failure records

Reader and judge requests use temperature 0 and seed 1. The seed is part of
request identity. Hosted outputs can still vary between runs. Audits record
request hashes, rendered atom IDs, finish reasons and individual attempts. With
`-Agentic`, invalid or truncated extraction output fails explicitly. Only the
protocol's `NOT_ENUMERATION` response selects the ordinary reader.

The launcher writes question completion and failure records to
`audit.json.events.jsonl` for LoCoMo and `hypotheses.jsonl.events.jsonl` for
LongMemEval. A failed run exits nonzero and retains completed questions and
available call records. Missing usage remains unknown. Reported token totals and
estimated costs are not billing receipts. A later failure event for the same
question replaces its earlier completion event for accounting.

## Verification

```powershell
cargo test -p citadeldb-membench --locked
cargo test -p citadeldb-membench --features openai --all-targets --locked
pwsh -File crates/citadel-membench/tests/launcher.ps1
pwsh -File crates/citadel-membench/tests/launcher-progress.ps1
pwsh -File crates/citadel-membench/tests/audit-scripts.ps1
```

## License

Apache-2.0
