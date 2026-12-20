# mini-SWE benchmark tasks

Each task is a standalone Rust crate with one planted bug. The harness
copies the crate manifest, source and visible tests into a temporary
directory. The agent may change `src/`. For grading, the harness restores
the original tests, adds the hidden test and runs `cargo test`.

## Task layout

| Path | Contents |
| --- | --- |
| `Cargo.toml` | Independent workspace without dependencies |
| `src/lib.rs` | Source to repair |
| `tests/visible.rs` | Reproducer available to the agent |
| `tests/pass_to_pass.rs` | Regression test that already passes |
| `hidden/hidden.rs` | Held-out test installed as `tests/hidden.rs` for grading |
| `gold/lib.rs` | Reference fix for the self-test |
| `task.json` | Manifest kept outside the agent's working copy |

## Manifest

Set `id` to the directory name and `difficulty` to `easy`, `medium` or
`hard`. Describe the observed failure in `symptom`. The two test lists
contain Cargo test target names.

```json
{
  "id": "binsearch_dup_bound",
  "difficulty": "medium",
  "symptom": "lower_bound should return the index of the first element >= key (the first occurrence when key is present), but with duplicate keys it returns the wrong index.",
  "fail_to_pass": [
    "visible",
    "hidden"
  ],
  "pass_to_pass": [
    "pass_to_pass"
  ]
}
```

## Verify fixtures

```sh
cargo test --locked -p citadeldb-swe --test mini_swe gold_self_test_all_tasks
```

The [self-test](../tests/mini_swe.rs) requires the original crate to compile,
fail at least one `fail_to_pass` test and pass every `pass_to_pass` test.
The reference fix must pass both sets.
