# Contributing to Citadel

Open an issue before starting substantial changes. Report security issues
[privately](SECURITY.md). Target `master` with one logical change per pull
request. Use a short commit subject such as `fix(sql): preserve index order`.

## Build

Use the [pinned toolchain](rust-toolchain.toml) from the repository root.

```sh
rustup toolchain install
cargo build --locked
```

The default build excludes Studio and Python. A full `--workspace` build
includes both.

| Component | Requirements |
| --- | --- |
| Rust | 1.98.0, Clippy, rustfmt and the `wasm32-unknown-unknown` target |
| Python | Python 3.10 or later. Set `PYO3_PYTHON` to the interpreter path if discovery fails. |
| Studio | [Linux system libraries](.github/actions/studio-deps/action.yml) and a hardware or software GPU driver for render tests |
| Website | [Node.js, Zola and release metadata](site/README.md) |

Cargo selects packages by name. Use `-p citadeldb` for `citadel/`,
`-p citadeldb-mem` for `crates/citadel-mem/` and `-p citadeldb-cli` for
the `citadel` executable. See [workspace members](Cargo.toml).

## Checks

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
rustup toolchain install 1.98 --profile minimal
cargo +1.98 check --workspace --locked
cargo test --workspace --locked
```

[CI](.github/workflows/ci.yml) uses [Nextest](https://nexte.st/docs/installation/)
0.9.143 for ordinary integration targets. To reproduce the native test split,
replace the last command above with all three commands below.

```sh
cargo nextest run --workspace --locked --profile ci -E 'kind(test) & not binary(=shots) & not binary(=pg_jsonb_jsonpath)'
cargo test --workspace --locked --lib --bins --test shots --test pg_jsonb_jsonpath
cargo test --workspace --locked --doc
```

- [Nextest settings](.config/nextest.toml) specify zero retries, a ten-minute
  timeout per test and a five-second leak timeout.
- Add a Cargo step for examples or benchmarks marked `test = true` and
  custom test harnesses outside the integration filter.
- Set `CARGO_PROFILE_TEST_DEBUG=full` to inspect variables in a debugger.
  The default test profile retains line tables.
- Markdown-only changes skip the main Rust workflow. The [website workflow](.github/workflows/site.yml)
  checks changes to the root README and `site/`.

### Rust features

Check the features affected by your change. The CI workflow defines the full
provider matrix, advisory checks, WebAssembly builds and Python wheel tests.

```sh
cargo deny --locked check advisories sources
cargo test -p citadeldb-llm --all-features
cargo test -p citadeldb-ai --features claude,openai,ollama,file-tools,command-tool
cargo test -p citadeldb-mcp --no-default-features
cargo check -p citadeldb-wasm --all-targets --target wasm32-unknown-unknown --locked
cargo check -p citadeldb-membench --features openai --bins
```

The `locomo` and `longmemeval` binaries require features. Use `cargo build`
in place of `cargo check` to verify linking.

### Linux

```sh
cargo test --workspace --locked --features citadeldb/io-uring
cargo test --workspace -p citadeldb --test fips --test cipher_selector_retirement --test key_backup --features citadeldb/fips
cargo test -p citadeldb --lib --features fips
```

For io_uring on other hosts, use the [Linux test container](Dockerfile.test).

```sh
docker build -f Dockerfile.test -t citadeldb-test .
docker run --rm --security-opt seccomp=unconfined citadeldb-test
```

### Python and model tests

Use a fresh virtual environment. The commands below use a POSIX shell.

```sh
pip install maturin pytest pytest-asyncio numpy mypy
maturin build --profile dev --out dist
pip install --no-index --find-links dist citadeldb
pytest --strict-config python/tests -q
MYPYPATH=python mypy -p citadeldb
maturin build --profile dev --no-default-features --out dist-lean
pip install --force-reinstall --no-deps --no-index --find-links dist-lean citadeldb
pytest --strict-config python/tests -q
```

On PowerShell, set `$env:MYPYPATH = "python"` before running `mypy -p citadeldb`.
Install the affected [framework adapter](packaging/README.md) against the
local wheel before running its test directory.

Rust model tests require `kodama-embed`, `-- --ignored` and the local model
directories named by each test. They use the CPU unless `CITADEL_TEST_DEVICE`
selects `cuda`, `vulkan` or `auto`. The Python KodamaEmbed model tests use
`CITADEL_EMBEDDER_DIR` for the local e5-large directory.

## Encrypted memory

- Keep atom text in a sealed envelope. A new table, index or cache containing
  that text must preserve the erasure boundary.
- Sidecar key stores overwrite slots in place with `durable::overwrite_in_place`.
  A temporary file and rename can leave earlier bytes behind.
- Keep key material in `Zeroizing` or a type that zeroizes on `Drop`.
- Route destruction through `KeyLifecycleGuard`. Its epoch change prevents
  reuse of decrypted caches from the previous key state.
- Released HKDF info strings are part of the on-disk format. Preserve them.
- Run the [memory integration tests](crates/citadel-mem/tests/it/) for
  `region_erasure`, `per_atom_erasure`, `crash_residue` and `sealed_cache_epoch`
  when changing key handling. Include `reuse_pagination` for read-path changes.
