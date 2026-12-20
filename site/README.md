# Citadel website

Run the commands from the repository root with Node.js 20 or later and
Zola 0.22.1. The [website workflow](../.github/workflows/site.yml) pins the
Zola build.

## Release metadata

Generate `site/data/release.json` from published GitHub assets before the
first build and after a release. This step requires GitHub CLI authenticated
through `gh auth login` or `GH_TOKEN`.

```sh
node site/scripts/release.cjs
```

## Check and preview

```sh
node --test site/tests/*.test.cjs
zola --root site check --skip-external-links
zola --root site build
zola --root site serve
```

The tests compare the benchmark rows in the [root README](../README.md#speed-benchmarks)
with [the recorded data](data/sql-benchmarks.json). Update both together.

## Playground

GitHub Pages builds the playground from the published release's commit.
For a local package, run `bash scripts/publish-wasm.sh`. The script writes
the WebAssembly package to `crates/citadel-wasm/pkg/`.
