# Citadel website

Run these commands from the repository root with Node.js 20+, GitHub CLI and
[Zola 0.22.1](../.github/workflows/site.yml). No npm install is required.

## Build and preview

Authenticate GitHub CLI with `gh auth login` or `GH_TOKEN`. Refresh
`site/data/release.json` before the first build and after a new release.

```sh
npm --prefix site run release-data
npm --prefix site test
npm --prefix site run check
npm --prefix site run build
npm --prefix site run dev
```

## Playground

[Deployment](../.github/workflows/deploy-site.yml) uses the published release's
WebAssembly package. For a local preview, copy the matching JavaScript and
WebAssembly files from `@citadeldb/wasm` into `site/static/wasm/`. To test a
source build instead, run the following with Rust and wasm-pack in Bash.

```sh
node scripts/publish-wasm.js
mkdir -p site/static/wasm
cp crates/citadel-wasm/pkg/citadel_wasm.js crates/citadel-wasm/pkg/citadel_wasm_bg.wasm site/static/wasm/
npm --prefix site test
```

Keep both files from the same build. The playground test runs the rendered
examples against the database when the files are present. It skips when
both are absent. The generated package and release metadata are ignored by Git.

## Editing

- `content/` holds page metadata and posts. `templates/base.html` loads the
  shared navigation, footer and styles. Reusable components live in
  `templates/partials/` and `templates/macros/`.
- `data/examples/` supplies the homepage, guide and SQL playground.
  The playground runs in a worker under `static/js/playground/`.
- Update [SQL benchmark data](data/sql-benchmarks.json) and the
  [README tables](../README.md#speed-benchmarks) together. Tests compare them.
- `static/css/style.css` defines the shared palette, fonts and garden artwork.
  Keep the desktop and mobile images in `static/art/` in both AVIF and WebP.
  Font licenses are in `static/fonts/`. Platform marks are in `static/platforms.svg`.
