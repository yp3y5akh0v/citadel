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
WebAssembly files from `@citadeldb/wasm` into `site/static/wasm/`.

For a source build, run these commands in Bash with Rust and wasm-pack.
The JavaScript helper builds the package locally without publishing it.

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
  Keep the sample results in `features.toml` in sync with the SQL. The
  WebAssembly test compares the displayed rows with the query results,
  rounding distances to four decimal places. The playground runs in a worker
  under `static/js/playground/`.
- `data/studio.toml` supplies the Studio tour and the live query screenshot
  in Docs. Open each screenshot to check the full-size view. Run
  [studio-demo.sh](../scripts/studio-demo.sh) with FFmpeg to refresh the
  walkthrough, guide screenshots and their matching website images.
- The homepage version, release notes link and installer URLs come from the
  latest stable GitHub release. Test download availability with the release
  fixtures in `tests/release.test.cjs`.
- [llms.txt](static/llms.txt) links to the [SQL](static/docs/index.md) and
  [MCP](static/integrations/index.md) quickstarts and the released API guides
  on `stable`. Keep the Markdown examples runnable without a model download.
- Update [SQL benchmark data](data/sql-benchmarks.json) and the
  [README tables](../README.md#speed-benchmarks) together. Tests compare them.
- `static/css/style.css` defines the shared palette, fonts and garden artwork.
  Keep the desktop and mobile images in `static/art/` in both AVIF and WebP.
  Font licenses are in `static/fonts/`. Platform marks are in `static/platforms.svg`.

## Brand assets

Set the tagline in [config.toml](config.toml) under `[extra]`. Use it in the
README banner, its alt text and the social preview. Match the site description
to the opening sentence of the README. Keep the banner URL absolute
because the Rust package shares that README.

Use the [homepage summary](content/_index.md) for short link previews. Keep
it to one brief sentence so it fits beside a thumbnail.

| Use | Files and sizes in pixels |
| --- | --- |
| Citadel logo | [SVG](static/citadel.svg) · [128 PNG](static/logo.png) · [400 PNG](../.github/logo-400.png) |
| Browser tabs | [16 PNG](static/favicon-16x16.png) · [32 PNG](static/favicon-32x32.png) · [16, 32, 48 ICO](static/favicon.ico) |
| Home screen | [Apple 180](static/apple-touch-icon.png) · [Android 192](static/android-chrome-192x192.png) · [Android 512](static/android-chrome-512x512.png) |
| Claude plugin | [512 PNG](../plugin/.claude-plugin/icon.png), same file as Android 512 |
| Studio | [SVG](static/studio/icon.svg) · [256 PNG](../crates/citadel-studio/assets/icon-256.png) · [1024 PNG](../crates/citadel-studio/assets/icon.png) · [Windows ICO](../crates/citadel-studio/assets/icon.ico) |
| README and crates.io | [1280 × 408 banner](../.github/banner.png) |
| Website and GitHub links | [1280 × 640 social preview](static/social-preview.png), under [WhatsApp's 600 KB limit](https://developers.facebook.com/documentation/business-messaging/whatsapp/link-previews) |

The website reads the social preview at build time. After replacing it, upload
the same PNG in [repository settings](https://github.com/yp3y5akh0v/citadel/settings)
under **Social preview → Edit**. GitHub stores its own copy.
