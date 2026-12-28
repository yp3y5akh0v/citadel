#!/usr/bin/env bash
# Regenerate the native Studio walkthrough and the stills used in the docs.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
command -v ffmpeg >/dev/null || { echo "ffmpeg is required to encode the demo" >&2; exit 1; }

# Use the same database and UI paths as the application tests.
cargo test --locked -p citadeldb-studio --test shots -- \
  memory_screen_light \
  live_query_can_stay_visible_while_a_different_statement_runs \
  stored_memory_links_use_real_edges_and_go_back_to_the_exact_row \
  a_picked_vector_drafts_a_full_dimension_query_for_its_real_key \
  density_view_counts_and_zooms_into_an_occupied_cell
cargo test --locked -p citadeldb-studio --test shots -- --ignored --exact demo_reel

shots=target/studio-shots
frames=target/studio-demo
docs=crates/citadel-studio/docs
# Separate passes bound memory use for high-DPI captures. Keep both intermediate
# files outside the source tree until the encoder has finished successfully.
ffmpeg -loglevel error -y -framerate 12 -i "$frames/%04d.png" \
  -vf 'scale=1600:-2:flags=area,palettegen=max_colors=224:stats_mode=diff' -frames:v 1 -update 1 "$frames/palette.png"
ffmpeg -loglevel error -y -framerate 12 -i "$frames/%04d.png" -i "$frames/palette.png" \
  -lavfi '[0:v]scale=1600:-2:flags=area[s];[s][1:v]paletteuse=dither=bayer:bayer_scale=3:diff_mode=rectangle' -loop 0 "$frames/demo.gif"

cp "$frames/demo.gif" "$docs/demo.gif"
cp "$shots/16-memory-light.png" "$docs/memory.png"
cp "$shots/79-memory-graph.png" "$docs/atlas.png"
cp "$shots/70-vector-query.png" "$docs/query.png"
cp "$shots/81-vector-density.png" "$docs/vector.png"
cp "$shots/live-query-light.png" "$docs/live-query.png"
cp "$docs"/{memory,vector,live-query}.png site/static/studio/
