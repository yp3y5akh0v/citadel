# Citadel Studio

Open a local [Citadel](https://github.com/yp3y5akh0v/citadel) vault to inspect
memories, follow links, run SQL and compare vectors. Studio runs without a
server or embedding model.

<img src="docs/demo.gif" width="860"
     alt="Following a stored memory link, checking integrity, running SQL and exploring vector density">

## Install and run

[Download Studio](https://citadeldb.dev/download/#studio) for Windows x86_64,
macOS Intel or Apple Silicon, or Linux x86_64. See the
[installer notes](../../packaging/README.md#desktop-installers) for details.

To run this checkout, use Rust 1.98 or later. Linux also needs the
[desktop build dependencies](../../.github/actions/studio-deps/action.yml).

```sh
cargo run --locked -p citadeldb-studio
```

Choose **Try a demo vault** on Home. The encrypted demo resets when closed.
Changes to other vaults persist. Close a vault in other Citadel processes
before opening it in Studio because the database uses an exclusive file lock.

## Memories

Open a region and press **Ctrl+F** to search loaded text, type or an exact
memory ID such as `#9`. Enter and Shift+Enter move between matches.
Double-click a row to open details. **Ctrl+K** finds commands and vault objects.
On macOS, use Command in place of Ctrl.

[Memory browser](docs/memory.png) · [Memory links](docs/atlas.png)

| Task | Where to go |
| --- | --- |
| Follow a correction or dependency | Select a memory and choose **Links** |
| Check the visible memories for changes | **Integrity → Check for changes** |
| Find an issue or an unchecked memory | **Security → Review memories** |
| Read pages across saved snapshots for errors | **Security → Check storage** |
| Remove a memory | **Forget memory**, then review and confirm |

A memory check compares stored data with its authentication code. It cannot
establish whether a statement is true. **Covers** distinguishes authenticated
content from content bound to its origin. Plaintext regions have no individual
authentication codes. Studio disables **Forget memory** for immutable records.
The erasure receipt reports what the engine removed.

## Atlas

**Pin start**, then select another node. Atlas finds a shortest directed path.
If no directed path exists it looks in both directions and preserves the
original arrows. **Show memory** or **Show row** returns to the source grid.

- **Memory links** uses stored relationships among up to 500 loaded memories
  near the selection. Studio displays at most 4,096 links and flags a partial graph.
- **SQL links** uses the loaded rows of a result or user table. Name the two
  columns `source` and `target`, or `src_id` and `dst_id`. Use integer keys or
  trimmed single-line text keys up to 512 bytes throughout. Duplicate pairs
  become one edge.
- **Open Atlas from JSON** on Home reads a [local graph](examples/atlas.json)
  or a declaration readback. Opening a file does not require a vault.

## SQL

Choose **Query table** to prepare a quoted SELECT. **Ctrl+Enter** (on macOS,
**Command+Enter**) or **F5** runs the editor. **Explain** shows a plan. **Analyze (runs)** executes the
statement, including writes, and reports actual work. A script stops at its
first error. Earlier commits persist.

The [result grid](docs/query.png) retains up to 2,000 rows per statement.
Double-click a row and select a column to inspect or copy a single value.
**Copy row** includes column names and tab-separated values.

Drag the divider to resize the editor. With the divider focused, use the
up and down arrows. Double-click it or press **Home** to reset the split.

**Import SQLite schema** opens the source read-only. Every source table must
have a primary key. Review the generated definitions before creating tables.
Rows, defaults, other constraints, indexes, triggers and views are excluded.

### Live queries

Open **Try a demo vault** and choose **Query** to try this without changing
a real vault. Paste the following statement and choose **Watch** or press
**Ctrl+Shift+Enter** (**Command+Shift+Enter** on macOS).

```sql
SELECT id, name, tier, region FROM customers ORDER BY id;
```

The **Live** grid shows the current result. Replace the editor text with the
following statement and choose **Run**.

```sql
UPDATE customers SET tier = 'enterprise' WHERE id = 2;
```

![The pinned result shows the new tier for customer 2 while the editor shows the UPDATE](docs/live-query.png)

The second customer’s tier changes to `enterprise` in the pinned result.
**Output** shows the last run. **Live** returns to the pinned result and
its update count. Only changes to the result increment the count. Several
commits can produce one update. Use **Copy watched SQL** to recover the
pinned statement.

- **Watch rows** on a table starts a watch without replacing or running your
  draft. Each vault session supports one watch at a time.
- The grid shows up to 2,000 rows. Use `ORDER BY` and `LIMIT` to bound the
  query itself.
- Choose **Stop** or use the watch shortcut again to release the snapshot.
  After an error, choose **Dismiss** and correct the statement before
  starting again.

The [SQL guide](../citadel-sql/README.md#live-queries) explains which
queries can be watched.

## Vectors

Choose X and Y components to plot a sample. Each axis scales independently.
**[Density](docs/vector.png)** counts samples per cell. Hover for the count,
click a group to zoom in and use **Fit** to restore the full sample. At maximum
zoom, click a group repeatedly to inspect overlapping records.

The plot shows only two components. For a point with a supported key,
**Find similar** prepares a cosine-distance query using all components. Review
the SQL before running it. With an edited draft, use **Copy query** instead.

## Graphics

**Help → About Citadel Studio** shows the selected adapter and whether the
vector compute shader is available. The copy button includes the Studio
version and graphics details only. Software drivers can run the shader.
Studio also draws plots on the CPU when the shader cannot run.

## Tests

```sh
cargo test --locked -p citadeldb-studio
```

Headless tests use a hardware or software wgpu adapter and write native
screenshots to `target/studio-shots/`. Run
[studio-demo.sh](../../scripts/studio-demo.sh) with FFmpeg to refresh the
recording and screenshots.

## License

Apache-2.0. Bundled fonts retain their upstream licenses.
See [third-party notices](licenses/THIRD_PARTY_NOTICES.md).
