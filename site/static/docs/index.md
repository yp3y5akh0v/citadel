# Create and query a Citadel vault

[Download the CLI](https://citadeldb.dev/download/#archives) or install it with Cargo.

```sh
cargo install --locked citadeldb-cli
```

Start in an empty directory and choose a passphrase when prompted.

```sh
citadel --create notes.cdl
```

## Search vectors with SQL

Paste this example into the shell. The two numbers in each vector stand in for
an embedding so you can check the ordering by hand.

```sql
CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT, embedding VECTOR(2));
INSERT INTO notes VALUES
  (1, 'Restore a backup', '[0,1]'::VECTOR(2)),
  (2, 'Find a document', '[1,0]'::VECTOR(2));

SELECT title, embedding <=> '[1,0]'::VECTOR(2) AS distance
FROM notes
ORDER BY distance;
```

The `<=>` operator measures cosine distance. “Find a document” has distance 0
and “Restore a backup” has distance 1.

## Reopen the same vault in Python

Close the shell. Keep the vault and its `.citadel-keys` companion together.
Install the Python package and supply the same passphrase through the
`CITADEL_KEY` environment variable.

```sh
python -m pip install citadeldb
```

Run this in the directory containing `notes.cdl`.

```python
import os
import citadeldb

db = citadeldb.connect("notes.cdl", key=os.environ["CITADEL_KEY"], region_keys=True)
rows = db.query("SELECT title FROM notes WHERE id = $1", [2]).to_dicts()
assert rows == [{"title": "Find a document"}]
```

## Watch a result

Use `db.watch()` in Python or **Watch** in Citadel Studio to follow a
read-only `SELECT`. Several commits can produce one update. Try the
[live query examples](https://citadeldb.dev/docs/#live-queries) in memory
or in a Studio demo vault.

See the [full guide](https://citadeldb.dev/docs/) for Rust, WebAssembly and
semantic recall. To give an agent its own vault, [connect an MCP client](https://citadeldb.dev/integrations/index.md).
