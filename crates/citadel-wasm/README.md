# @citadeldb/wasm

In-memory [Citadel](https://github.com/yp3y5akh0v/citadel) databases for
browsers and Node.js. Pages use AES-256-CTR and HMAC-SHA256. Database contents
are lost when the instance is freed or the runtime exits.

## Install

```sh
npm install @citadeldb/wasm
```

## Browser

Pass the in-memory database passphrase from your application.

```js
import init, { CitadelDb } from "@citadeldb/wasm";

export async function readExample(passphrase) {
  await init();
  const db = new CitadelDb(passphrase);
  try {
    db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);");
    db.execute("INSERT INTO users VALUES (1, 'Alice');");
    return db.query("SELECT id, name FROM users;");
    // { columns: ["id", "name"], rows: [[1, "Alice"]] }
  } finally {
    db.free();
  }
}
```

## Node.js

Read the WebAssembly file explicitly and pass its bytes to the initializer.

```js
import { readFile } from "node:fs/promises";
import init, { CitadelDb } from "@citadeldb/wasm";

const entry = import.meta.resolve("@citadeldb/wasm");
const wasmUrl = new URL("./citadel_wasm_bg.wasm", entry);
await init({ module_or_path: await readFile(wasmUrl) });

const key = process.env.CITADEL_KEY;
if (!key) throw new Error("Set CITADEL_KEY");
const db = new CitadelDb(key);
try {
  db.put(new Uint8Array([1]), new Uint8Array([2]));
  console.log(db.get(new Uint8Array([1])));
} finally {
  db.free();
}
```

## API

Call `free()` when finished. Keys and values for the key-value methods are
`Uint8Array` instances.

| Method | Result |
| --- | --- |
| `new CitadelDb(passphrase)` | New encrypted in-memory database |
| `execute(sql)` | Affected row count for a single statement |
| `query(sql)` | `{ columns, rows }` |
| `run(sql)` | Ordered script outcomes tagged by `type` |
| `executeBatch(sql)` | Run statements and discard results |
| `put`, `get`, `delete` | Write, read or delete a key in the default table |
| `createTable(name)` | Create a named key-value table |
| `tablePut`, `tableGet`, `tableDelete` | Use a named table as the first argument |
| `stats()` | `entryCount`, `totalPages` and `treeDepth` |

## SQL

The [SQL reference](https://github.com/yp3y5akh0v/citadel/blob/HEAD/crates/citadel-sql/README.md)
covers supported statements, indexes, JSON, full-text search and constraints.
The JavaScript API accepts SQL strings and lacks parameter binding.
Keep untrusted data out of SQL strings.

## License

Apache-2.0
