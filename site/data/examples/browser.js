import init, { CitadelDb } from "@citadeldb/wasm";

export async function query(passphrase) {
  await init();
  const db = new CitadelDb(passphrase);
  try {
    return db.query("SELECT 1 AS ready");
  } finally {
    db.free();
  }
}
