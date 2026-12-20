import { execute, schema } from './database.js';

let db;

function publishSchema() {
  try {
    self.postMessage({ type: 'schema', tables: schema(db) });
  } catch (error) {
    self.postMessage({ type: 'schema', message: String(error) });
  }
}

async function start({ module, binary, setup }) {
  const { default: init, CitadelDb } = await import(module);
  await init({ module_or_path: binary });
  db = new CitadelDb('playground');
  const failure = db.run(setup).find(result => result.type === 'error');
  if (failure) throw new Error(failure.message);
  publishSchema();
  self.postMessage({ type: 'ready' });
}

self.onmessage = async ({ data }) => {
  if (data.type === 'start') {
    try {
      await start(data);
    } catch (error) {
      self.postMessage({ type: 'unavailable', message: String(error) });
    }
    return;
  }

  const startTime = performance.now();
  let results;
  try {
    results = execute(db, data.sql, data.plan);
  } catch (error) {
    results = [{ type: 'error', message: String(error) }];
  }
  self.postMessage({ type: 'output', results, duration: performance.now() - startTime });
  // A script may have changed the schema before a later statement failed.
  if (!data.plan) publishSchema();
};
