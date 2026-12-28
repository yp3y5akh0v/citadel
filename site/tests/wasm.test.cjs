const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { existsSync, mkdtempSync, readFileSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join, resolve } = require('node:path');
const { test } = require('node:test');

const root = resolve(__dirname, '..');
const wasm = join(root, 'static/wasm/citadel_wasm_bg.wasm');
const moduleFile = join(root, 'static/wasm/citadel_wasm.js');

// Local source checks can run without binaries. The deployment workflow supplies both.
const skip = !existsSync(moduleFile) && !existsSync(wasm) && 'Build the playground package to run this test';

test('the browser release runs the rendered playground examples', { skip }, async t => {
  assert.ok(existsSync(moduleFile) && existsSync(wasm), 'The WebAssembly module and binary must be installed together');
  const { default: init, CitadelDb } = await import('../static/wasm/citadel_wasm.js');
  const { execute, schema } = await import('../static/js/playground/database.js');
  const { previewSql } = await import('../static/js/playground/results.js');
  await init({ module_or_path: readFileSync(wasm) });
  const db = new CitadelDb('playground');
  t.after(() => db.free());

  const dir = mkdtempSync(join(tmpdir(), 'citadel-playground-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const output = join(dir, 'public');
  execFileSync('zola', ['--root', root, 'build', '--output-dir', output], { timeout: 30_000 });
  const html = readFileSync(join(output, 'demo/index.html'), 'utf8');
  const home = readFileSync(join(output, 'index.html'), 'utf8');
  const examples = new Map();
  for (const [, key, code] of html.matchAll(/<pre data-example="?(\w+)"?>([\s\S]*?)<\/pre>/g)) {
    examples.set(key, code.trim().replaceAll('&lt;', '<').replaceAll('&gt;', '>').replaceAll('&amp;', '&'));
  }
  assert.ok(examples.has('setup'));
  assert.equal(examples.size, 12);
  for (const [key, sql] of examples) {
    const results = execute(db, sql);
    assert.ok(results.length, key);
    for (const result of results) assert.notEqual(result.type, 'error', key + '  ' + result.message);
    if (key === 'sql' || key === 'vector') {
      const table = home.match(new RegExp(`<table[^>]+id="?${key}-result"?[^>]*>([\\s\\S]*?)</table>`));
      assert.ok(table, `the homepage shows the ${key} result`);
      const cells = [...table[1].matchAll(/<t[hd]\b[^>]*>([^<]*)/g)].map(match => match[1]);
      const { columns, rows } = results[0];
      const values = rows.flat().map(value => typeof value === 'number' ? value.toFixed(4) : value);
      assert.deepEqual(cells, [...columns, ...values], `homepage ${key} result`);
    }
    if (key === 'sql') assert.deepEqual(results[0].rows, [
      ['Find an exact phrase', 'Search'], ['Rank by similarity', 'Search'],
    ]);
    if (key === 'vector') {
      const [[first, near], [second, far]] = results[0].rows;
      assert.equal(first, 'Rank by similarity');
      assert.equal(second, 'Find an exact phrase');
      assert.ok(near < far);
    }
    if (key === 'cte') assert.equal(results[0].rows[0][0], 5050);
  }

  assert.equal(schema(db).get('guides').find(field => field.column === 'embedding').type, 'VECTOR');
  const preview = execute(db, previewSql('guides'))[0];
  assert.equal(preview.rows.length, 3);
  assert.ok(ArrayBuffer.isView(preview.rows[0][3]));
  const plan = execute(db, examples.get('vector'), true);
  assert.deepEqual(plan[0].columns, ['plan']);
  assert.throws(() => execute(db, 'SELECT * FROM guides; DELETE FROM guides;', true), /multiple statements/i);
  assert.equal(db.query('SELECT COUNT(*) FROM guides').rows[0][0], 3);

  const guide = readFileSync(join(output, 'docs/index.md'), 'utf8');
  const sql = guide.match(/```sql\r?\n([\s\S]*?)```/)?.[1];
  assert.ok(sql, 'the Markdown guide includes runnable SQL');
  assert.deepEqual(execute(db, sql).at(-1).rows, [
    ['Find a document', 0], ['Restore a backup', 1],
  ]);
});
