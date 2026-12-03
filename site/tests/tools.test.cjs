const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { test } = require('node:test');

const SITE = join(__dirname, '..');
const CONFIG = readFileSync(join(SITE, 'config.toml'), 'utf8');
const SERVER = readFileSync(join(SITE, '../crates/citadel-mcp/src/server/memory.rs'), 'utf8');

test('the site lists exactly the memory tools the MCP server serves', () => {
  const table = CONFIG.match(/^memory_tools\s*=\s*\[\s*\n([\s\S]*?)\n\]/m)?.[1];
  assert.ok(table, 'config.toml lists the memory tools');
  const rows = [...table.matchAll(/^\s*\["([^"]+)",\s*"([^"]+)",\s*"[^"]+"\],?\s*$/gm)];
  assert.equal(rows.length, table.trim().split('\n').length, 'every row is [kind, name, description]');
  for (const [, kind] of rows) {
    assert.match(kind, /^(read|write|forget)$/);
  }

  const listed = rows.map((row) => `mem_${row[2]}`).sort();
  const served = [...new Set(SERVER.match(/"mem_[a-z_]+"/g))].map((name) => name.slice(1, -1)).sort();
  assert.ok(served.length > 0, 'the server source names its tools');
  assert.deepEqual(listed, served);
});
