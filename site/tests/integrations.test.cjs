const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { test } = require('node:test');

const SITE = join(__dirname, '..');
const CONFIG = readFileSync(join(SITE, 'config.toml'), 'utf8');

test('the MCP quickstart config uses the mock embedder and omits credentials', () => {
  const guide = readFileSync(join(SITE, 'static/integrations/index.md'), 'utf8');
  const example = guide.match(/```json\r?\n([\s\S]*?)```/)?.[1];
  assert.ok(example, 'the MCP guide includes a client configuration');
  const { command, args, env } = JSON.parse(example).mcpServers.citadel;
  assert.equal(command, 'uvx');
  assert.deepEqual(args, ['citadeldb-mcp', '--db', '/absolute/path/to/test.cdl', '--embedder', 'mock']);
  assert.equal(env, undefined);
});

test('every listed adapter requires the configured core range', () => {
  const core = CONFIG.match(/^adapter_core\s*=\s*"([^"]+)"\s*$/m)?.[1];
  assert.ok(core, 'config.toml sets adapter_core');
  const table = CONFIG.match(/^adapters\s*=\s*\[\s*\n([\s\S]*?)\n\]/m)?.[1];
  assert.ok(table, 'config.toml lists the adapters');
  const packages = [...table.matchAll(/^\s*\["[^"]*",\s*"[^"]*",\s*"([^"]+)"/gm)].map((row) => row[1]);
  assert.ok(packages.length > 0, 'the adapter list is not empty');

  for (const name of packages) {
    const manifest = readFileSync(join(SITE, `../packaging/citadeldb-${name}/pyproject.toml`), 'utf8');
    const required = manifest.match(/"citadeldb([<>=!~][^"]*)"/)?.[1];
    assert.equal(required, core, `citadeldb-${name}`);
  }
});
