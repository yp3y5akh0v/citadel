const assert = require('node:assert/strict');
const { before, test } = require('node:test');

let format, highlight, planSql, summarize, schema, execute, initialExample, previewSql;
before(async () => {
  ({ format, highlight, planSql } = await import('../static/js/playground/sql.js'));
  ({ summarize, previewSql } = await import('../static/js/playground/results.js'));
  ({ schema, execute, initialExample } = await import('../static/js/playground/database.js'));
});

const protectedText = [
  "'select from'",
  "'it''s select\nfrom'",
  '"select"',
  '"a""from"',
  '`select from`',
  '$$select from$$',
  '$body$select $other$ from$body$',
  String.raw`E'it\'s select from'`,
  String.raw`'\' || 'select from'`,
  "U&'select\\0061'",
  "N'select from', B'0101', X'FF'",
  String.raw`X'\'select'`,
  "R'''select 'from' where'''",
  'R"""select "from" where"""',
  '$Body$select $body$ from$Body$',
  '$1$ select from $1$',
  '$1tag$select from where$1tag$',
  '1::integer',
  '/* select /* from */ where */ 1',
  '1 -- select from\r\n',
  '1 -- select from\r',
  ':limit, @where, $select, $1',
  'select$from, éselect, selecté, name_from',
  'ſelect, ın, ſum',
];

for (const text of protectedText) {
  test(`format preserves ${JSON.stringify(text)}`, () => {
    assert.equal(format(`select ${text} from users;`), `SELECT ${text} FROM users;`);
  });
}

test('format only changes keyword case and is idempotent', () => {
  const expected = "SELECT name\nFROM users WHERE age > 30 ORDER BY name LIMIT 2;";
  assert.equal(format('select name\nfrom users where age > 30 order by name limit 2;'), expected);
  assert.equal(format(expected), expected);
});

test('format leaves spacing and CRLF unchanged', () => {
  assert.equal(format("\tselect  'from'\r\nfrom\tusers;  "), "\tSELECT  'from'\r\nFROM\tusers;  ");
});

test('format retains DO NOTHING keyword casing', () => {
  assert.equal(format('insert into users values (1) on conflict do nothing;'),
    'INSERT INTO users VALUES (1) ON CONFLICT DO NOTHING;');
});

for (const text of ["'select from", '"select from', '/* select from', '$tag$select from']) {
  test(`format preserves unfinished ${JSON.stringify(text)}`, () => {
    assert.equal(format(`select ${text}`), `SELECT ${text}`);
  });
}

test('highlighter preserves and escapes a quoted value', () => {
  const html = highlight(format("select '<select>''from' /* where */"));
  assert.match(html, /<span class="s">'&lt;select&gt;''from'<\/span>/);
  assert.match(html, /<span class="c">\/\* where \*\/<\/span>/);
});

test('highlighter recognizes function names containing underscores', () => {
  const html = highlight(format('select row_number() over (), date_trunc(\'year\', now());'));
  assert.match(html, /<span class="fn">row_number<\/span>/);
  assert.match(html, /<span class="fn">date_trunc<\/span>/);
});

test('affected rows do not claim an open transaction was committed', () => {
  const { html } = summarize([{ type: 'ok' }, { type: 'rowsAffected', value: 1 }]);
  assert.match(html, /1 row affected/);
  assert.doesNotMatch(html, /committed/i);
});

test('only the vector link can override the default read-only example', () => {
  assert.equal(initialExample('#vector'), 'vector');
  for (const hash of ['', '#sql', '#setup', '#upsert', '#DELETE FROM guides', '#__proto__']) {
    assert.equal(initialExample(hash), 'sql');
  }
});

test('plans use the single-statement API, never the script runner', () => {
  const statements = [];
  const db = {
    run() { assert.fail('Plan must never run a script'); },
    query(sql) { statements.push(sql); return { columns: ['plan'], rows: [['SCAN']] }; },
  };
  const rows = execute(db, "-- test\nexplain select 'a;--b' /* not SQL */ from users;", true);
  assert.deepEqual(statements, ["EXPLAIN select 'a;--b'   from users;"]);
  assert.equal(rows[0].type, 'query');
  assert.match(planSql('WITH x AS (SELECT 1) SELECT * FROM x'), /^EXPLAIN WITH/);
  for (const input of ['-- no query', 'UPDATE users SET age=2', 'EXPLAIN ANALYZE SELECT 1']) {
    assert.throws(() => planSql(input), /query/i);
  }
});

test('query results preserve nulls and vector values and escape database output', () => {
  const result = summarize([
    { type: 'query', columns: ['<input>', 'empty', 'values'], rows: [['<&>', null, new Float32Array([0.5, 0])]] },
    { type: 'error', message: '<script>alert(1)</script>' },
  ]);
  assert.equal(result.rows, 1);
  assert.ok(result.error);
  assert.match(result.html, /&lt;input&gt;/);
  assert.match(result.html, /&lt;&amp;&gt;/);
  assert.match(result.html, /\bNULL\b/);
  assert.match(result.html, /\[0\.5,0\]/);
  assert.doesNotMatch(result.html, /<script>/);
  assert.match(result.html, /&lt;script&gt;/);
});

test('large queries retain the real count while limiting the browser table', () => {
  const rows = Array.from({ length: 750 }, (_, i) => [i]);
  const result = execute({ run: () => [{ type: 'query', columns: ['n'], rows }] }, 'SELECT n FROM numbers');
  assert.equal(result[0].rows.length, 500);
  const resultView = summarize(result);
  assert.equal(resultView.rows, 750);
  assert.match(resultView.html, /Showing 500 of 750 rows/);
});

test('schema uses actual names and quotes table identifiers in preview queries', () => {
  const tables = schema({ query: () => ({
    rows: [['__proto__', 'a', 'TEXT'], ['a"b', 'b', 'INTEGER'], ['a"b', 'c', 'JSONB']],
  }) });
  assert.equal(tables.get('a"b').length, 2);
  assert.equal(tables.get('__proto__')[0].type, 'TEXT');
  assert.equal(previewSql('a"b'), 'SELECT * FROM "a""b"\nLIMIT 20;');
});
