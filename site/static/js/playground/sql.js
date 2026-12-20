const keywords = new Set(`
  SELECT FROM WHERE AND OR ORDER BY LIMIT OFFSET GROUP HAVING JOIN LEFT RIGHT INNER FULL
  OUTER CROSS LATERAL ON AS WITH RECURSIVE UNION ALL INTERSECT EXCEPT INSERT INTO VALUES
  UPDATE SET DELETE CREATE TABLE ALTER ADD COLUMN DROP INDEX VIEW MATERIALIZED TRIGGER
  PRIMARY KEY NOT NULL DEFAULT UNIQUE CHECK REFERENCES FOREIGN INTERVAL DATE TIME
  TIMESTAMP JSONB OVER PARTITION ROWS RANGE PRECEDING FOLLOWING CURRENT ROW BETWEEN DESC
  ASC EXPLAIN DISTINCT IN IS LIKE CASE WHEN THEN ELSE END CONFLICT DO NOTHING RETURNING
  EXCLUDED EXISTS VECTOR
`.trim().split(/\s+/));
const functions = new Set(`
  COUNT SUM AVG MIN MAX ROW_NUMBER RANK DENSE_RANK NTILE LAG LEAD FIRST_VALUE LAST_VALUE
  DATE_TRUNC DATE_PART EXTRACT NOW LENGTH UPPER LOWER COALESCE CAST JSON_EXTRACT
  TO_TSVECTOR TS_RANK
`.trim().split(/\s+/));

export function escapeHtml(text) {
  return text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

function quotedEnd(s, start, quote, backslash, triple) {
  const delimiter = triple && s.startsWith(quote.repeat(3), start) ? quote.repeat(3) : quote;
  let i = start + delimiter.length;
  while (i < s.length) {
    if (backslash && s[i] === '\\') { i += 2; continue; }
    if (s.startsWith(delimiter, i)) {
      i += delimiter.length;
      if (delimiter.length === 1 && s[i] === quote) { i++; continue; }
      return i;
    }
    i++;
  }
  return s.length;
}

function mapSql(s, visit) {
  const wordPart = /[A-Za-z0-9_$@#\u0080-\uFFFF]/;
  const dollarTag = /\$[A-Za-z0-9_\u0080-\uFFFF]*\$/y;
  let out = '', i = 0;
  while (i < s.length) {
    const start = i, c = s[i];
    let kind = '';
    if (s.startsWith('--', i)) {
      i += 2;
      while (i < s.length && s[i] !== '\n' && s[i] !== '\r') i++;
      kind = 'c';
    } else if (s.startsWith('/*', i)) {
      i += 2;
      let depth = 1;
      while (i < s.length && depth) {
        if (s.startsWith('/*', i)) { depth++; i += 2; }
        else if (s.startsWith('*/', i)) { depth--; i += 2; }
        else i++;
      }
      kind = 'c';
    } else if (c === "'" || c === '"' || c === '`') {
      i = quotedEnd(s, i, c, false, false);
      kind = 's';
    } else if (/[eExXnNbBrR]/.test(c) && (s[i + 1] === "'" || /[bBrR]/.test(c) && s[i + 1] === '"')) {
      i = quotedEnd(s, i + 1, s[i + 1], /[eExX]/.test(c), /[rR]/.test(c));
      kind = 's';
    } else if (/[uU]/.test(c) && s[i + 1] === '&' && (s[i + 2] === "'" || s[i + 2] === '"')) {
      i = quotedEnd(s, i + 2, s[i + 2], false, false);
      kind = 's';
    } else {
      dollarTag.lastIndex = i;
      const tag = c === '$' ? dollarTag.exec(s) : null;
      if (tag) {
        const end = s.indexOf(tag[0], dollarTag.lastIndex);
        i = end < 0 ? s.length : end + tag[0].length;
        kind = 's';
      } else if (c === ':' && s[i + 1] === ':') {
        i += 2;
      } else if (wordPart.test(c) || c === ':' && wordPart.test(s[i + 1] || '')) {
        i++;
        while (i < s.length && wordPart.test(s[i])) i++;
        const word = s.slice(start, i);
        const upper = /^[A-Za-z_][A-Za-z0-9_]*$/.test(word) ? word.toUpperCase() : '';
        if (keywords.has(upper)) kind = 'k';
        else if (functions.has(upper) && s[i] === '(') kind = 'fn';
        else if (/^\d+(?:\.\d+)?$/.test(word)) kind = 'n';
      } else i++;
    }
    out += visit(s.slice(start, i), kind);
  }
  return out;
}

export function highlight(s) {
  return mapSql(s, (text, kind) => kind ? `<span class="${kind}">${escapeHtml(text)}</span>` : escapeHtml(text));
}

export function format(sql) {
  return mapSql(sql, (text, kind) => kind === 'k' ? text.toUpperCase() : text);
}

// Always send a single EXPLAIN to db.query. Never execute user SQL via the script runner here.
export function planSql(sql) {
  const tokens = mapSql(sql, (text, kind) => kind === 'c' ? ' ' : text).trim();
  if (!tokens) throw new Error('Enter a query first.');
  const query = tokens.replace(/^EXPLAIN\b/i, '').trimStart();
  if (!/^(SELECT|WITH)\b/i.test(query)) {
    throw new Error('Select a single SELECT or WITH query to inspect its plan.');
  }
  return 'EXPLAIN ' + query;
}
