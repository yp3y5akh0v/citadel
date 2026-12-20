import { planSql } from './sql.js';

export function schema(db) {
  const { rows } = db.query(
    'SELECT table_name, column_name, data_type FROM information_schema.columns ' +
    'ORDER BY table_name, ordinal_position'
  );
  const tables = new Map();
  for (const [table, column, type] of rows) {
    if (!tables.has(table)) tables.set(table, []);
    tables.get(table).push({ column, type });
  }
  return tables;
}

// Only the two read-only links from the homepage may choose a query on startup.
export function initialExample(hash) {
  return hash === '#vector' ? 'vector' : 'sql';
}

// Keep a plan inspection on the single-statement API. Sending a script to
// run() would also execute any statements after the first EXPLAIN.
export function execute(db, sql, plan = false) {
  const results = plan
    ? [{ type: 'query', ...db.query(planSql(sql)) }]
    : db.run(sql);

  // Keep large results in the worker. Preserve the actual row count in the UI.
  const limit = 500;
  return results.map(result => {
    if (result.type !== 'query' || result.rows.length <= limit) return result;
    return { ...result, total: result.rows.length, rows: result.rows.slice(0, limit) };
  });
}
