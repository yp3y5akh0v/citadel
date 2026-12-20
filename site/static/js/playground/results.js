import { escapeHtml } from './sql.js';

const count = n => n + (n === 1 ? ' row' : ' rows');

function cell(value) {
  if (value == null) return '<td class="null">NULL</td>';
  if (ArrayBuffer.isView(value)) value = Array.from(value);
  const content = typeof value === 'object' ? JSON.stringify(value) : String(value);
  return '<td>' + escapeHtml(content) + '</td>';
}

export function table({ columns, rows }) {
  const headings = columns.map(name => '<th scope="col">' + escapeHtml(name) + '</th>').join('');
  const body = rows.map(row => '<tr>' + row.map(cell).join('') + '</tr>').join('');
  return '<table><thead><tr>' + headings + '</tr></thead><tbody>' + body + '</tbody></table>';
}

export function summarize(results) {
  let rows = 0;
  let error = false;
  const html = results.map(result => {
    switch (result.type) {
      case 'query':
        rows += result.total ?? result.rows.length;
        return table(result) + '<p>' + (result.total
          ? 'Showing ' + result.rows.length + ' of ' + count(result.total)
          : count(result.rows.length)) + '</p>';
      case 'rowsAffected':
        return '<p>' + count(result.value) + ' affected</p>';
      case 'ok':
        return '<p>OK</p>';
      default:
        error = true;
        return '<p class="error">' + escapeHtml(result.message || 'Unexpected result') + '</p>';
    }
  }).join('');
  return { rows, error, html: html || '<p>No output</p>' };
}

export function previewSql(name) {
  return 'SELECT * FROM "' + name.replaceAll('"', '""') + '"\nLIMIT 20;';
}
