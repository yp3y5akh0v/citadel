import { previewSql } from './results.js';

export function createCatalog(preview) {
  const container = document.getElementById('tables');
  let active = 'guides';
  let tables;

  function render() {
    container.replaceChildren();
    if (!tables.size) container.textContent = 'No tables';
    for (const [name, columns] of tables) {
      const button = document.createElement('button');
      button.textContent = name;
      button.title = 'Show up to 20 rows from ' + name;
      button.setAttribute('aria-pressed', String(active === name));
      container.append(button);
      button.addEventListener('click', () => {
        active = name;
        preview(previewSql(name));
      });
      if (active !== name) continue;
      const list = document.createElement('ul');
      for (const { column, type } of columns) {
        const item = document.createElement('li');
        const label = document.createElement('span');
        label.textContent = type;
        item.append(column, label);
        list.append(item);
      }
      container.append(list);
    }
  }

  return ({ tables: next, message }) => {
    if (message) {
      container.textContent = 'Schema unavailable. ' + message;
      return;
    }
    tables = next;
    if (!tables.has(active)) active = tables.keys().next().value;
    render();
  };
}
