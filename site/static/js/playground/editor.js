import { format, highlight } from './sql.js';
import { initialExample } from './database.js';

export function createEditor(onRun) {
  const input = document.getElementById('sqlInput');
  const painted = document.getElementById('hl');
  const gutter = document.getElementById('gutter');
  const selector = document.getElementById('snippet');
  const examples = new Map();
  for (const node of document.getElementById('queries').content.querySelectorAll('[data-example]')) {
    examples.set(node.dataset.example, node.textContent.trim());
  }
  let selected = initialExample(location.hash);

  function align() {
    painted.scrollTop = gutter.scrollTop = input.scrollTop;
    painted.scrollLeft = input.scrollLeft;
  }

  function render() {
    painted.innerHTML = highlight(input.value) + '\n';
    gutter.textContent = input.value.split('\n').map((_, i) => i + 1).join('\n');
    selector.value = input.value === examples.get(selected) ? selected : '';
    align();
  }

  function set(sql) {
    input.value = sql;
    input.scrollTop = input.scrollLeft = 0;
    render();
  }

  function loadExample() {
    set(examples.get(selected));
  }

  selector.addEventListener('change', () => {
    selected = selector.value;
    loadExample();
  });
  document.getElementById('resetBtn').addEventListener('click', loadExample);
  document.getElementById('fmtBtn').addEventListener('click', () => {
    const { selectionStart, selectionEnd } = input;
    input.value = format(input.value);
    input.setSelectionRange(selectionStart, selectionEnd);
    render();
    input.focus();
  });
  input.addEventListener('scroll', align);
  input.addEventListener('input', render);
  input.addEventListener('keydown', event => {
    if ((event.metaKey || event.ctrlKey) && event.key === 'Enter') {
      event.preventDefault();
      onRun();
    }
  });
  loadExample();
  return {
    get sql() { return input.value.trim(); },
    setup: examples.get('setup'),
    initial: examples.get(selected),
    set,
  };
}
