import { createCatalog } from './catalog.js';
import { createEditor } from './editor.js';
import { summarize } from './results.js';

const lab = document.querySelector('.lab');
const status = lab.querySelector('#engine');
const run = lab.querySelector('#runBtn');
const plan = lab.querySelector('[data-panel="plan"]');
const panels = lab.querySelectorAll('[data-panel]');
const output = lab.querySelector('#resultBody');
const runtime = lab.querySelector('#runtime');
const history = [];
let worker;
let pending;
let last = { html: '<p>Run a query to see its results.</p>', caption: '' };

const editor = createEditor(() => submit());
const showCatalog = createCatalog(sql => {
  editor.set(sql);
  submit();
});

function selectPanel(name) {
  for (const panel of panels) {
    panel.setAttribute('aria-pressed', String(panel.dataset.panel === name));
  }
}

function showRows() {
  selectPanel('rows');
  output.innerHTML = last.html;
  runtime.textContent = last.caption;
}

function showHistory() {
  selectPanel('history');
  runtime.textContent = 'Last 20 runs in this tab';
  output.replaceChildren();
  if (!history.length) output.textContent = 'No queries yet.';
  for (const { sql, caption } of history) {
    const button = document.createElement('button');
    const code = document.createElement('code');
    const summary = document.createElement('span');
    code.textContent = sql;
    summary.textContent = caption;
    button.className = 'history-entry';
    button.title = 'Load in editor';
    button.append(code, summary);
    button.addEventListener('click', () => {
      editor.set(sql);
      document.getElementById('sqlInput').focus();
    });
    output.append(button);
  }
}

function setBusy(busy) {
  plan.disabled = run.disabled = busy;
  lab.querySelector('#tables').inert = busy;
  status.textContent = busy ? 'Running…' : 'Ready';
  output.setAttribute('aria-busy', String(busy));
}

function submit(inspect = false) {
  if (run.disabled || !editor.sql) return;
  pending = { sql: editor.sql, plan: inspect };
  selectPanel(inspect ? 'plan' : 'rows');
  setBusy(true);
  runtime.textContent = 'Running…';
  worker.postMessage({ type: 'execute', ...pending });
}

function receive({ results, duration }) {
  const { sql, plan } = pending;
  const { html, error } = summarize(results);
  const caption = (error ? 'Error · ' : '') + duration.toFixed(2) + ' ms';
  pending = null;
  setBusy(false);
  if (plan) {
    selectPanel('plan');
    output.innerHTML = html;
    runtime.textContent = caption;
  } else {
    last = { html, caption };
    history.unshift({ sql, caption });
    if (history.length > 20) history.pop();
    showRows();
  }
  output.scrollTo(0, 0);
}

function unavailable(message) {
  worker?.terminate();
  plan.disabled = run.disabled = true;
  status.textContent = 'Offline';
  output.setAttribute('aria-busy', 'false');
  output.textContent = 'Could not start the browser database. Reload to try again. ' + message;
  runtime.textContent = '';
}

function start() {
  const { module, binary } = lab.dataset;
  worker = new Worker(lab.dataset.worker, { type: 'module' });
  worker.onerror = event => unavailable(event.message || 'Worker unavailable.');
  worker.onmessage = ({ data }) => {
    switch (data.type) {
      case 'ready':
        setBusy(false);
        if (editor.sql === editor.initial) submit();
        else showRows();
        break;
      case 'schema': showCatalog(data); break;
      case 'output': receive(data); break;
      case 'unavailable': unavailable(data.message); break;
    }
  };
  worker.postMessage({ type: 'start', module, binary, setup: editor.setup });
}

run.addEventListener('click', () => submit());
plan.addEventListener('click', () => submit(true));
lab.querySelector('[data-panel="rows"]').addEventListener('click', showRows);
lab.querySelector('[data-panel="history"]').addEventListener('click', showHistory);
try {
  start();
} catch (error) {
  unavailable(String(error));
}
