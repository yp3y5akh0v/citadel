(() => {
  const source = document.getElementById('sqlBenchmarks');
  if (!source) return;
  const benchmarks = JSON.parse(source.textContent);
  const mean = (samples) => samples.reduce((sum, value) => sum + value, 0) / samples.length;
  const fmtNumber = (value) => Number(value.toPrecision(3)).toLocaleString('en-US', {
    useGrouping: false, maximumSignificantDigits: 3,
  });
  const fmtRatio = (ratio) => fmtNumber(ratio) + '×';
  const fmtTime = (ns) => {
    const [scale, unit] = [[1e9, 's'], [1e6, 'ms'], [1e3, 'us'], [1, 'ns']]
      .find(([scale]) => ns >= scale || scale === 1);
    return fmtNumber(ns / scale) + ' ' + unit;
  };
  const renderBench = (id, data) => {
    const body = document.getElementById(id);
    if (!body) return;
    const rows = data.map(({ name, samples_ns }) => {
      const citadel = mean(samples_ns.citadel);
      const sqlite = mean(samples_ns.sqlite);
      return { name, citadel, sqlite, ratio: sqlite / citadel };
    });
    const maxLog = Math.max(0, ...rows.map(({ ratio }) => Math.log10(ratio)));
    const frag = document.createDocumentFragment();
    rows.forEach(({ name, citadel, sqlite, ratio }) => {
      const faster = ratio > 1;
      const width = faster ? Math.min(100, Math.max(6, Math.log10(ratio) / maxLog * 100)) : 0;
      const comparison = faster
        ? `<div class="bar"><i style="width:${width.toFixed(1)}%"></i></div>`
        : `<span class="relative-neutral">${ratio < 1 ? 'SQLite ' + fmtRatio(1 / ratio) + ' faster' : 'Equal measured time'}</span>`;
      const row = document.createElement('tr');
      const label = name.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
      row.innerHTML = `
        <th scope="row" class="name mono">${label}</th>
        <td>${comparison}</td>
        <td class="num">${fmtTime(citadel)}</td>
        <td class="num">${fmtTime(sqlite)}</td>
        <td class="ratio${faster ? '' : ' ratio-neutral'}">${fmtRatio(ratio)}</td>`;
      frag.appendChild(row);
    });
    body.appendChild(frag);
  };
  renderBench('benchTable', benchmarks.execution);
  renderBench('memoTable', benchmarks.cached);
})();
