import assert from 'node:assert/strict';
import { load } from 'cheerio';
import MarkdownIt from 'markdown-it';

// Keep the saved rankings and uncertainty flags even when displayed times are rounded.
export function batchComparison(markdown) {
  const $ = load(new MarkdownIt().render(markdown), {}, false);
  const columns = $('thead th').toArray().map(th => $(th).text());
  const rows = $('tbody tr').toArray().map(tr => Object.fromEntries(
    $(tr).children().toArray().map((td, i) => [columns[i], $(td).text()])
  ));
  const groups = Map.groupBy(rows, row => row['Experiment IDs'] + '/' + row.Archived);
  const labels = ['Returned', 'Global', 'Per experiment', 'Bounded probe'];
  const format = new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const bodies = [];
  for (const cases of groups.values()) {
    assert.deepEqual(cases.map(row => row.Batch), ['3', '100', '1,000'], 'Unexpected batch limits');
    const scope = cases[0]['Experiment IDs'];
    const depth = cases[0].Archived;
    const visible = scope === '1' && depth === '95%';
    const lines = labels.map(label => {
      const cells = cases.map(row => {
        if (label === 'Returned') return `<td>${row.Returned}</td>`;
        const ms = format.format(row[label]);
        const best = row['Lowest median'];
        if (!best.includes(label)) return `<td>${ms}</td>`;
        return `<td><strong>${ms}${best.endsWith('†') ? '†' : ''}</strong></td>`;
      });
      return `<tr><th scope="row">${label}</th>${cells.join('')}</tr>`;
    });
    bodies.push(`<tbody data-scope="${scope}" data-depth="${parseInt(depth)}"${visible ? '' : ' hidden'}>${lines.join('')}</tbody>`);
  }
  return `<div class="batch-filters" hidden>
    <label>Experiment scope
      <select id="experiment-scope">
        <option value="1">Frequent experiment 1</option>
        <option value="8">Rare experiment 8</option>
        <option value="1–8">All eight experiments</option>
      </select>
    </label>
    <label>Oldest eligible traces archived
      <select id="archive-depth">
        <option value="0">0%</option>
        <option value="50">50%</option>
        <option value="95" selected>95%</option>
        <option value="99">99%</option>
        <option value="100">100%</option>
      </select>
    </label>
  </div>
  <figure aria-live="polite">
    <table class="comparison" aria-label="Median planning and execution time in milliseconds by batch limit">
      <thead><tr><th scope="col">Batch limit</th><th scope="col">3</th><th scope="col">100</th><th scope="col">1,000</th></tr></thead>
      ${bodies.join('')}
    </table>
    <figcaption>Median planning and execution time in milliseconds. <strong>Bold</strong> marks the lowest median. † marks a gap within 5% or overlapping timing ranges. The archive percentage applies across all eight experiments.</figcaption>
  </figure>`;
}
