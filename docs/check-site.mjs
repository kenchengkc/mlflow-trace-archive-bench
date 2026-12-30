import assert from 'node:assert/strict';
import { existsSync, readFileSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gunzipSync } from 'node:zlib';
import { load } from 'cheerio';
import MarkdownIt from 'markdown-it';
import { parseSrcset } from 'srcset';

const output = fileURLToPath(new URL('../_site/', import.meta.url));
const guides = ['strategy-study', 'finder', 'ingestion', 'archive-read-outcomes'];
const routes = ['', ...guides.map(slug => `guides/${slug}/`)];
const pages = new Map(routes.map(route => [
  route, load(readFileSync(join(output, route, 'index.html'), 'utf8')),
]));
const base = new URL(pages.get('')('link[rel="canonical"]').attr('href'));
const md = new MarkdownIt({ html: true });

for (const [route, $] of pages) {
  const address = new URL(route, base);
  const attrs = (selector, name) => $(selector).map((_, el) => $(el).attr(name)).get();
  const destinations = selector => attrs(selector, 'href').map(href => new URL(href, address).href);
  const sidebar = destinations('.site-nav a');
  const article = destinations('main article a');
  assert.equal($('link[rel="canonical"]').attr('href'), address.href);
  assert.deepEqual(destinations('.site-nav [aria-current="page"]'), [address.href]);
  for (const other of routes) {
    const url = new URL(other, base).href;
    assert(sidebar.includes(url), `${address}: missing sidebar link to ${url}`);
    if (!route && other) assert(article.includes(url), `Overview needs an article link to ${url}`);
  }

  const references = [
    ...attrs('[href]', 'href'), ...attrs('[src]', 'src'),
    ...attrs('[srcset]', 'srcset').flatMap(value => parseSrcset(value).map(source => source.url)),
  ];
  for (const ref of references) {
    const dest = new URL(ref, address);
    if (dest.origin !== base.origin) continue;
    assert(dest.pathname.startsWith(base.pathname), `${address}: ${ref} escapes the project path`);
    const relative = decodeURIComponent(dest.pathname.slice(base.pathname.length));
    const target = join(output, relative.endsWith('/') || !relative ? relative + 'index.html' : relative);
    assert(existsSync(target) && statSync(target).isFile(), `${address}: missing target ${ref}`);
    if (dest.hash && target.endsWith('.html')) {
      const page = pages.get(relative.replace(/index\.html$/, ''));
      const id = decodeURIComponent(dest.hash.slice(1));
      assert(page && page('[id]').toArray().some(el => page(el).attr('id') === id),
        `${address}: missing fragment ${ref}`);
    }
  }

  const outline = attrs('.page-outline a', 'href');
  assert(outline.length, `${address}: empty outline`);
  for (const img of $('article img')) {
    const chart = $(img);
    assert(chart.attr('alt')?.trim(), `${address}: missing chart description`);
    assert.equal(chart.closest('a.chart-link').attr('href'), chart.attr('src'), `${address}: full-size chart`);
  }
  if (!route) continue;
  const guideTables = $('article table').not('.batch-comparison table');
  assert.equal($('.table-scroll > table').length, guideTables.length, `${address}: scrollable tables`);
  assert.deepEqual(outline, attrs('article h2, article h3', 'id').map(id => '#' + id), `${address}: outline order`);

  // Derive expected elements and cross-guide references from the source on every build.
  const slug = route.split('/')[1];
  const source = new URL(`../results/${slug}/README.md`, import.meta.url);
  const original = load(md.render(readFileSync(source, 'utf8')), {}, false);
  assert.equal(guideTables.length, original('table').length, `${address}: README tables`);
  for (const selector of ['picture', 'picture source[srcset]', 'picture img[src]']) {
    assert.equal($('article').find(selector).length, original(selector).length, `${address}: ${selector}`);
  }
  const blocks = original('pre > code');
  assert.equal($('article .mermaid-diagram svg').length, blocks.filter('.language-mermaid').length);
  const expectedCode = blocks.not('.language-mermaid').map((_, el) => original(el).text()).get();
  assert.deepEqual($('article pre > code').map((_, el) => $(el).text()).get(), expectedCode);
  for (const setup of expectedCode.filter(code => code.includes('pip install'))) {
    assert.doesNotMatch(setup, /-m (bench|results)\.|results\/.*\.py/, `${address}: split setup from study commands`);
  }
  for (const link of original('a[href]')) {
    const ref = original(link).attr('href');
    const dest = new URL(ref, source);
    const other = guides.find(name => dest.pathname.endsWith(`/results/${name}/README.md`));
    if (dest.protocol === 'file:' && other) {
      const expected = new URL(`guides/${other}/${dest.search}${dest.hash}`, base);
      assert(article.includes(expected.href), `${address}: cross-guide link should stay on site: ${ref}`);
    }
  }
}
// A report can look correct even when two identical prompts were paired across releases.
const replay = load(readFileSync(join(output, 'retrieval/index.html'), 'utf8'));
const report = JSON.parse(replay('script#report[type="application/json"]').text());
const queries = new Map(report.queries.map(q => [q.id, q]));
assert.equal(report.queries.length, 210);
assert.equal(queries.size, 210);
const archive = new URL('../results/retrieval/archived.jsonl.gz', import.meta.url);
for (const line of gunzipSync(readFileSync(archive)).toString('utf8').trim().split('\n')) {
  const trace = JSON.parse(line);
  const [span] = trace.data.spans;
  const inputs = JSON.parse(span.attributes['mlflow.spanInputs']);
  const docs = JSON.parse(span.attributes['mlflow.spanOutputs']);
  const q = queries.get(inputs.query_id);
  assert(q, 'Unexpected or repeated archived query');
  assert.equal(q.cutoff, String(inputs.cutoff));
  assert.equal(q.span.trace_id, trace.info.trace_id);
  assert.equal(q.span.span_id, Buffer.from(span.span_id, 'base64').toString('hex'));
  assert.deepEqual(q.observed.map(h => [h.id, h.revision]),
    docs.map(d => [d.id, String(d.metadata.revision)]));
  queries.delete(q.id);
}
assert.equal(queries.size, 0, 'Missing archived queries');

const strategy = pages.get('guides/strategy-study/');
const batches = strategy('.batch-comparison tbody');
const scopes = strategy('#experiment-scope option');
const depths = strategy('#archive-depth option');
assert.equal(scopes.length * depths.length, 15);
assert.equal(batches.length, scopes.length * depths.length);
const initial = batches.not('[hidden]');
assert.equal(initial.length, 1);
assert.equal(initial.attr('data-scope'), strategy('#experiment-scope').val());
assert.equal(initial.attr('data-depth'), strategy('#archive-depth').val());
for (const scope of scopes) {
  for (const depth of depths) {
    const group = batches.filter(`[data-scope="${strategy(scope).val()}"][data-depth="${strategy(depth).val()}"]`);
    assert.equal(group.length, 1, 'Each filter combination needs one comparison');
    assert.equal(group.find('td').length, 12);
    assert(!group.text().includes('NaN'));
  }
}
console.log(`Checked links, navigation, outlines, and README rendering on ${pages.size} pages.`);
