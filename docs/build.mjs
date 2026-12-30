import { copyFileSync, mkdirSync, readFileSync, statSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { gunzipSync } from 'node:zlib';
import { load } from 'cheerio';
import { batchComparison } from './batch-comparison.mjs';
import { guideRoutes } from './guides.mjs';
import { fillOverview } from './overview.mjs';
import { renderGuide } from './render-guide.mjs';

const docs = path.dirname(fileURLToPath(import.meta.url));
const repo = path.dirname(docs);
const output = path.join(repo, '_site');
const repoUrl = 'https://github.com/kenchengkc/mlflow-trace-archive-bench';
const siteUrl = 'https://kenchengkc.github.io/mlflow-trace-archive-bench/';
const template = readFileSync(path.join(docs, 'layout.html'), 'utf8');

// Each key is the first section in a group. A null label resumes the flat outline.
const outlineGroups = {
  'guides/finder/': {
    'through-mlflows-database-driver': 'Selecting candidates',
    'archive-three-traces-per-pass': 'Time per archival pass',
    'three-key-finalizer': 'Reading and writing tags',
    'reproduce-these-studies': null,
  },
};

function publishFile(source) {
  const dest = path.join(output, source);
  mkdirSync(path.dirname(dest), { recursive: true });
  copyFileSync(path.join(repo, source), dest);
}

// Resolve Markdown links against the README's repository location, then relocate
// them for the published page. Code and raw results keep their GitHub URLs.
function guideLink(source, root, value) {
  if (!value || value.startsWith('#') || value.startsWith('?') || /^(?:[a-z][\w+.-]*:|\/\/)/i.test(value)) {
    return value;
  }
  const url = new URL(value, `https://repo.invalid/${source}`);
  const target = decodeURIComponent(url.pathname.slice(1));
  const suffix = url.search + url.hash;
  if (guideRoutes.has(target)) return root + guideRoutes.get(target) + suffix;
  if (target === 'README.md') {
    if (url.hash === '#reproduce-the-benchmark') return root + url.search + '#local-benchmark';
    if (!url.hash || url.hash === '#quick-start') return root + suffix;
  }
  const info = statSync(path.join(repo, target)); // Fail the build on a broken repository link.
  if (/\.(?:png|jpeg|jpg|gif|svg|webp)$/i.test(target)) {
    publishFile(target);
    return root + url.pathname.slice(1) + suffix;
  }
  return repoUrl + (info.isDirectory() ? '/tree/main' : '/blob/main') + url.pathname + suffix;
}

// Relative path from a page back to the site root.
function rootFrom(route) {
  return '../'.repeat(route.split('/').length - 1) || './';
}

function writePage(route, content, outline, source) {
  const root = rootFrom(route);
  const $ = load(template.replaceAll('{{root}}', root));
  const article = $('main article').html(content);
  const comparison = article.find('.batch-comparison');
  if (comparison.length) {
    const matrix = readFileSync(path.join(repo, 'results/strategy-study/matrix.md'), 'utf8');
    comparison.prepend(batchComparison(matrix));
  }
  for (const img of article.find('img')) {
    const image = $(img);
    const chart = image.parent().is('picture') ? image.parent() : image;
    if (!chart.parent().is('a')) chart.wrap($('<a>').attr('href', image.attr('src')));
    chart.parent().addClass('chart-link').append('<span>Enlarge chart</span>');
  }
  const currentHref = root + route;
  $('.site-nav a').filter((_, a) => $(a).attr('href') === currentHref).attr('aria-current', 'page');
  const groups = new Map(Object.entries(outlineGroups[route] ?? {}));
  const list = $('.page-outline > ul');
  let items = list;
  for (const { title, level, id } of outline) {
    const groupTitle = groups.get(id);
    if (groupTitle === null) {
      items = list;
    } else if (groupTitle) {
      const group = $('<details name="outline"></details>');
      group.append($('<summary>').text(groupTitle));
      items = $('<ul>').appendTo(group);
      list.append($('<li>').append(group));
    }
    groups.delete(id);
    const li = $('<li>').toggleClass('outline-subheading', level > 2);
    li.append($('<a>').attr('href', '#' + id).text(title));
    items.append(li);
  }
  if (groups.size) throw new Error(`Missing outline sections for ${route}: ${[...groups.keys()]}`);

  if (!outline.length) {
    $('.page-outline').remove();
    $('.layout').addClass('wide');
  }
  if (source) {
    article.addClass('guide');
    const title = article.find('h1').first().text();
    const intro = article.children('p').clone();
    intro.find('a').remove();
    const description = intro.toArray().map(p => $(p).text().trim()).find(Boolean);
    $('title').text(`${title} | MLflow Trace Archival Benchmark`);
    $('meta[property="og:title"]').attr('content', title);
    $('meta[name="description"], meta[property="og:description"]').attr('content', description || title);
    $('meta[property="og:type"]').attr('content', 'article');
    $('meta[property^="og:image"]').remove();
    $('meta[name="twitter:card"]').attr('content', 'summary');
    $('footer nav').prepend($('<a>').attr('href', `${repoUrl}/blob/main/${source}`).text('View this page on GitHub'));
  }
  $('link[rel="canonical"]').attr('href', siteUrl + route);
  $('meta[property="og:url"]').attr('content', siteUrl + route);
  const dest = path.join(output, route);
  mkdirSync(dest, { recursive: true });
  writeFileSync(path.join(dest, 'index.html'), $.html());
}

mkdirSync(output, { recursive: true });
const replay = readFileSync(path.join(repo, 'results/retrieval/replay.html.gz'));
mkdirSync(path.join(output, 'retrieval'), { recursive: true });
writeFileSync(path.join(output, 'retrieval/index.html'), gunzipSync(replay));
for (const asset of ['style.css', 'ui.js', 'queue-map.js', 'llms.txt']) {
  copyFileSync(path.join(docs, asset), path.join(output, asset));
}
mkdirSync(path.join(output, 'fonts'), { recursive: true });
for (const font of ['inter', 'jetbrains-mono']) {
  const files = path.join(docs, 'node_modules/@fontsource-variable', font);
  copyFileSync(path.join(files, `files/${font}-latin-wght-normal.woff2`), path.join(output, `fonts/${font}.woff2`));
  copyFileSync(path.join(files, 'LICENSE'), path.join(output, `fonts/${font}-license.txt`));
}
publishFile('results/strategy-study/queue-maps.png'); // Social preview image in layout.html.
writePage('', fillOverview(readFileSync(path.join(docs, 'overview.html'), 'utf8'), repo), []);
for (const [source, route] of guideRoutes) {
  const markdown = readFileSync(path.join(repo, source), 'utf8');
  const guide = renderGuide(markdown, url => guideLink(source, rootFrom(route), url));
  writePage(route, guide.html, guide.outline, source);
}
