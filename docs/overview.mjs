import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { gunzipSync } from 'node:zlib';
import { load as parse } from 'cheerio';

const strategies = { global: 'Global scan', per_experiment: 'Per experiment', bounded_probe: 'Bounded probe' };

const count = n => n.toLocaleString('en-US');
const ms = n => n.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });

function median(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const middle = sorted.length >> 1;
  return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
}

// Same calculation as `summarize.py --with-planning`.
function planningAndExecution({ samples_ms, planning_samples_ms }) {
  assert.equal(samples_ms.length, planning_samples_ms.length);
  return median(samples_ms.map((time, i) => time + planning_samples_ms[i]));
}

function only(values, message) {
  const unique = [...new Set(values)];
  assert.equal(unique.length, 1, `${message}: ${unique}`);
  return unique[0];
}

function timingList(times, longest) {
  const fastest = Math.min(...times.values());
  return [...times].map(([name, time]) => {
    const best = time === fastest;
    return `<li${best ? ' class="fastest"' : ''}><span>${name}${best ? '<span class="sr-only"> (fastest)</span>' : ''}</span>
          <span>${ms(time)} ms</span><i style="width:${(100 * time / longest).toFixed(1)}%"></i></li>`;
  }).join('\n        ');
}

// Every measured number on the overview comes from a saved report, so the page cannot drift from it.
export function fillOverview(template, repo) {
  const load = file => {
    const bytes = readFileSync(path.join(repo, 'results', file));
    return JSON.parse(file.endsWith('.gz') ? gunzipSync(bytes) : bytes);
  };
  const values = {};

  const study = load('strategy-study/matched-queues.json.gz');
  const saved = load('strategy-study/queue-positions.json');
  const times = study.cases.map(({ strategies: measured }) => new Map(
    Object.entries(strategies).map(([key, name]) => [name, planningAndExecution(measured[key])]),
  ));
  const longest = Math.max(...times.flatMap(lane => [...lane.values()]));
  const queues = study.cases.map((queue, i) => {
    const { position_gaps: gaps, ...evidence } = saved.queues[i];
    for (const [key, value] of Object.entries(evidence)) assert.equal(value, queue[key], `queue-positions.json: ${key}`);
    values[`${queue.layout}_times`] = timingList(times[i], longest);
    values[`${queue.layout}_read`] = count(queue.kth_eligible_header_position);
    values[`${queue.layout}_prefix`] = queue.eligible_in_prefix;
    return { headers: queue.matching_headers, read: queue.kth_eligible_header_position, returned: queue.returned, gaps };
  });
  values.queue_data = JSON.stringify(queues);
  values.traces = count(only(study.cases.map(queue => queue.rows), 'trace counts'));
  values.headers = count(only(study.cases.map(queue => queue.matching_headers), 'matching headers'));
  values.probe_limit = only(study.cases.map(queue => queue.probe_limit), 'probe limits');
  values.postgres = study.postgres_settings.server_version.split(' ')[0];

  const finder = load('driver-study.json.gz').cases;
  for (const layout of ['oldest_first', 'scattered']) {
    const { measurements } = finder.find(queue => queue.layout === layout);
    values[`finder_${layout}`] = ms(median(measurements.mlflow.transaction_ms));
  }

  const runners = ['run-1/runner-1', 'run-1/runner-2', 'run-2/runner-1', 'run-2/runner-2']
    .map(name => load(`tag-upsert/${name}.json.gz`));
  for (const [mode, key] of [['stock', 'sql_before'], ['tag_upsert', 'sql_after']]) {
    values[key] = only(runners.flatMap(({ diagnostics, compared_pass_size: size }) => diagnostics
      .filter(queue => queue.workload === 'default' && queue.mode === mode)
      .flatMap(queue => queue.passes.filter(pass => pass.archived_count === size).map(pass => pass.sql_statements))),
    `${mode} SQL statements per pass`);
  }
  const savings = runners.map(({ summary }) => -summary.default.paired.median_difference_pct);
  values.pass_saving_min = Math.min(...savings).toFixed(1);
  values.pass_saving_max = Math.max(...savings).toFixed(1);

  const searches = ['linux', 'macos'].flatMap(host => load(`archive-read-outcomes/partial-batch-${host}.json.gz`).cases)
    .filter(search => search.state === 'persistent_last' && search.max_retries === 7);
  const downloads = reader => only(
    searches.filter(search => search.reader === reader).map(search => search.s3_gets), `${reader} S3 downloads`);
  values.gets_before = downloads('stock');
  values.gets_after = downloads('partial');
  assert.equal(only(searches.filter(search => search.reader === 'partial').map(search => search.waves[0].ids.length),
    'traces in the first response'), 9);

  const replay = gunzipSync(readFileSync(path.join(repo, 'results/retrieval/replay.html.gz'))).toString('utf8');
  const report = JSON.parse(parse(replay)('script#report[type="application/json"]').text());
  const release = Object.values(report.versions).at(-1);
  const calls = report.queries.filter(query => query.snapshot === release);
  const found = ranking => calls.flatMap(({ observed, [ranking]: expected }) => expected
    .map(hit => observed.some(({ id, revision }) => id === hit.id && revision === hit.revision)));
  const [searchable, published] = [found('searchable'), found('as_of')];
  const total = only([searchable.length, published.length], 'expected results');
  const hits = list => list.filter(Boolean).length;
  assert.equal(hits(searchable), total, 'Faiss missed a searchable result');
  Object.assign(values, {
    archived_calls: report.queries.length, replay_release: release,
    replay_searches: calls.length, replay_total: total,
    searchable_found: hits(searchable), published_found: hits(published), replay_missed: total - hits(published),
    published_share: (100 * hits(published) / total).toFixed(1),
  });

  const million = name => load(`strategy-study/${name}.json.gz`).cases[0].strategies;
  const [fresh, late] = [million('million-start'), million('million-late')];
  const [scan, probe] = [late.global, late.bounded_probe].map(planningAndExecution);
  Object.assign(values, {
    million_scan: ms(scan), million_probe: ms(probe),
    fresh_scan: ms(planningAndExecution(fresh.global)), fresh_probe: ms(planningAndExecution(fresh.bounded_probe)),
    sql_share: (100 * values.sql_after / values.sql_before).toFixed(1),
    gets_share: (100 * values.gets_after / values.gets_before).toFixed(1),
    million_share: (100 * probe / scan).toFixed(1),
  });

  return template.replace(/\{\{(\w+)\}\}/g, (match, key) => {
    assert(key in values, `No saved value for ${match} in overview.html`);
    return values[key];
  });
}
