# MLflow Trace Archival Benchmark

This benchmark checks trace ordering and data integrity while measuring MLflow's PostgreSQL and S3 operations.

**Which query finds the next 100 traces fastest?** We archived 95% of eligible traces in two queues of 100,000 synthetic traces. Both had the same counts by experiment and span count. Changing which traces were archived reversed the ranking.

| Query | Oldest first | Scattered |
| --- | ---: | ---: |
| [Global scan](sql/candidates.sql) | 142.10 ms | **5.26 ms** |
| [Per experiment](sql/per_experiment.sql) | 154.00 ms | 42.07 ms |
| [Bounded probe](sql/bounded_probe.sql) | **36.27 ms** | 37.23 ms |

The 100th eligible trace was at header **85,489** in the oldest-first queue and **2,422** in the scattered queue. All three queries returned the same ordered IDs within each queue. Times are medians of six warm PostgreSQL 16.16 runs, including planning and execution. [How the queries work](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#three-queries-identical-answers) · [Query plans and timings](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#two-queues-with-95-archived)

## Quick start

Replay the saved results with Python 3.10+ and Git. This checkout skips the large ingestion traces.

```sh
git clone --depth 1 --filter=blob:none --sparse https://github.com/kenchengkc/mlflow-trace-archive-bench.git
cd mlflow-trace-archive-bench
git sparse-checkout set bench sql tests/selection results/strategy-study
python3 summarize.py results/strategy-study/matched-queues.json.gz --with-planning
```

Both rows should show **100** under **Returned**. Check the full 45-case table with `python3 -m unittest tests.selection.test_summarize`. The [live SQL benchmark](#reproduce-the-benchmark) works in this checkout. Run `git sparse-checkout disable` for the other studies.

## Selecting from one million traces

After an [operator reported](https://github.com/mlflow/mlflow/issues/24895) waiting minutes for three traces, MLflow [added an index](https://github.com/mlflow/mlflow/pull/24976). The indexed query selected 100 traces in **1.24 ms** on our fresh million-trace queue. After archiving the oldest 95% of eligible traces, the same query took **1,315.50 ms**. Checking the oldest 200 matching headers first cut that to **284.59 ms**.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="results/strategy-study/query-latency-dark.png">
  <img src="results/strategy-study/query-latency.png" alt="Time to select 100 traces. The global query was fastest on a fresh queue. The bounded probe was fastest after the oldest 95% had been archived.">
</picture>

Markers show median PostgreSQL planning and execution time across six runs. Whiskers show the observed range. [Exact timings and query plans](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#what-changed-at-one-million-traces)

## Reproduce the benchmark

[Install PostgreSQL](CONTRIBUTING.md#install-postgresql) on macOS or Linux with `initdb`, `pg_ctl`, and `psql` on your `PATH`. Run as a non-root user to build two small queues in a disposable cluster.

```sh
python3 matched_queues.py --rows 1000 --batch-size 3 --samples 2
```

The [fixture](bench/selection/queues.py) computes expected rows independently. The [timing harness](bench/selection/timing.py) verifies their order and rotates the query sequence. Use six samples to cover every order. The fastest query can change at this smaller scale.

## Other measurements

### Can we still evaluate a retriever after archiving its traces?

All **1,050 ranked document revisions** from a Faiss replay survived three
independent trips through PostgreSQL and MLflow's local archive. The harder
case was a missing archive file. MLflow returned a successful trace header
with no spans. Treating that as an empty search would blame the retriever
for lost data. [Explore the interactive replay](https://kenchengkc.github.io/mlflow-trace-archive-bench/retrieval/) · [Run the loss test](results/retrieval/)

### Archival and recovery

- [Proposed MLflow change](https://github.com/mlflow/mlflow/pull/28241). Writing both archival tags together cut SQL statements from 41 to 35 per three-trace pass. Median paired reductions in pass time ranged from **4.7% to 11.5%** across four PostgreSQL runners. [Timings and rollback checks](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#writing-both-archival-tags-in-one-statement)
- [Recovery prototype](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/#returning-healthy-traces-from-a-failed-batch). When one malformed archive blocked a batch of ten, retrying only that file cut S3 downloads **from 80 to 17**. The first response delivered nine healthy traces. Exhausting retries still took about four minutes.

### Concurrent ingestion

At 680 spans/s on macOS, we traced the batch containing the 95th-percentile span in each trial. Across 12 pairs of trials, 82 of 89 earlier requests blocked the client for at most 100 ms each. Together they accounted for **67% of the wait**. [Timing breakdown](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#what-blocked-the-client-at-680-spans-per-second) · [All 89 requests](results/otlp-sync/blockers-680.csv)

## Study guides

<a name="two-queues-with-95-archived"></a>[SQL strategies](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/) · <a name="through-mlflows-database-driver"></a><a name="deferring-the-fallback"></a><a name="from-1000-to-1001-experiments"></a>[Candidate finder](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/) · <a name="selection-during-trace-ingestion"></a><a name="larger-incoming-spans"></a><a name="where-the-64-kib-write-time-goes"></a><a name="inside-the-span-upsert"></a>[Ingestion](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/) · [Archive reads](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/)

## Contributing

[Driver setup, ordering tests and performance reports](CONTRIBUTING.md)

[![PostgreSQL benchmark CI](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/workflows/postgres.yml/badge.svg?branch=main)](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/workflows/postgres.yml)

## License

Copyright 2026 Ken Cheng. Distributed under the [Apache License 2.0](LICENSE).
