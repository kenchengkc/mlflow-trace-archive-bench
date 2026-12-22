# MLflow Trace Archival Benchmark

This benchmark measures how quickly MLflow selects, archives, and reads traces using PostgreSQL and S3-compatible storage. It checks trace order, span contents, and usage totals.

**Which query finds the next 100 traces fastest?** We archived 95% of eligible traces in two identical queues of 100,000 synthetic traces. Archiving the oldest first favored the bounded probe. Scattering archives across time favored the global scan.

| Query | Oldest first | Scattered |
| --- | ---: | ---: |
| Global scan | 142.10 ms | **5.26 ms** |
| Per experiment | 154.00 ms | 42.07 ms |
| Bounded probe | **36.27 ms** | 37.23 ms |

The global scan checked **85,489** trace headers to find the 100th eligible trace in the oldest-first queue and **2,422** in the scattered queue. All three queries returned the same ordered IDs within each queue. Times are medians of six warm PostgreSQL 16.16 runs, including planning and execution. [How the queries work](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#three-queries-identical-answers) · [Query plans and timings](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#two-queues-with-95-archived)

## Quick start

Inspect the saved results with Git and Python 3.10 or later. The script uses only the standard library.

```sh
git clone https://github.com/kenchengkc/mlflow-trace-archive-bench.git
cd mlflow-trace-archive-bench
python3 summarize.py results/strategy-study/matched-queues.json.gz --with-planning
```

Both rows should show **100** under **Returned**. The lowest median changes from **Bounded probe** to **Global**. Add `--buffers` to count database page accesses, including repeat visits.

## Results

### Concurrent ingestion

At 680 spans/s on macOS, we traced the batch containing the span at the 95th percentile of latency in each trial. Across 12 pairs of trials, 82 of 89 earlier requests blocked the client for 100 ms or less apiece. Together they accounted for **67% of the time those batches spent waiting**.

[See the chart by pair](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#what-blocked-the-client-at-680-spans-per-second) · [Inspect all 89 blocking requests](results/otlp-sync/blockers-680.csv)

Use the saved measurements to separate estimated PostgreSQL waits, time overlapping Python garbage collection, other server time, and client overhead.

```sh
python3 -m results.ingestion.compare_otlp_backlog \
  results/otlp-sync/macos-separate-storage.json.gz --output blockers-680.csv
```

### Archival and recovery

- **[Proposed MLflow change](https://github.com/mlflow/mlflow/pull/28241).** Writing both archival tags together cut SQL statements from 41 to 35 per three-trace pass. With default tags, the median paired reduction in full pass time ranged from 4.7% to 11.5% across four PostgreSQL runners. [Timings and rollback checks](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#writing-both-archival-tags-in-one-statement)
- **[Recovery prototype](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/#returning-healthy-traces-from-a-failed-batch).** When one malformed archive blocked a batch of ten, retrying only that file cut S3 downloads from 80 to 17. The first response delivered nine healthy traces. Exhausting retries still took about four minutes.

### Selecting from one million traces

MLflow added an index after an operator reported waiting minutes to select three traces. On our one-million-trace fixture, the indexed global query selected 100 traces in **1.24 ms** on a fresh queue. After the oldest 95% of eligible traces were archived, it took **1,315.50 ms**. A query that first checks the oldest 200 matching headers took **284.59 ms** on that late batch. [Operator report](https://github.com/mlflow/mlflow/issues/24895) · [Upstream fix](https://github.com/mlflow/mlflow/pull/24976)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="results/strategy-study/query-latency-dark.png">
  <img src="results/strategy-study/query-latency.png" alt="Time to select 100 traces. The global query was fastest on a fresh queue. The bounded probe was fastest after the oldest 95% had been archived.">
</picture>

Markers show median PostgreSQL planning and execution time across six runs. Whiskers show the observed range. [Exact timings and query plans](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#what-changed-at-one-million-traces)

## Reproduce the benchmark

For a first live run, install PostgreSQL on macOS or Linux and put `initdb`, `pg_ctl`, and `psql` on your `PATH`. Run as a non-root user. This command builds two 1,000-trace queues in a disposable local cluster, checks their ordered results, and prints the timings. [Installation commands](CONTRIBUTING.md#install-postgresql)

```sh
python3 matched_queues.py --rows 1000 --batch-size 3 --samples 2
```

Look for a timing row for each layout. The fastest query can change at this smaller scale.

For studies that call MLflow’s tracking store, install the pinned dependencies in a virtual environment. [Run the finder](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#reproduce-these-studies) · [Run concurrent ingestion](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#reproduce-the-studies)

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-driver.txt
```

## Study guides

| Guide | Explore |
| --- | --- |
| [SQL query strategies](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/) | <a name="two-queues-with-95-archived"></a>[Queue layout](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#two-queues-with-95-archived) · [Batch sizes across 45 workloads](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#compare-batch-sizes) |
| [MLflow’s candidate finder](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/) | <a name="through-mlflows-database-driver"></a>[Driver vs. raw SQL](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#through-mlflows-database-driver) · <a name="deferring-the-fallback"></a>[Two-step selection](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#deferring-the-fallback) · <a name="from-1000-to-1001-experiments"></a>[1,000 vs. 1,001 experiments](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#from-1000-to-1001-experiments) |
| [Concurrent trace ingestion](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/) | <a name="selection-during-trace-ingestion"></a>[Selection during writes](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#selection-during-trace-ingestion) · <a name="larger-incoming-spans"></a>[64 KiB spans](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#larger-incoming-spans) · <a name="where-the-64-kib-write-time-goes"></a>[Write timings](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#where-the-64-kib-write-time-goes) · <a name="inside-the-span-upsert"></a>[Span upserts](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#inside-the-span-upsert) |
| [Storage and readback](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#storage-after-archival-and-vacuum) | [Space reuse](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#rolling-retention-with-live-traces) · [PostgreSQL vs. S3](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#reading-traces-from-postgresql-and-s3) · [Retries and checksums](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#recovering-a-single-get-with-checksum-validation) |
| [Archive read failures](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/) | [Diagnose empty or failed reads](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/#what-callers-see) · [SDK retries](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/#what-the-python-client-retries) |

[Documentation home](https://kenchengkc.github.io/mlflow-trace-archive-bench/) · [Project roadmap](ROADMAP.md)

## Contributing

Run a database-free check, contribute an ordering test, or share a PostgreSQL result. The [contributor guide](CONTRIBUTING.md) covers setup, tests, and what to include in a performance report.

[![PostgreSQL benchmark CI](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/workflows/postgres.yml/badge.svg?branch=main)](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/workflows/postgres.yml)

## License

Copyright 2026 Ken Cheng. Distributed under the [Apache License 2.0](LICENSE).
