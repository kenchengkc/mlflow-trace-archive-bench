# MLflow Trace Archival Benchmark

**Two queues, 95% archived. Which query wins?** We started with two identical PostgreSQL queues of 100,000 synthetic traces. Changing which eligible traces we archived flipped the fastest query for selecting the next 100.

| Archive layout | Global scan | Bounded probe |
| --- | ---: | ---: |
| Oldest first | 142.10 ms | **36.27 ms** |
| Scattered | **5.26 ms** | 37.23 ms |

The global scan checked 85,489 matching headers to find the 100th eligible trace in the first queue and 2,422 in the second. All three queries returned the same ordered IDs within each queue. Times are medians of six warm PostgreSQL 16.16 runs including planning and execution. [Compare all three queries](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#two-queues-with-95-archived)

## Archival and recovery

- **[Proposed MLflow change](https://github.com/mlflow/mlflow/pull/28241).** Writing both archival tags together cut SQL statements from 41 to 35 per three-trace pass. With default tags, the median paired reduction in full pass time ranged from 4.7% to 11.5% across four PostgreSQL runners. [Timings and rollback checks](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#writing-both-archival-tags-in-one-statement)
- **[Recovery prototype](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/#returning-healthy-traces-from-a-failed-batch).** When one malformed archive blocked a batch of ten, retrying only that file cut S3 downloads from 80 to 17. The first response delivered nine healthy traces. Exhausting retries still took about four minutes.

## Quick start

With Git and Python 3.10+, inspect the saved results for both queues using only the standard library.

```sh
git clone https://github.com/kenchengkc/mlflow-trace-archive-bench.git
cd mlflow-trace-archive-bench
python3 summarize.py results/strategy-study/matched-queues.json.gz --with-planning
```

Both rows should show 100 under **Returned**. The lowest median changes from **Bounded probe** to **Global**. Add `--buffers` to count database page accesses, including repeat visits.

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

## Results

MLflow added an index after an operator reported waiting minutes to select three traces. On our one-million-trace fixture, the indexed global query selected 100 traces in **1.24 ms** on a fresh queue. After the oldest 95% of eligible traces were archived, it took **1,315.50 ms**. A query that first checks the oldest 200 matching headers took **284.59 ms** on that late batch. [Operator report](https://github.com/mlflow/mlflow/issues/24895) · [Upstream fix](https://github.com/mlflow/mlflow/pull/24976)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="results/strategy-study/query-latency-dark.png">
  <img src="results/strategy-study/query-latency.png" alt="Time to select 100 traces. The global query was fastest on a fresh queue. The bounded probe was fastest after the oldest 95% had been archived.">
</picture>

Markers show median PostgreSQL planning and execution time across six runs. Whiskers show the observed range. [Exact timings and query plans](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#what-changed-at-one-million-traces)

## Study guides

| Guide | Selected results |
| --- | --- |
| [SQL query strategies](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/) | <a name="two-queues-with-95-archived"></a>[Queue layout changed the fastest query at 95% archived](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#two-queues-with-95-archived) · [Frequent and rare experiments](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#how-experiment-scope-changes-the-result) |
| [MLflow’s candidate finder](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/) | <a name="through-mlflows-database-driver"></a>[Driver vs. raw SQL](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#through-mlflows-database-driver) · <a name="deferring-the-fallback"></a>[Two-step selection](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#deferring-the-fallback) · <a name="from-1000-to-1001-experiments"></a>[Experiment 1,001 triggered a second query](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#from-1000-to-1001-experiments) · [Write both archival tags in one statement](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#writing-both-archival-tags-in-one-statement) |
| [Concurrent trace ingestion](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/) | <a name="selection-during-trace-ingestion"></a>[Selection during writes](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#selection-during-trace-ingestion) · <a name="larger-incoming-spans"></a>[64 KiB spans cut write throughput by about 25%](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#larger-incoming-spans) · <a name="where-the-64-kib-write-time-goes"></a>[Write timings](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#where-the-64-kib-write-time-goes) · <a name="inside-the-span-upsert"></a>[Inside the span upsert](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#inside-the-span-upsert) · [Growing agent traces](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#growing-agent-traces) · [Usage summaries](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#recomputing-usage-without-full-span-reads) · [Storage reuse over four retention cycles](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#rolling-retention-with-live-traces) · [PostgreSQL and S3 read latency](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#reading-traces-from-postgresql-and-s3) · [Single-GET comparison](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#reading-an-archived-trace-with-one-s3-get) · [Retry and checksum comparison](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#recovering-a-single-get-with-checksum-validation) |
| [Archive read failures](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/) | [Recovering 31 healthy traces](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/#recovering-healthy-traces-from-a-failed-batch) · [Stock SDK retries](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/#what-the-python-client-retries) · [Returning healthy traces while failed IDs retry](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/#returning-healthy-traces-from-a-failed-batch) |

[Documentation home](https://kenchengkc.github.io/mlflow-trace-archive-bench/) · [Project roadmap](ROADMAP.md)

## Contributing

Run a database-free check, contribute an ordering test, or share a PostgreSQL result. The [contributor guide](CONTRIBUTING.md) covers setup, tests, and what to include in a performance report.

[![PostgreSQL benchmark CI](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/workflows/postgres.yml/badge.svg?branch=main)](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/workflows/postgres.yml)

## License

Copyright 2026 Ken Cheng. Distributed under the [Apache License 2.0](LICENSE).
