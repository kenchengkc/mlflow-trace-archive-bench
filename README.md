# MLflow Trace Archival Benchmark

**The fastest query for finding traces to archive depends on which traces are already archived.** MLflow records each run of an AI application as a trace and can move old traces out of PostgreSQL. To do that, it needs the oldest 100 that are ready. We archived 95% of eligible traces in two queues of 100,000 synthetic traces, oldest first in one and scattered through time in the other. The fastest query changed.

<a href="https://kenchengkc.github.io/mlflow-trace-archive-bench/">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="results/strategy-study/queue-maps-dark.png">
  <img src="results/strategy-study/queue-maps.png" alt="Two maps of the same trace headers, oldest first. With the oldest archived first, the global scan reads 85,489 headers and the bounded probe is fastest at 36.27 ms. With archiving scattered through time, the global scan reads 2,422 headers and is fastest at 5.26 ms.">
</picture>
</a>

| Query | How it finds 100 traces | Oldest first | Scattered |
| --- | --- | ---: | ---: |
| [Global scan](sql/candidates.sql) | Walks traces from the oldest until 100 qualify | 142.10 ms | **5.26 ms** |
| [Per experiment](sql/per_experiment.sql) | Finds the oldest 100 in each experiment, then merges them | 154.00 ms | 42.07 ms |
| [Bounded probe](sql/bounded_probe.sql) | Checks the oldest 200, then searches the whole queue if fewer than 100 qualify | **36.27 ms** | 37.23 ms |

Each cell is one trace header that matches the query’s experiments, age and status, oldest at top left. All three queries returned the same ordered IDs within each queue. Times are medians of six warm PostgreSQL 16.16 runs on a simplified schema, including planning. [Replay the scans](https://kenchengkc.github.io/mlflow-trace-archive-bench/) · [Query plans and timings](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#two-queues-with-95-archived)

## Quick start

Read the saved results with Git and Python 3.10 or later. This checkout skips the large ingestion traces.

```sh
git clone --depth 1 --filter=blob:none --sparse https://github.com/kenchengkc/mlflow-trace-archive-bench.git
cd mlflow-trace-archive-bench
git sparse-checkout set bench sql tests/selection results/strategy-study
python3 summarize.py results/strategy-study/matched-queues.json.gz --with-planning
```

Both rows should show 100 under **Returned**. The lowest median changes from **Bounded probe** to **Global**. Run `git sparse-checkout disable` to fetch the other studies.

## Reproduce the benchmark

[Install PostgreSQL](CONTRIBUTING.md#install-postgresql) on macOS or Linux and run as a non-root user. This builds two small queues in a temporary database and checks every query’s answer against rows computed separately.

```sh
python3 matched_queues.py --rows 1000 --batch-size 3 --samples 2
```

The fastest query can change at this smaller scale. Leave out the options to repeat the full comparison.

## Other results

- **Test a 10 ms retrieval budget.** Across three rounds on Quora and CQADupStack, both rankers stayed under 5.8 ms at p95 with the index locked in RAM. [Check the timings against the original rankings and all 833,220 spans](results/retrieval/coverage.md#keeping-retrieval-under-10-ms).
- **Check which requests made it into PostgreSQL.** The SDK read all 92,580 traces in four retrieval trials on MLflow 3.19.0. Only 39,205 had spans in the database. [See how the missing calls affected ranking scores and verify the merged fix](results/retrieval/coverage.md).
- **Reproduce missing spans after HTTP 200.** In an eleven-trace request, ten competing inserts caused MLflow to drop the only uncontested span. [Run the PostgreSQL reproduction and compare the patch](results/retrieval/live.md#reproduce-the-missing-spans)
- **Check a reranker against the same 50 candidates.** A change recovered 89 of 105 dropped Quora duplicates. We replayed it on twelve Stack Exchange forums and checked the 10 ms retrieval budget separately in each serving order. [Inspect the latency trials and run the verifier](results/retrieval/live.md#verify-a-reranker)
- **Check a real retrieval rollout before and after archival.** Two retrievers searched 522,931 public questions. The benchmark checks each candidate list, final ranking and span duration against the application and PostgreSQL. [Measure your own retriever](results/retrieval/live.md) · [Explore the Quora results](https://kenchengkc.github.io/temporal-correctness/quora.html)
- **Write both archive tags in one statement.** A [proposed MLflow change](https://github.com/mlflow/mlflow/pull/28241) cuts a three-trace archival pass from 41 to 35 SQL statements. In paired rounds, the median time saved per pass was 4.7% to 11.5% across four PostgreSQL runners. [Timings and rollback checks](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#writing-both-archival-tags-in-one-statement)
- **Retry only the damaged archive.** One malformed archive blocked a batch of ten. A prototype returned the nine healthy traces in its first response and cut S3 downloads from 80 to 17. Exhausting all retries still took about four minutes. [Recovery study](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/sdk-retries/#returning-healthy-traces-from-a-failed-batch)
- **Evaluate a retriever from archived traces.** All 1,050 ranked results from 210 recorded Faiss searches survived three independent trips through PostgreSQL and MLflow's local archive. For a missing archive file MLflow returned a successful header with no spans. The exporter catches that failure before it can count as an empty retrieval. [Export your own runs](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/retrieval/export/) · [Open the replay](https://kenchengkc.github.io/mlflow-trace-archive-bench/retrieval/) · [Run the loss test](results/retrieval/)
- **Select from one million traces.** An [operator reported](https://github.com/mlflow/mlflow/issues/24895) waiting minutes for three traces, and MLflow [added an index](https://github.com/mlflow/mlflow/pull/24976). The indexed query took 1.24 ms on a fresh queue and 1,315.50 ms after the oldest 95% were archived. The bounded probe took 284.59 ms on that second queue. [Ranges and query plans](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#what-changed-at-one-million-traces)
- **Find what delays a client at 680 spans/s.** Across 12 pairs of trials on macOS, 82 of 89 earlier requests blocked the client for at most 100 ms each. Together they made up 67% of the wait. [Timing breakdown](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/backlog-680-spans/#what-blocked-the-client-at-680-spans-per-second)

## Study guides

- <a name="two-queues-with-95-archived"></a>[SQL query strategies](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/)
- <a name="through-mlflows-database-driver"></a><a name="deferring-the-fallback"></a><a name="from-1000-to-1001-experiments"></a>[MLflow’s candidate finder](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/)
- <a name="selection-during-trace-ingestion"></a><a name="larger-incoming-spans"></a><a name="where-the-64-kib-write-time-goes"></a><a name="inside-the-span-upsert"></a>[Concurrent trace ingestion](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/), from slow writes to storage reuse and archive reads
- [Archive read failures](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/) and [SDK retries](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/sdk-retries/)

The measurements behind every guide are in [results](results/). To rerun a study, test a query or report a result, see [Contributing](CONTRIBUTING.md).

[![PostgreSQL benchmark CI](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/workflows/postgres.yml/badge.svg?branch=main)](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/workflows/postgres.yml)

## License

Copyright 2026 Ken Cheng. Distributed under the [Apache License 2.0](LICENSE).
