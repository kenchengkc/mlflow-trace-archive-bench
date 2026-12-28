# MLflow trace archival after streaming

[MLflow #29501](https://github.com/mlflow/mlflow/pull/29501) changed how spans reach the archive. Does writing both tags together still reduce database work?

[PR #28241](https://github.com/mlflow/mlflow/pull/28241) replaces two `session.merge` calls with one two-row upsert per trace. On PostgreSQL 16.16, the finalizer saved **two SQL statements per trace**. All 480 full diagnostic passes returned the counts below for their respective implementations.

| SQL statements per three-trace pass | Upstream | With #28241 |
| --- | ---: | ---: |
| Complete archive pass | 50 | 44 |
| Finalization alone | 24 | 18 |

[Workflow and per-pass data](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/52331054684) · [MLflow baseline](https://github.com/mlflow/mlflow/commit/3a1c74db31fd27efe41e6dbbc903f4968ca12511) · [Patch](https://github.com/kenchengkc/mlflow/commit/4a010c8e6fbab718d3e82d9bf78dd50f35678342)

## Time per archive pass

The patch was faster in **26 of 32** paired rounds with default tags and **28 of 32** with 50 extra tags. Timing varied by runner. These measurements cover small traces with local storage. Network storage and larger payloads may change the share of time spent writing tags.

Each runner compared fresh queues of 92 traces across eight paired rounds per workload. Each trace had two spans and either the default tags or 50 extra user tags. Runners 2 and 4 reversed the order used by 1 and 3. Each queue produced 30 full passes of three traces, a partial pass and an empty pass. Only full passes contributed to the timing comparison.

The time columns show medians across 240 full passes per implementation in each row. For the paired change, first compute the percentage change in each round's median, then take the median of those eight changes. Negative values favor the patch. SQL counting ran separately from timing. All runs used local artifact storage.

| Runner | Extra tags | Upstream (ms) | Patch (ms) | Paired change | Faster rounds |
| --- | ---: | ---: | ---: | ---: | ---: |
| [1](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/52331054684/job/161849946526) | 0 | 29.835 | 27.772 | -5.11% | 5/8 |
| [1](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/52331054684/job/161849946526) | 50 | 32.528 | 29.949 | -6.81% | 7/8 |
| [2](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/52331054684/job/161849946455) | 0 | 26.377 | 25.504 | -2.58% | 7/8 |
| [2](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/52331054684/job/161849946455) | 50 | 27.738 | 26.727 | -2.39% | 7/8 |
| [3](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/52331054684/job/161849946634) | 0 | 19.502 | 18.541 | -4.64% | 6/8 |
| [3](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/52331054684/job/161849946634) | 50 | 21.905 | 20.407 | -6.54% | 7/8 |
| [4](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/52331054684/job/161849946022) | 0 | 27.112 | 26.009 | -6.08% | 8/8 |
| [4](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/52331054684/job/161849946022) | 50 | 29.747 | 27.566 | -7.57% | 7/8 |

<details>
<summary>Percentage change in each round’s median pass time</summary>

| Runner | Extra tags | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 8.800 | -10.584 | 1.256 | -16.032 | -16.565 | -4.587 | 4.594 | -5.637 |
| 1 | 50 | -14.183 | -18.953 | -2.452 | -4.621 | -9.006 | 1.076 | -0.846 | -12.887 |
| 2 | 0 | -1.746 | -10.572 | -3.503 | -3.044 | -4.404 | -2.119 | -1.614 | 6.168 |
| 2 | 50 | -0.435 | -2.203 | -3.240 | -2.569 | -8.047 | 7.483 | -1.072 | -10.105 |
| 3 | 0 | -23.674 | -0.052 | 12.120 | -6.849 | -7.658 | 1.219 | -12.128 | -2.429 |
| 3 | 50 | -9.926 | 8.614 | -2.308 | -5.639 | -5.503 | -7.450 | -13.672 | -20.482 |
| 4 | 0 | -3.532 | -6.800 | -10.694 | -1.059 | -7.964 | -10.083 | -1.299 | -5.368 |
| 4 | 50 | -12.610 | -9.677 | 1.488 | -4.039 | -10.861 | -13.537 | -4.577 | -5.455 |

</details>

## Correctness checks

- The harness checked selection order and tag values for all 11,776 traces in the timed queues. It read back all 23,552 spans after timing. Separate tests covered rollback on a rejected archive URI, an existing URI, and a concurrent writer updating a span after upload. The stale finalization was rejected and retry preserved the newer span and user tag.
- [#28241](https://github.com/mlflow/mlflow/pull/28241) passed 168 archival tests on each of SQLite and PostgreSQL, with 12 skipped on each.
- [#28146](https://github.com/mlflow/mlflow/pull/28146) passed 170 archival tests per database with 12 skipped. Removing the trace-ID tie-break in a separate SQLite check returned `tr-b, tr-c` in place of `tr-a, tr-b` in both workspace modes.
- [#28359](https://github.com/mlflow/mlflow/pull/28359) passed 148 artifact tests. The new assertions for a missing file and a permission error both failed against the original warning. The patch identifies the exception class and keeps exception messages out of the warning.

## Reproduction

The [workflow at the tested revision](https://github.com/kenchengkc/mlflow-trace-archive-bench/blob/5927653d8cd0e87a9659e8e5511e5bd79a078e4e/.github/workflows/streaming-archive.yml) pins the upstream commit and each of the three PR commits. It extracts and applies each patch separately for the upstream tests. For the timing comparison, [the harness](bench/archival/tag_upsert_finalizer.py) installs the same diff hunk on the trace store for the patched queues only. The [study](bench/archival/three_key_study.py) checks the order and contents of the archived traces before producing a report.

The benchmark used SQLAlchemy 2.0.58 and psycopg2 2.9.13. Each runner wrote a compressed JSON report with timings, counts and readback checks. The tables above preserve the paired results after the run artifacts expire.

The [initial run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/52329736925) used one runner. It saved the same six statements per pass and was faster in five of eight rounds for each workload. The four-runner comparison above uses a separate set of runs.
