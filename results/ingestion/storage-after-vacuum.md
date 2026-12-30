# Storage after vacuum

**With 64 KiB of extra text per span, archiving the first of two batches left the tracking tables 46.9% smaller, at 38.25 MiB instead of 72.06 MiB.** The space came back when ordinary `VACUUM` removed empty pages from the end of PostgreSQL’s span storage. With small spans the tables ended only 24 KiB smaller. Across four retention cycles, archival avoided 17 MiB of payload-file growth per batch of 256 large spans. [All ingestion studies](README.md)

## Storage after archival and VACUUM

**With 64 KiB of extra text per span, archiving the first batch left the final tracking tables 46.9% smaller.** The database ended at 38.25 MiB with archival on and 72.06 MiB with it off. The second batch itself grew the database by about 35 MiB in both cases. Most of the difference appeared earlier, when ordinary `VACUUM` removed empty trailing pages from PostgreSQL’s out-of-line span storage (TOAST). [Phase snapshots and readback checks](../storage-reuse.json.gz) · [PostgreSQL space recovery](https://www.postgresql.org/docs/16/routine-vacuuming.html#VACUUM-FOR-SPACE-RECOVERY)

![Second-batch growth and final tracking-table size with archival on and off. The 64 KiB workload ends at 38.25 MiB with archival and 72.06 MiB without it.](storage-reuse.png)

Each row shows the median of three rounds in MiB. All three rounds produced the same byte counts. Second-batch growth is the change from immediately after `VACUUM` to the end of the run. Archive files are measured separately.

| Span workload | Archival | First batch | After archival step | After VACUUM | Second-batch growth | Final tracking tables | Archive files |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Small | Off | 2.76 | 2.76 | 2.88 | 0.81 | 3.69 | 0 |
| Small | On | 2.76 | 2.96 | 3.08 | 0.59 | 3.66 | 0.07 |
| +64 KiB | Off | 36.97 | 36.97 | 37.09 | 34.97 | 72.06 | 0 |
| +64 KiB | On | 36.97 | 37.17 | 3.27 | 34.98 | 38.25 | 32.09 |

On the large-span archival run, clearing the first batch left zero live span-payload bytes in the database. The span TOAST table and its index still occupied 34.42 MiB immediately afterward and 0.40 MiB after vacuuming. For small spans, archiving reduced second-batch growth from 832 to 600 KiB, but the final tracking tables were only 24 KiB smaller and the archive held 71.5 KiB.

Stock MLflow 3.18.0 committed 512 single-span traces in a fresh PostgreSQL 16.16 database. Each pair cloned that database. One copy archived all 512 traces to local files. Both ran ordinary `VACUUM` on every public table, then ingested the same 512 new traces. Automatic vacuuming was disabled on those tables and their TOAST storage to control the maintenance point. Small spans contained 399 bytes of serialized JSON. Adding a deterministic 64 KiB text attribute brought each span to 65,964 bytes. The database totals cover all ordinary public tables, their indexes and TOAST, excluding WAL and system catalogs. Artifact sizes are file lengths. [Runner](../../bench/ingestion/storage_reuse_study.py) · [Storage accounting](../../bench/ingestion/storage_reuse_measure.py)

MLflow read back **12,288 spans** across the 12 database copies. Every span matched its original fields. The checks also verified that exactly the 3,072 archived spans had cleared database payloads and matching archive files. This fixture archived the entire first batch before the next write. A deployment that keeps live and archived spans interleaved can have fewer empty trailing pages available for truncation. [Readback checks](../../bench/ingestion/storage_reuse_fixture.py)

### Reproduce the storage comparison

With the [driver dependencies and PostgreSQL tools installed](README.md#reproduce-the-studies), run from the repository root. The first command prints byte counts and saves the report. The second regenerates the chart from that report.

```sh
.venv/bin/python -m bench.ingestion.storage_reuse_study --traces 512 --rounds 3 --output storage-reuse.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_storage_reuse.py --input storage-reuse.json.gz --output storage-reuse.png
```

## Rolling retention with live traces

Stock MLflow 3.18.0 on PostgreSQL 16.16 produced the same page-reuse counts on Linux x86-64 and macOS arm64. With 64 KiB of extra text per span, the span TOAST heap (the file holding out-of-line payloads) stayed at 4,353 pages with archival enabled. With archival off, it grew by 2,176 pages per cycle. At 8 KiB per page, that is **17 MiB of payload-file growth avoided per batch of 256 new spans**.

![Tracking-table size across four retention cycles for small and large spans, comparing archival on and off.](rolling-storage.png)

The chart and table show Linux medians across three rounds. Final database sizes include all ordinary public MLflow tables, their indexes and TOAST. The last column gives local archive file lengths.

| Span workload | Archival off | Archival on | Archive files |
| --- | ---: | ---: | ---: |
| Small | 4.55 MiB | 4.52 MiB | 143 KiB |
| +64 KiB | 107.12 MiB | 39.11 MiB | 64.17 MiB |

On macOS the large-span runs ended at 107.20 MiB with archival off and 39.19 MiB with it on. On both platforms archival saved 68.02 MiB in final database allocation for large spans and 24 KiB for small spans. [Linux measurements](../rolling-storage/linux.json.gz) · [macOS measurements](../rolling-storage/macos.json.gz) · [Linux CI run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46350930508/job/141624045962)

Ordinary `VACUUM` kept the payload file at the same length in the archival copy. By recording the PostgreSQL block number of every visible payload chunk, we found **2,175–2,176 previously occupied pages per cycle** that were empty after vacuuming and held live chunks again after ingestion. This is a lower bound on reuse because partially occupied pages can accept more chunks. If you monitor archival, measure how much the next batch grows the database as well as how much the database shrinks immediately after `VACUUM`. [Page measurement](../../bench/ingestion/storage_reuse_measure.py) · [PostgreSQL physical row locations](https://www.postgresql.org/docs/16/ddl-system-columns.html)

The fixture interleaves two age groups of 256 completed traces, then clones the database. Each cycle advances MLflow’s archival clock until one more group qualifies under one-day retention. The archival copy writes that group to local files. Both copies run ordinary `VACUUM` and ingest an identical new group. After each cycle, the runner checks the expected archive and database routes. Across 24 database copies, MLflow read back **36,864 spans** and verified **12,288 archive files**. Every span matched its input, including spans archived in earlier cycles. Automatic vacuuming is disabled for the benchmark tables so both copies get maintenance at the same point. These measurements cover four cycles on a single writer. [Runner](../../bench/ingestion/storage_reuse_study.py) · [Retention boundary test](../../tests/ingestion/test_rolling_fixture.py)

With the [driver dependencies and PostgreSQL tools installed](README.md#reproduce-the-studies), run the benchmark and regenerate the chart.

```sh
.venv/bin/python -m bench.ingestion.storage_reuse_study --cycles 4 --traces 256 --rounds 3 --output rolling-storage.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_rolling_storage.py --input rolling-storage.json.gz --output rolling-storage.png
```
