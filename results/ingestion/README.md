# Concurrent trace ingestion

These studies follow an MLflow span from ingestion on PostgreSQL through archival and readback from S3-compatible storage. Selecting 1,000 experiments uses one candidate query. Selecting 1,001 uses two queries and merges the results. [Project overview](../../README.md) · [Experiment chunk boundary](../finder/README.md#from-1000-to-1001-experiments)

Start with the symptom you see.

- [Slow writes](#where-the-64-kib-write-time-goes) — Separate time spent encoding spans from database work and commits.
- [Requests waiting in the client](#what-blocked-the-client-at-680-spans-per-second) — Check earlier requests on the same client. At 680 spans/s, requests that blocked for at most 100 ms each accounted for 67% of the backlog.
- [Slow cursor closes](#does-writing-new-query-text-stall-close) — Check whether PostgreSQL recorded new query text during a system sync.
- [Disk use after archival](#storage-after-archival-and-vacuum) — Check how much space PostgreSQL can reuse.
- [Slow archive reads](#reading-traces-from-postgresql-and-s3) — Compare retrieval times from PostgreSQL and S3.

## Selection during trace ingestion

A separate writer process committed one completed, single-span trace per call to MLflow’s `log_spans`, alternating between experiments 1,000 and 1,001. Incoming timestamps were newer than the archival cutoff. The expected oldest 100 traces therefore stayed fixed while the finder and writer used the same database. [Writer](../../bench/ingestion/chunk_ingest.py) · [MLflow ingestion path](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/tracking/sqlalchemy_store.py#L5802-L5823)

With both processes active, **selection took about 16% longer and ingestion throughput fell about 13%** at both experiment counts. The writer alone committed **126.95 traces/s**. Percentage changes use the finder-only and writer-only controls measured in this run.

| Selected experiments | Finder alone (ms) | Finder with writer (ms) | Writer with finder (traces/s) |
| ---: | ---: | ---: | ---: |
| 1,000 | 4.98 | 5.77 (+15.8%) | 110.20 (−13.2%) |
| 1,001 | 6.53 | 7.58 (+16.0%) | 110.56 (−12.9%) |

Five rounds rotated the workload order, each trial starting from a fresh copy of the 101,101-trace fixture. Finder latency is the median of the five per-trial transaction medians. For concurrent latency, only complete finder calls inside the writer’s measured interval counted. Throughput is the median of five rates, each measured over 512 committed traces. [Raw transaction intervals and write acknowledgments](../chunk-ingest.json.gz) · [PostgreSQL 16.16 run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45740632341)

All **6,761 finder calls** in the mixed trials returned the same ordered 100 traces as the idle controls, including ties across the chunk boundary. A separate session verified the committed trace header and root span for all 7,680 measured writes.

An ordering test made two backdated traces eligible in **one commit between the two SELECTs**. The in-flight batch saw only the arrival in the unread chunk. The next finder call saw both. Each batch matched its expected timestamp and trace-ID order. PostgreSQL’s default read-committed isolation gives each SELECT its own snapshot. [Ordering test](../../tests/ingestion/test_chunk_ingest.py) · [PostgreSQL snapshot rules](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-READ-COMMITTED)

## Larger incoming spans

Adding **64 KiB per incoming span reduced ingestion throughput by about 25%** at both experiment counts. The writer slowed in every round. Finder latency moved in both directions across rounds. Percentages compare each workload with its own small-span control rerun on the same machine.

| Added per span | Finder, 1,000 (ms) | Writer, 1,000 (traces/s) | Finder, 1,001 (ms) | Writer, 1,001 (traces/s) |
| --- | ---: | ---: | ---: | ---: |
| Small control | 4.22 | 143.31 | 5.50 | 142.23 |
| 16 KiB | 4.03 (−4.6%) | 133.53 (−6.8%) | 5.90 (+7.3%) | 128.82 (−9.4%) |
| 64 KiB | 4.10 (−3.0%) | 107.45 (−25.0%) | 5.52 (+0.5%) | 105.97 (−25.5%) |

Each trial started with the same 101,101 eligible traces. The writer committed 512 single-span traces with timestamps newer than the archival cutoff. One synthetic text attribute increased the serialized span from 399 bytes to 16,812 or 65,964 bytes. We generated the text before timing and measured MLflow 3.18.0’s span construction, serialization and commit. With the writer alone, throughput fell from 167.02 traces/s to 151.17 and 118.60 traces/s, respectively.

Six rounds balanced the workload and payload order. The table reports the median of six trial rates and six per-trial median finder latencies, counting only complete selections inside the write interval. A separate session verified all 27,648 measured writes and their payloads. All 28,949 finder calls in the mixed trials returned the expected 100 traces in order. [Raw timings and stored byte counts](../payload-study.json.gz) · [PostgreSQL 16.16 run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45743470444)

## Where the 64 KiB write time goes

**Writing the span row was the largest repeatable cost.** With 1,000 and 1,001 selected experiments, that one SQL statement took an extra **1.509 and 1.542 ms per trace**, respectively. Encoding the span dictionary as JSON added **0.585 and 0.595 ms**. Both steps took longer in all eight rounds at each experiment count. The other five SQL writes together added about 0.02 ms per trace.

All times below are arithmetic means in **milliseconds per committed trace**. Each trial ingested the same 512 single-span traces while MLflow’s archival finder ran on a separate connection. The small and larger spans contained 399 and 65,964 bytes of serialized JSON, respectively.

| Mean writer time per trace | 1,000 experiments, small → +64 KiB | Change | 1,001 experiments, small → +64 KiB | Change |
| --- | ---: | ---: | ---: | ---: |
| Build the input span | 0.059 → 0.162 | +0.103 | 0.059 → 0.164 | +0.105 |
| Serialize the span for storage | 0.107 → 0.698 | +0.591 | 0.106 → 0.709 | +0.602 |
| Execute SQL writes | 1.008 → 2.539 | +1.531 | 1.017 → 2.578 | +1.561 |
| Commit | 2.016 → 1.708 | −0.308 | 1.673 → 2.267 | +0.593 |
| Other SQL and application time | 5.822 → 5.848 | +0.025 | 5.679 → 5.956 | +0.277 |
| Total | 9.013 → 10.954 | +1.941 | 8.534 → 11.673 | +3.140 |
| Total without phase timers | 8.036 → 11.129 | +3.093 | 8.080 → 10.669 | +2.589 |

Span construction includes encoding the incoming attribute. Storage serialization covers MLflow’s conversion to a dictionary and its JSON encoder. SQL writes measure time in the database driver, including parameter handling and PostgreSQL execution. Commit covers both driver calls per trace, one for the experiment lookup and one for the write transaction. [MLflow storage path](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/tracking/sqlalchemy_store.py#L5822-L6150) · [Timer boundaries](../../bench/ingestion/ingest_phases.py)

Commit time rose in some rounds and fell in others at both experiment counts, with synchronous commit enabled. Without phase timers, larger spans reduced throughput by **27.8% and 24.3%**, respectively. The estimates of added end-to-end time with and without timers differed by 1.15 and 0.55 ms per trace. All 32,768 measured writes passed readback checks, and all 63,248 finder calls in the mixed trials returned the expected ordered batch. [Per-trace samples](../phase-study.json.gz) · [PostgreSQL 16.16 run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45745858658)

## Inside the span upsert

**PostgreSQL execution accounted for 76% of the extra driver time** when each incoming span carried 64 KiB more text. At 1,000 selected experiments, the driver took an extra 1.886 ms per upsert and PostgreSQL execution took an extra 1.441 ms. At 1,001 experiments, the increases were 1.850 ms and 1.412 ms. The difference includes parameter handling, SQL parsing and planning, scheduling, and the local round trip.

Each row is a mean per upsert, with differences calculated before rounding. The driver timer and PostgreSQL’s `pg_stat_statements` counters cover the **same SQL calls**. Every upsert inserted a new span. The executor timer groups row, index, TOAST and WAL work together.

| Experiments | Incoming span | Driver (ms) | PostgreSQL execution (ms) | Difference (ms) | WAL (bytes) | TOAST chunks | TOAST data (bytes) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | Small | 0.315 | 0.101 | 0.215 | 1,035 | 0 | 0 |
| 1,000 | +64 KiB | 2.201 | 1.541 | 0.660 | 71,125 | 34 | 65,964 |
| 1,001 | Small | 0.316 | 0.101 | 0.215 | 1,035 | 0 | 0 |
| 1,001 | +64 KiB | 2.166 | 1.513 | 0.654 | 71,125 | 34 | 65,964 |

The 399-byte small span fit in the main row. PostgreSQL stored each larger span’s 65,964 bytes of JSON out of line in **34 TOAST chunks**. Per large span, the TOAST table grew by about 68 KiB and its index by 752 bytes. The upsert generated **68.7× as many write-ahead log (WAL) bytes**. These statement counters exclude the later transaction commit. [PostgreSQL statement counters](https://www.postgresql.org/docs/16/pgstatstatements.html) · [TOAST storage](https://www.postgresql.org/docs/16/storage-toast.html)

Eight rounds kept the trace count fixed at 512 per trial while MLflow’s finder ran concurrently. Counter and storage snapshots excluded the warmup. We matched all 16,384 driver upserts to server executions and verified the expected ordered batch on all 25,442 finder calls. [Raw driver times, server counters and TOAST snapshots](../upsert-study.json.gz) · [PostgreSQL 16.16 run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45757575190)

## Growing agent traces

**MLflow 3.18.0 reread 42.4 times the final span content size** when we sent a 128-step trace one span at a time. Batches of eight cut those reads by 75.9% and reduced median write time from 8.49 s to 3.14 s on Linux. On both runners, all 257 spans matched their inputs and the totals matched the expected 132,608 tokens and synthetic cost of 8.09375. [MLflow issue #27044](https://github.com/mlflow/mlflow/issues/27044)

![On PostgreSQL 16.16, earlier span content read per final byte grew from 10.4× at 32 steps to 42.4× at 128 steps. Batches of eight reduced the latter to 10.2×.](agent-reads.png)

Each step adds a model span with another 8 KiB of conversation history and a tool span. The agent root finishes last. The table shows the 128-step trace with 64.64 MiB of stored span content. Row and byte counts agreed on Linux (PostgreSQL 16.16) and macOS (14.19).

| Spans per call | Calls | Usage queries | Earlier rows | Earlier MiB | Current MiB | Linux | macOS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 257 | 127 | 16,256 | 2,739.05 | 64.57 | 8.49 s | 5.81 s |
| 8 | 33 | 31 | 3,968 | 660.84 | 64.55 | 3.14 s | 2.21 s |
| All | 1 | 0 | 0 | 0 | 0 | 2.23 s | 1.23 s |

[MLflow recomputes usage and cost](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/tracking/sqlalchemy_store.py#L6195-L6238) after writing the incoming spans. PostgreSQL returns the current batch too, which MLflow skips in Python. The chart counts only earlier batches. With one span per call, each new model span reads two rows for every previous step. Doubling the steps from 64 to 128 quadrupled those rows and increased the bytes almost eightfold because the prompts also grew.

An untimed run checked each returned span ID and UTF-8 content length against PostgreSQL. These are logical content bytes. Network traffic and physical disk reads were outside the measurement. Timings are medians of three runs with the counters off, summing only `log_spans` calls in each run. Batching also reduces commits and delays visibility. To isolate a store optimization, compare it at the **same batch size**.

[Linux samples](../agent-reads/linux.json.gz) · [macOS samples](../agent-reads/macos.json.gz) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50465084292/job/155713224559) · [Measurement code](../../bench/ingestion/agent_reads_study.py)

### Mixed-version span updates

The [proposed per-span token columns](https://github.com/mlflow/mlflow/issues/27044#issuecomment-6798571047) let a reader skip the full payload when a flag says the row already has usage data. What happens if an older writer resends that span during a rolling upgrade?

We seeded a 10-token count and its flag in a disposable database. MLflow 3.18.0 rewrote the same span with 25 tokens and added a 5-token sibling. The old writer left the cached 10 and its flag intact. **Stock MLflow returned 30. A simulated reader that fell back to content only for missing flags returned 15.** Clearing the stale flag by hand restored 30 on both runners.

This test simulates two proposed fields. It exposes a risk for overlapping writer versions. A candidate fix should return 30 without manual intervention, including when a previously populated row changes. [Regression test](../../tests/ingestion/test_usage_upgrade.py) · [Linux snapshots](../agent-reads/usage-upgrade-linux.json) · [macOS snapshots](../agent-reads/usage-upgrade-macos.json)

### Reproduce the agent trace study

After [installing the driver and PostgreSQL tools](#reproduce-the-studies), try this **quick check** from the repository root.

```sh
.venv/bin/python -m bench.ingestion.agent_reads_study \
  --steps 8 16 --rounds 1 \
  --growth-bytes 1024
```

Expect six rows, three each for 8 and 16 steps. At 16 steps, check the **Calls** column. The `single` row should show 33 calls and `whole` should show one. Timings vary by machine.

**Full study.** Measure 32, 64 and 128 steps and save the results.

```sh
.venv/bin/python -m bench.ingestion.agent_reads_study --output agent-reads.json.gz
```

**Mixed-version check.** Reproduce the stale token count separately.

```sh
.venv/bin/python -m bench.ingestion.usage_upgrade
```

**Optional plot.** Install Matplotlib once, then plot the full study’s results.

```sh
.venv/bin/python -m pip install matplotlib==3.11.2
```

```sh
.venv/bin/python results/ingestion/plot_agent_reads.py --input agent-reads.json.gz --output agent-reads.png
```

## Recomputing usage without full span reads

**The prototype reduced earlier span data returned by 99.93% at 128 steps.** With one span per call, 127 recomputation queries returned 1.83 MiB of summaries in place of 2,739.05 MiB of span content. The original 64.64 MiB trace stayed intact. [MLflow #27044](https://github.com/mlflow/mlflow/issues/27044)

![Median write times and earlier span data returned on Linux for the 128-step trace. Batches of eight reduced earlier data from 660.84 MiB to 458 KiB.](usage-projection.png)

The [PostgreSQL trigger](../../sql/usage_projection.sql) copies only token usage and cost into a small JSON summary whenever a writer inserts a span or replaces its content. The [prototype reader](../../bench/ingestion/usage_projection.py) still passes every live span ID and parent ID to MLflow’s aggregation code. That preserves the tree structure MLflow uses to avoid counting a parent and its children twice.

### Write time at 128 steps

| Spans per call | Linux stock | Linux prototype | macOS stock | macOS prototype |
| --- | ---: | ---: | ---: | ---: |
| 1 | 10.72 s | 4.15 s | 7.36 s | 2.46 s |
| 8 | 4.31 s | 3.11 s | 2.19 s | 1.56 s |
| All | 2.46 s | 2.55 s | 1.88 s | 2.11 s |

The prototype was faster in all six pairs on both hosts for batches of one and eight. **Sending the entire trace in one call was slower with the trigger**, by 3.5% on Linux and 12.2% on macOS. That case has no earlier spans to reread. The 257 summaries added 30,332 bytes of text. At 32 steps, batches of eight were 8.4% faster on Linux and 11.1% slower on macOS.

The table shows median time spent in MLflow 3.18.0’s `log_spans` calls. We replayed identical 32-, 64- and 128-step traces on Linux (PostgreSQL 16.16) and macOS (14.19). Only the prototype database had the trigger. Each reader went first in three of six paired rounds per batch size. Timings include commits and all trigger work. Each prototype recomputation also issues one timed `UPDATE` to fill missing summaries, even when no rows need updating. A separate run measured returned text bytes and checked every summary against the original attributes. Every run verified full span readback and the exact token and cost totals.

### Rolling upgrade check

In the disposable database, we installed the trigger before enabling the prototype reader. MLflow already locks each trace during recomputation. The reader fills missing summaries while it holds that lock.

1. Stock MLflow wrote a root and a 10-token span before installation.
2. The prototype added a 5-token sibling. It filled the two older rows and reported 15 tokens.
3. The stock writer replaced the 10-token span with a 25-token version.
4. The prototype retried the sibling and reported **30 tokens** from the updated 25 plus 5. No summaries needed backfilling on the retry.

[Integration tests](../../tests/ingestion/test_usage_projection.py) also cover changed costs, concurrent writers, rollback and retry, parent totals, cache token counts and archived span readback. If PostgreSQL cannot parse a payload, the summary retains the full text for MLflow’s parser. Those exceptional rows still incur full reads.

### Reproduce the comparison

With the [driver dependencies and PostgreSQL tools installed](#reproduce-the-studies), run in the repository root. Both commands that write to PostgreSQL use disposable databases.

```sh
.venv/bin/python -m bench.ingestion.usage_upgrade --projected
```

```sh
.venv/bin/python -m bench.ingestion.agent_reads_study --compare-projection --rounds 6 --output usage-projection.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_usage_projection.py --input usage-projection.json.gz --output usage-projection.png
```

[Linux timings](../usage-projection/linux.json.gz) · [macOS timings](../usage-projection/macos.json.gz) · [Linux upgrade](../usage-projection/rolling-upgrade-linux.json) · [macOS upgrade](../usage-projection/rolling-upgrade-macos.json) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50467790043/job/155721741319)

## Usage summary crossover

**Two spans per call gave the earliest consistent speedup, at 16 steps.** Batches of eight needed 48 steps and batches of sixteen needed 80. Sending the whole trace in one call favored stock MLflow at every tested length on both runners. With a single call, the [summary trigger](#recomputing-usage-without-full-span-reads) adds work without avoiding any earlier reads.

For each batch size, we report the first step count where summaries won **at least five of six pairs** on that runner and at every longer length tested. The last column shows median paired time saved on Linux and macOS, respectively, at the first length that qualified on both. These thresholds apply to the tested lengths with prompts growing by 8 KiB per step.

| Batch | Linux | macOS | Both | Saved (%) |
| --- | ---: | ---: | ---: | ---: |
| 1 | 24 | 32 | 32 | 8.8 / 18.3 |
| 2 | 16 | 16 | 16 | 5.4 / 4.6 |
| 4 | 16 | 32 | 32 | 10.0 / 11.3 |
| 8 | 32 | 48 | 48 | 9.3 / 5.0 |
| 16 | 40 | 80 | 80 | 10.2 / 1.3 |
| All | None | None | None | — |

[![Median paired savings by step count and batch size on Linux and macOS. Positive values favor summaries. With 128 steps, two-span batches saved 56% on Linux and 68% on macOS.](usage-crossover.png)](usage-crossover.png)

Each step pairs one model span with one tool span. At 16 steps, sending those together cut calls from 33 to 17. Both schedules still triggered 15 usage queries over the same 240 earlier rows. The prototype won six of six two-span pairs on Linux and five on macOS. With one span per call it won just four on macOS.

**A consistent win can be small.** At 80 steps and 16 spans per call, the median paired saving on macOS was only 1.3%. At 128 steps it grew to 11.5%. The chart shows the median of `(stock − prototype) / stock` for each set of six pairs. Color shows how often the prototype was faster. [Open the full-size chart](usage-crossover.png)

### Reproduce the crossover

Each runner used MLflow 3.18.0 and a fresh PostgreSQL cluster per length, with separate stock and prototype databases. Each batch size occupied every position once. The readers alternated going first. We timed only `log_spans`, then verified every span and the exact token and cost totals on all 2,016 timed trace writes. Another 336 untimed writes checked totals after every batch and measured the returned data.

After [setup](#reproduce-the-studies), check two trace lengths.

```sh
.venv/bin/python -m bench.ingestion.usage_crossover --steps 4 8 --output usage-crossover-quick.json.gz
```

Expect 12 rows across the two lengths. To measure the full range, run the following command.

```sh
.venv/bin/python -m bench.ingestion.usage_crossover --output usage-crossover.json.gz
```

Analyze or plot the published measurements independently.

```sh
python3 -m bench.ingestion.usage_crossover --compare results/usage-crossover/linux.json.gz results/usage-crossover/macos.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_usage_crossover.py --linux results/usage-crossover/linux.json.gz --macos results/usage-crossover/macos.json.gz --output usage-crossover.png
```

[Linux · PostgreSQL 16.16](../usage-crossover/linux.json.gz) · [macOS · PostgreSQL 14.19](../usage-crossover/macos.json.gz) · [Linux benchmark](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50470435012/job/155730049027) · [Crossover calculation](../../bench/ingestion/usage_crossover.py)

## Concurrent OTLP ingestion

**How many traces share a request matters, even at the same batch size.** At 48 steps, packing eight spans from four traces made stock MLflow return **4.41×** as much earlier span content as packing eight from one trace. Each timed replay sent 196 requests with a total of 154,563,736 bytes of protobuf data.

For an OpenTelemetry Protocol (OTLP) replay like the one reported in [MLflow #27044](https://github.com/mlflow/mlflow/issues/27044#issuecomment-7709463490), record both **spans per request** and **distinct traces per request**. The Linux results below show why the first number alone can hide repeated reads.

[![Linux throughput and 95th-percentile HTTP request time for stock MLflow and usage summaries at 16, 32 and 48 steps. Grouping spans from one trace improved throughput in all six comparisons.](otlp-mix.png)](otlp-mix.png)

### What changed at 48 steps

Timings and throughput are medians across six rounds. In each round, 95% of requests finished within the reported 95th percentile (p95). Earlier data counts the text returned for recomputation in a separate single-client replay on each host.

| Traces per batch | Reader | Earlier MiB per client | Linux spans/s | Linux p95 (ms) | macOS spans/s | macOS p95 (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Stock | 131.73 | 205.9 | 276.1 | 889.4 | 63.5 |
| 1 | Summaries | 0.24 | 238.4 | 222.8 | 1,089.0 | 46.0 |
| 4 | Stock | 580.49 | 120.4 | 540.5 | 462.7 | 139.4 |
| 4 | Summaries | 1.01 | 194.4 | 261.8 | 868.6 | 53.8 |

One client made 44 recomputation queries over 2,112 earlier rows with grouped requests. Mixing four traces increased that to 47 queries over 9,024 earlier rows. The [summary prototype](#recomputing-usage-without-full-span-reads) reduced the bytes per row and kept the same row counts. With mixed requests it increased throughput and lowered p95 in all six pairs on both hosts at 32 and 48 steps.

Stock MLflow with grouped requests had higher median throughput than the prototype with mixed requests at every tested length. A collector may have to wait for more spans from one trace to group them. This replay starts with prepared requests and excludes that wait.

### Replay the HTTP workload

Four clients each sent four independent traces through [MLflow 3.18.0’s OTLP handler](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/server/otel_api.py#L110-L317) on a local FastAPI server. Each client waited for its response before sending again. Each eight-span request contained either four model and tool pairs from one trace or one pair from each of four traces. Each client finished with one request containing all four roots. The study used one server process and separate PostgreSQL databases for stock and prototype writes.

We alternated which reader ran first. Throughput counts spans from the first send through the last response. Each round’s p95 includes the final root requests. Across both hosts, all 149,760 timed spans in 19,008 HTTP requests matched the original traces, including exact token and cost totals. [Linux measurements](../otlp-mix/linux.json.gz) · [macOS measurements](../otlp-mix/macos.json.gz) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50472729546/job/155737273057) · [Workload](../../bench/ingestion/otlp_mix.py)

After [setup](#reproduce-the-studies), check the four combinations of packing and reader.

```sh
.venv/bin/python -m bench.ingestion.otlp_mix --steps 8 --rounds 2 --output otlp-mix-quick.json.gz
```

Expect four rows. Run the full study to measure longer traces.

```sh
.venv/bin/python -m bench.ingestion.otlp_mix --output otlp-mix.json.gz
```

Plot the full study with Matplotlib.

```sh
.venv/bin/python results/ingestion/plot_otlp_mix.py --input otlp-mix.json.gz --output otlp-mix.png
```

## Trace-aware batching with arrival delays

**Start with a shared queue for staggered arrivals.** With one-second bursts, a separate queue per trace sometimes reduced latency. Neither policy consistently improved throughput on both hosts. The [earlier HTTP comparison](#concurrent-otlp-ingestion) started with full requests ready to send. This study includes the time each span spent waiting for a batch.

Mixed batching uses one queue per client, in arrival order. Trace-aware batching keeps a queue for each trace. Both release a batch when it reaches eight spans or its oldest span reaches the time limit. Partial batches, including final roots, follow the same rule.

[![Stock MLflow arrival-to-acknowledgment p95 and spans per second on Linux and macOS. At a 750 ms limit with staggered arrivals, trace-aware p95 exceeded 750 ms on both hosts.](otlp-arrivals.png)](otlp-arrivals.png)

### What a 50 ms limit changed

Latency and throughput show **mixed → trace-aware** for stock MLflow 3.18.0. Values are medians of six paired rounds. The p95 is the time by which 95% of spans received an acknowledgment.

| Replay | p95 (ms) | Spans/s |
| --- | ---: | ---: |
| Staggered, Linux | 340 → 519 | 152.3 → 147.5 |
| Staggered, macOS | 94 → 100 | 156.0 → 156.0 |
| Bursts, Linux | 812 → 595 | 161.8 → 162.4 |
| Bursts, macOS | 406 → 371 | 166.2 → 167.6 |

- **Staggered arrivals.** Trace-aware batching lowered p95 in zero of six Linux pairs and three of six macOS pairs at 50 ms. The shared queue averaged 3.13 spans per request and the per-trace queues averaged 2.03. At 750 ms, the p95 time waiting to form a batch rose to 203 ms and 695 ms respectively. Trace-aware end-to-end p95 was higher in all six pairs on both hosts at that longer limit.
- **One-second bursts.** At 50 ms, trace-aware batching lowered p95 in five of six Linux pairs and three of six macOS pairs. Both time limits expired before the next burst. Switching from 50 to 750 ms left every batch’s membership unchanged. The shorter limit lowered stock p95 in at least five of six pairs for each policy on both hosts.

The [usage-summary prototype](otlp-arrivals-projected.png) also showed a cost to waiting. With staggered arrivals at 750 ms, per-trace queues raised Linux p95 from 276 to 757 ms and macOS p95 from 238 to 720 ms.

### Replay the arrival schedules

Four clients each replayed four 32-step traces on Linux (PostgreSQL 16.16) and macOS (14.19). The [synthetic schedules](../../bench/ingestion/arrival_plan.py) stagger model completions by 140–260 ms within each trace. Tool spans follow 5–45 ms later. The burst schedule groups the same events into one-second releases in completion order. The clock starts when a span reaches the batcher, excluding any earlier collection delay.

Each client kept one HTTP request in flight at a time. Arrivals stayed on schedule during slow writes. End-to-end latency includes buffering, waiting behind earlier requests, protobuf encoding and the local MLflow HTTP round trip. Throughput divides 1,040 spans by the time from first arrival to last acknowledgment. It measures completion at this offered load, including the final partial batches. We verified all 199,680 timed spans across 43,192 requests, plus exact token and cost totals for every trace.

After [setup](#reproduce-the-studies), try two clients with a 50 ms wait.

```sh
.venv/bin/python -m bench.ingestion.otlp_arrivals --steps 4 --clients 2 --rounds 2 --wait-ms 50 --output otlp-arrivals-quick.json.gz
```

Expect eight rows. Run the full sweep to compare wait times.

```sh
.venv/bin/python -m bench.ingestion.otlp_arrivals --output otlp-arrivals.json.gz
```

Plot the published runs with Matplotlib. Add `--reader projected` for the prototype.

```sh
.venv/bin/python results/ingestion/plot_otlp_arrivals.py --linux results/otlp-arrivals/linux.json.gz --macos results/otlp-arrivals/macos.json.gz --output otlp-arrivals.png
```

[Linux timings](../otlp-arrivals/linux.json.gz) · [macOS timings](../otlp-arrivals/macos.json.gz) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50515029511/job/155867496810) · [Replay and timing code](../../bench/ingestion/otlp_arrivals.py)

## Hybrid batching at the deadline

**For one-second bursts with a 50 ms deadline, hybrid batching cut requests by 28.5% versus trace-aware batching and lowered p95 versus mixed batching on both hosts running stock MLflow.** Hybrid kept all 584 full single-trace batches and combined the leftovers. Across six rounds per host, the clients sent 848 requests with hybrid or mixed batching and 1,186 with trace-aware batching.

The [hybrid batcher](../../bench/ingestion/arrival_plan.py) sends eight spans from one trace as soon as they arrive. When the oldest span reaches its deadline, the batcher takes that trace’s queued spans first and fills spare slots from other traces, oldest queue first. Spans left behind keep their original deadlines.

[![Stock MLflow p95 latency and throughput for mixed, trace-aware and hybrid batches on Linux and macOS at 50 and 750 ms.](otlp-hybrid.png)](otlp-hybrid.png)

### When mixing helped

For those bursts, hybrid lowered p95 versus mixed in six of six Linux rounds and five of six macOS rounds. It beat trace-aware p95 in two of six on Linux and four of six on macOS. The table shows medians across the six rounds.

| Host and policy | p95 (ms) | Spans/s |
| --- | ---: | ---: |
| Linux mixed | 1,182.7 | 148.0 |
| Linux trace-aware | 804.1 | 157.5 |
| Linux hybrid | 845.1 | 158.6 |
| macOS mixed | 410.9 | 167.7 |
| macOS trace-aware | 324.7 | 167.5 |
| macOS hybrid | 307.5 | 167.6 |

On Linux, the p95 wait behind earlier requests fell from 932 ms with mixed batching to 623 ms with hybrid. Raising the deadline to 750 ms left batch membership unchanged and delayed partial requests. Hybrid end-to-end p95 rose to 1,082.5 ms on Linux and 867.6 ms on macOS.

**Staggered arrivals** gave a different result. At 50 ms, no trace filled a batch. Hybrid and mixed grouped the same spans in all 1,996 requests and differed in scheduled release time only eight times. Hybrid had lower p95 in three of six pairs on each host. We kept every trial, including a macOS hybrid run with a 7.93 s p95 after all four clients experienced long HTTP waits.

With staggered arrivals at 750 ms, hybrid had the highest median throughput on both hosts. The last batch was ready earlier, at a median 7.02 s versus 7.20 s for mixed and 7.36 s for trace-aware. Individual spans could still wait longer. On macOS, hybrid p95 was 718.5 ms versus 251.9 ms for mixed.

### Replay all three policies

We tested all six policy orders with the [same synthetic arrivals and four HTTP clients](#replay-the-arrival-schedules). The charts show medians of six rounds for stock MLflow 3.18.0 and the [usage-summary prototype](otlp-hybrid-projected.png). Latency runs from scheduled arrival through HTTP acknowledgment. Throughput includes the final flush and measures completion at this arrival rate. The replay precomputes batch membership, excluding scheduling CPU time.

Across both hosts, we verified full readback of **299,520 timed spans** from 61,128 requests. All 4,608 traces matched the expected 8,576 tokens and exact cost of 0.5234375 per trace. We also checked each client’s per-trace span order and batch deadlines.

The first command runs the benchmark. The second plots the published runs. Add `--reader projected` to plot usage summaries.

```sh
.venv/bin/python -m bench.ingestion.otlp_arrivals --hybrid --output otlp-hybrid.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_otlp_arrivals.py --linux results/otlp-hybrid/linux.json.gz --macos results/otlp-hybrid/macos.json.gz --output otlp-hybrid.png
```

[Linux timings](../otlp-hybrid/linux.json.gz) · [macOS timings](../otlp-hybrid/macos.json.gz) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50517506016/job/155875253940) · [Replay and timing code](../../bench/ingestion/otlp_arrivals.py)

## OTLP saturation under repeated bursts

**Mixed batching fell behind first on both runners.** At 320 incoming spans/s on Linux, the mixed queue grew by 636 spans. The hybrid queue grew by two. On macOS, both sweeps put mixed batching into sustained overload at 480 spans/s. The ranking of trace-aware and hybrid batching changed on the repeat.

Each cell shows the previous tested rate → the first rate with sustained overload, in spans/s. These are workload-specific observations. A queue can grow below the threshold.

| Policy | Linux | macOS | macOS repeat |
| --- | ---: | ---: | ---: |
| Mixed | 260 → 320 | 400 → 480 | 400 → 480 |
| Trace-aware | 320 → 400 | 560 → 680 | 480 → 560 |
| Hybrid | 320 → 400 | 480 → 560 | 680 → 840 |

[![Latency, delivered spans per second and queue growth across the two full sweeps. Mixed batching reached sustained overload first on Linux and macOS.](otlp-saturation.png)](otlp-saturation.png)

### Compare at the same arrival rate

The table shows medians of three paired rounds from the full sweeps at **320 spans/s on Linux** and **480 spans/s on macOS**. Queue growth counts additional spans ready to send, excluding requests already in flight.

| Host and policy | p95 (ms) | Spans/s | Growth |
| --- | ---: | ---: | ---: |
| Linux mixed | 3,830 | 254.1 | +636 |
| Linux trace-aware | 1,401 | 305.0 | +138 |
| Linux hybrid | 816 | 319.4 | +2 |
| macOS mixed | 1,383 | 454.8 | +164 |
| macOS trace-aware | 391 | 480.0 | 0 |
| macOS hybrid | 416 | 472.8 | +15 |

We repeated the six highest macOS rates after a trace-aware trial at 560 spans/s recorded a 27.8 s p95. We kept it in the first sweep. At 560, one of three trace-aware trials met the overload rule initially and two of three did on the repeat. **Hybrid overloaded in all six trials at 560.** At 680, only one of three repeat trials qualified. That recovery moved the repeat’s sustained threshold to 840. Using 840 as a safe operating rate would miss the earlier backlog.

### Measure sustained overload

Four clients replayed the [same burst schedules](#hybrid-batching-at-the-deadline) through stock MLflow 3.18.0 with an eight-span cap and a 50 ms deadline. Each trial ran four cycles. Each cycle introduced 16 new 32-step traces, with 1,040 spans split across seven bursts. Shortening the gaps raised the offered rate from 100 to 1,040 spans/s without changing batch membership. Each rate started with a fresh PostgreSQL database. Policy order rotated across rounds.

Throughput counts spans acknowledged during cycles two through four, including any carried over from cycle one. Latency runs from scheduled arrival to HTTP acknowledgment for all 3,120 spans arriving in the measurement window, including late responses. We sampled the client queues just before each cycle ended.

A trial qualified if fewer than 2,964 spans were acknowledged in the window (95% of arrivals) and the queue grew both overall and in at least two of three intervals. Sustained overload required at least two of three trials to qualify at that rate and every higher tested rate. All three Linux trials qualified at each policy’s threshold. On macOS, two of three qualified for mixed and trace-aware and three of three for hybrid in both sweeps.

Across 270 trials, we verified **1,123,200 spans** from 173,280 requests, including the first cycles. All 17,280 traces preserved span order on export, matched full readback and returned exactly 8,576 tokens and 0.5234375 in model cost.

Check one rate on each host.

```sh
.venv/bin/python -m bench.ingestion.otlp_saturation --steps 4 --rates 400 --output otlp-saturation-quick.json.gz
```

Expect three rows at 400 spans per second. Run the full sweep below or add `--rates 400 480 560 680 840 1040` for the repeat.

```sh
.venv/bin/python -m bench.ingestion.otlp_saturation --output otlp-saturation.json.gz
```

Plot the published full sweeps with Matplotlib.

```sh
.venv/bin/python results/ingestion/plot_otlp_saturation.py --linux results/otlp-saturation/linux.json.gz --macos results/otlp-saturation/macos.json.gz --output otlp-saturation.png
```

[Linux timings](../otlp-saturation/linux.json.gz) · [macOS timings](../otlp-saturation/macos.json.gz) · [macOS repeat](../otlp-saturation/macos-repeat.json.gz) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50520773218/job/155885404961) · [Sweep and threshold code](../../bench/ingestion/otlp_saturation.py)

## Why the hybrid queue grew on macOS

**A short slowdown can explain the reversal.** In the [earlier macOS repeat](#otlp-saturation-under-repeated-bursts), each client waited for one HTTP acknowledgment before sending again. Round three sent the same batches at both rates. At 560 spans/s, encoding through acknowledgment averaged 121.9 ms per request against a 52.0 ms budget. At 680 it took 39.4 ms against 42.8 ms. Waiting for the previous response accounted for over 99.5% of queue time in both trials. Faster responses let the clients keep up at the higher arrival rate.

We extended each trial from four to 16 cycles. **None of the 24 longer trials met the sustained overload rule.** One profiled trial at 560 overloaded in the first four cycles. Its queue grew to 3,513 spans at the end of cycle five and fell to 154 by cycle 16 without any rate change.

[![Six profiled rounds at 560 and 680 spans per second. One queue spikes at 560 and drains. The bars split mean request time into database driver, other server work, HTTP and encoding.](otlp-hybrid-phases.png)](otlp-hybrid-phases.png)

### Where requests slowed down

In profiled round three, 81 requests started during cycles two through four at 560 spans/s. We matched them by client and batch position at 680 and again 12 cycles later at 560. The span sequence, protobuf size and SQL call count matched for every pair. Values are **mean milliseconds per request**, excluding time waiting to send.

| Phase | 560 early | 680 paired | 560 later |
| --- | ---: | ---: | ---: |
| Encoding | 2.3 | 0.4 | 0.3 |
| HTTP outside the app | 11.7 | 2.0 | 2.0 |
| Server outside the driver | 43.9 | 9.8 | 8.5 |
| Database driver | 216.1 | 23.3 | 18.7 |
| **Total** | **273.9** | **35.5** | **29.6** |

The driver accounted for **81% of the extra time** between the two 560 samples. Fetching rows took 112.0 ms early versus 5.9 ms later. Executing SQL took 87.3 versus 10.6 ms. Driver time also includes connection checks, cursor close, commit and rollback. These wall times include waiting for PostgreSQL, data transfer and thread scheduling.

Across all 16 cycles of that round, PostgreSQL’s `pg_stat_statements` recorded 5.84 ms of statement execution per request at 560 and 5.29 ms at 680. Those counters cover the whole trial. They cannot isolate the stall. The earlier four-cycle runs recorded only client timestamps, so the cause of the original slow responses remains uncertain.

### Check the longer runs

Medians across six paired macOS rounds include all slow trials. Queue p95 measures time from batch release until encoding starts. End-to-end p95 includes buffering through acknowledgment. Each percentile is calculated separately.

| Rate and mode | Queue p95 (ms) | End-to-end p95 (ms) | Spans/s |
| --- | ---: | ---: | ---: |
| 560 control | 213 | 306 | 561.0 |
| 560 profiled | 236 | 337 | 558.9 |
| 680 control | 299 | 377 | 680.8 |
| 680 profiled | 271 | 350 | 680.3 |

We replayed each of three schedules in both rate orders on stock MLflow 3.18.0 and PostgreSQL 14.19. Each trial used a fresh database. Controls ran without server timers or PostgreSQL statement tracking. The profiled runs timed the app from request entry to response start and attributed driver calls to the originating request.

The measurement window covered cycles two through 16. Draining earlier work can put throughput slightly above the offered rate. The budget divides four clients’ available time by the number of requests arriving in the window. We kept the 95% delivery threshold and required net queue growth with increases in at least 10 of 15 intervals. All **399,360 spans** matched on readback. All 6,144 traces preserved export order and returned exactly 8,576 tokens and 0.5234375 in model cost.

With PostgreSQL’s `pg_stat_statements` extension installed, check four cycles.

```sh
.venv/bin/python -m bench.ingestion.otlp_hybrid_phases --steps 3 --cycles 4 --rounds 2 --output otlp-hybrid-phases-quick.json.gz
```

Expect four rows. For the full study, run the default schedule.

```sh
.venv/bin/python -m bench.ingestion.otlp_hybrid_phases --output otlp-hybrid-phases.json.gz
```

Analyze or plot the published reports separately.

```sh
python3 -m results.ingestion.compare_otlp_hybrid_phases
```

```sh
.venv/bin/python results/ingestion/plot_otlp_hybrid_phases.py --input results/otlp-hybrid-phases/macos.json.gz --output otlp-hybrid-phases.png
```

[macOS timings](../otlp-hybrid-phases/macos.json.gz) · [Replay](../../bench/ingestion/otlp_hybrid_phases.py) · [Request timers](../../bench/ingestion/otlp_profile.py) · [Matched requests](compare_otlp_hybrid_phases.py)

## PostgreSQL waits and host activity

**One PostgreSQL writer growing the span data file held up as many as three others.** We repeated the [hybrid replay](#why-the-hybrid-queue-grew-on-macos) on macOS with stock MLflow 3.18.0 and PostgreSQL 14.19. The earlier stall had no wait samples, so its cause remains open.

Each sweep used six pairs of trials per rate, one with a separate sampler and one without. Both recorded driver calls and Python garbage collection. The second sweep stored completed trials as JSON strings so the collector could skip those objects. The table shows median end-to-end p95 and counts of slow calls in sampled trials.

| Sweep | Spans/s offered | p95 without / with sampler (ms) | Slow SQL / fetch |
| --- | ---: | ---: | ---: |
| Original | 560 | 301 / 318 | 63 / 27 |
| Original | 680 | 1,791 / 2,798 | 122 / 62 |
| Packed | 560 | 269 / 434 | 74 / 27 |
| Packed | 680 | 1,013 / 251 | 48 / 16 |

Latency covers cycles 2–16. Call counts include all 16 cycles and drain. Of 439 sampled calls lasting at least 50 ms, 438 contained a complete poll of the same PostgreSQL backend. We used the poll nearest each call’s midpoint and compared each operation with calls lasting 10 to under 20 ms. Polls targeted 5 ms intervals. [PostgreSQL wait events](https://www.postgresql.org/docs/14/monitoring-stats.html#MONITORING-PG-STAT-ACTIVITY-VIEW)

[![PostgreSQL wait events by call duration and full Python collection times across both sweeps.](otlp-waits.png)](otlp-waits.png)

### When span writes queued

Across both rates, PostgreSQL was extending a file or waiting for the extension lock in **60 of 159 slow span upserts (38%)** versus 3.4% of reference upserts. The repeat gave **59 of 98 (60%)** versus 3.8%. Median host disk writes in the corresponding roughly 100 ms intervals reached **409 and 475 MiB**, versus 7.5 and 8.2 MiB in reference intervals. Each interval counts once, with slow writes taking priority. Disk counters cover the entire Mac.

Another 105 slow upserts showed `ClientRead` at the midpoint. PostgreSQL was waiting for client input. Only 32 of those calls spent most of their time overlapping a full Python garbage collection. A single sample cannot account for the rest of a call.

Four more trials tracked the [TOAST files](https://www.postgresql.org/docs/14/storage-file-layout.html) that hold large span values. Around 14,400 acknowledged spans, one writer held the extension lock while three waited at 560 spans/s and two waited at 680. The affected writes took **162–200 ms**. The file was about 942 MiB. No slow call overlapped the later transition to a second file.

Raising [`max_wal_size`](https://www.postgresql.org/docs/14/wal-configuration.html) from 1 to 4 GiB changed when PostgreSQL could request a checkpoint. At 680, two writers still queued briefly. At 560, the stall returned after 14,101 spans (100–115 ms). Neither 4 GiB trial reported a checkpoint by the final acknowledgment. Counters can lag, and one trial per setting and rate cannot establish what triggered the writes.

### When fetching rows stalled

- For **41 of 43** slow fetches showing `ClientRead`, full Python garbage collection overlapped more than half the call. Median collection time in the last six trials fell from 391 to 163 ms in the packed sweep.
- With `ClientWrite`, PostgreSQL was waiting to send data. **None of 81** slow fetches had that much collection overlap. Median host CPU use reached 100% and 99.5% while the replay process used 0.27 and 0.39 cores. We kept host CPU readings within 25% of the expected elapsed time across all cores. Only 17 of 38 and 4 of 10 intervals qualified, so scheduling pressure remains a hypothesis.

### Reproduce the wait analysis

All **865,280 spans** across 52 trials matched on readback. We checked export order separately. Each of 13,312 traces returned 8,576 tokens and 0.5234375 in model cost. Analyze the published data without running a database.

```sh
python3 -m results.ingestion.compare_otlp_waits results/otlp-waits/*.json.gz
```

Install the sampling dependency after [setup](#reproduce-the-studies).

```sh
.venv/bin/python -m pip install psutil==7.2.2
```

Check the sampler with four cycles. Expect four rows.

```sh
.venv/bin/python -m bench.ingestion.otlp_hybrid_phases --sample-waits --steps 3 --cycles 4 --rounds 2 --output otlp-waits-quick.json.gz
```

Run the original and packed schedules separately.

```sh
.venv/bin/python -m bench.ingestion.otlp_hybrid_phases --sample-waits --output otlp-waits.json.gz
```

```sh
.venv/bin/python -m bench.ingestion.otlp_hybrid_phases --sample-waits --pack-history --output otlp-waits-packed.json.gz
```

The storage probe uses PostgreSQL 14 checkpoint counters.

```sh
.venv/bin/python -m bench.ingestion.otlp_storage_waits --output otlp-waits-storage.json.gz
```

Plot the original and packed schedules with Matplotlib.

```sh
.venv/bin/python -m results.ingestion.plot_otlp_waits --input otlp-waits.json.gz --packed otlp-waits-packed.json.gz --output otlp-waits.png
```

[Original](../otlp-waits/macos.json.gz) · [Packed](../otlp-waits/macos-packed.json.gz) · [Storage probes](../otlp-waits/storage.json.gz) · [Sampler](../../bench/ingestion/otlp_sampler.py) · [Analysis](compare_otlp_waits.py)

## What triggered the disk writes on macOS?

**Two patterns emerged. PostgreSQL flushed files near checkpoint completion. Other bursts lined up with background writes about 30 seconds apart.** We separated the two by matching [checkpoint logs](https://www.postgresql.org/docs/14/runtime-config-logging.html#RUNTIME-CONFIG-LOGGING-WHAT), process IDs and the [wait events](https://www.postgresql.org/docs/14/monitoring-stats.html#MONITORING-PG-STAT-ACTIVITY-VIEW) of the checkpointer and span writers.

[![Host and checkpointer writes peak together as up to three span writers wait for a TOAST extension lock. The dashed lines mark checkpoint completion.](otlp-disk-io.png)](otlp-disk-io.png)

### Moving the checkpoint

A checkpoint saves database changes to disk. We changed the [write-ahead log limit](https://www.postgresql.org/docs/14/wal-configuration.html) in disposable PostgreSQL 14.19 databases. With the same 16,640 spans per trial, halving the limit moved the first checkpoint completion earlier at both rates. The chart shows the first round with the default 1 GiB limit. The table includes both rounds.

| WAL limit | First completion at 560 spans/s | First completion at 680 spans/s | Completions with slow writers queued |
| --- | ---: | ---: | ---: |
| 512 MiB | 12.6–13.5 s | 10.4–12.6 s | 10 of 12 |
| 1 GiB | 25.7–25.8 s | 21.2–21.3 s | 4 of 4 |
| 4 GiB | None | None | No checkpoints |

In **182 of 242** polls where the checkpointer was syncing a data file, a backend was extending a file and another was waiting for the extension lock. A separate lock query confirmed the same holder and waiters on the TOAST table that stores large span values. Both observations had to fall inside the same writers’ upserts lasting at least 50 ms. Across all 12 trials, **46 distinct slow writes** met this test.

We counted complete host intervals of about 100 ms with at least 100 MiB written. In the 23 intervals containing a full `DataFileSync` poll, [macOS process counters](https://github.com/apple-oss-distributions/xnu/blob/main/osfmk/kern/bsd_kern.c) charged **6,826 of 6,911 MiB (98.8%)** to the checkpointer. In 14 other large intervals, the host wrote 3,904 MiB and the checkpointer wrote zero. Process deltas require the same PID at both endpoints.

### Checking for background writeback

In eight more trials, we modified one page of a separate temporary file on the same volume. Each time macOS marked the page clean, we modified it again. Every 100 ms we checked [which pages macOS still marked as modified](https://github.com/apple-oss-distributions/xnu/blob/main/bsd/kern/kern_mman.c). We sampled one page every 32 MiB of the first TOAST file and counted transitions only while the page stayed in memory.

The separate file’s page cleared **eight times, 29.8–30.1 seconds apart**. Three of those observations fell below the 100 MiB threshold. We grouped adjacent large intervals and matched page checks by midpoint. All five bursts outside checkpoint sync cleared pages in both files. Four also had slow span writers queued. All four checkpoint bursts cleared TOAST pages while leaving the separate file’s page pending. This points to periodic background writeback. The counters cannot identify the macOS process that initiated it.

Across **20 trials**, all **332,800 spans** matched on readback. We verified export order separately. Each of the 5,120 traces returned 8,576 tokens and 0.5234375 in model cost.

### Reproduce the disk measurements

The first command analyzes the 12 main trials, including confirmed lock queues during sync regardless of burst size. The second analyzes the separate page checks. Replays need macOS, PostgreSQL 14, the [driver setup](#reproduce-the-studies) and `pg_stat_statements`. A forced checkpoint after readback validates logging outside the measurement window.

```sh
python3 -m results.ingestion.compare_otlp_disk_io results/otlp-disk-io/macos.json.gz results/otlp-disk-io/macos-early.json.gz
```

```sh
python3 -m results.ingestion.compare_otlp_disk_io results/otlp-disk-io/macos-pages.json.gz
```

Install the replay dependencies.

```sh
.venv/bin/python -m pip install psutil==7.2.2 matplotlib==3.11.2
```

Choose the default run, the earlier checkpoint or the page checks.

```sh
.venv/bin/python -m bench.ingestion.otlp_storage_waits --disk-io --output otlp-disk-io.json.gz
```

```sh
.venv/bin/python -m bench.ingestion.otlp_storage_waits --disk-io --max-wal-mb 512 --output otlp-disk-io-early.json.gz
```

```sh
.venv/bin/python -m bench.ingestion.otlp_storage_waits --disk-io pages --output otlp-disk-io-pages.json.gz
```

Plot the default run.

```sh
.venv/bin/python -m results.ingestion.plot_otlp_disk_io --input otlp-disk-io.json.gz --output otlp-disk-io.png
```

[Default and 4 GiB](../otlp-disk-io/macos.json.gz) · [512 MiB](../otlp-disk-io/macos-early.json.gz) · [Page checks](../otlp-disk-io/macos-pages.json.gz) · [macOS counters](../../bench/ingestion/otlp_disk_io.py) · [Analysis](compare_otlp_disk_io.py)

## Who schedules the 30-second writeback?

**On this Mac, `launchd` (PID 1) called `sync()` every 30 seconds.** We first checked its [installed timer](../otlp-sync/README.md#inspect-the-installed-timer) and saw PID 1 kernel CPU time rise during all nine writebacks across two filesystems. A [second replay with `fs_usage`](#direct-tracing-of-launchd-sync-calls) confirmed the caller and measured each call.

[![PID 1 kernel CPU time and pending writes clearing on the two filesystems across the full run.](otlp-sync.png)](otlp-sync.png)

### Matching writeback to extension waits

We put a temporary file on PostgreSQL’s volume and another on a separate APFS disk image. Before ingestion, `fsync()` cleared only the first file’s modified page. One explicit [system-wide sync](https://github.com/apple-oss-distributions/xnu/blob/xnu-12377.101.15/bsd/vfs/vfs_syscalls.c#L3198-L3245) cleared both. During the replay we marked each page modified again as soon as it cleared.

The disk image’s page cleared every 30.0–30.1 seconds. Eight of nine pairs cleared within 250 ms of each other. Five trials contained both a 400 ms window centered on the pair and a control window one second earlier. The table shows medians **during writeback / earlier**. We used the nearest counter readings to each edge. PID 1’s kernel time covers all its work and has 10 ms resolution.

| Spans/s | Pairs | PID 1 kernel time (ms) | Host writes (MiB) | Windows with slow writes queued |
| ---: | ---: | ---: | ---: | ---: |
| 560 | 2 | 125 / 0 | 554 / 29 | 1 / 0 |
| 680 | 3 | 130 / 0 | 654 / 50 | 2 / 0 |

In three windows, one PostgreSQL backend extended the TOAST file that holds large spans while three others waited for the lock. All 12 upserts took at least 50 ms. No control showed that queue and no window contained a PostgreSQL `DataFileSync` sample.

The fourth pair cleared **448 ms apart**, outside the original cutoff. Widening both the pairing limit and the window to one second included that pair’s 277 ms upsert and excluded an early pair without a full control. Four of the five eligible windows now showed a queue. Across all nine pairs, including times outside ingestion, PID 1 used **80–140 ms** of kernel CPU versus **0–10 ms** in the preceding second.

Across eight trials at the default and 4 GiB WAL limits, all **133,120 spans** matched on readback. We checked export order and verified 8,576 tokens and 0.5234375 in model cost for each of 2,048 traces.

### Reproduce the sync study

The first command uses the [published report](../otlp-sync/macos.json.gz). The replay uses the [disk study setup](#reproduce-the-disk-measurements), mounts a temporary 64 MiB sparse image and runs one system-wide sync for calibration. It detaches the image on exit.

```sh
python3 -m results.ingestion.compare_otlp_sync results/otlp-sync/macos.json.gz
```

```sh
.venv/bin/python -m bench.ingestion.otlp_sync --output otlp-sync.json.gz
```

```sh
.venv/bin/python -m results.ingestion.plot_otlp_sync --input otlp-sync.json.gz --output otlp-sync.png
```

[Observer](../../bench/ingestion/otlp_sync.py) · [Analysis](compare_otlp_sync.py) · [Timer and caller checks](../otlp-sync/README.md)

## Direct tracing of launchd sync calls

**Five of eight `launchd` sync calls during hybrid ingestion overlapped slow PostgreSQL writes queued for the same file.** None of the eight controls showed that queue. When span writes stall at regular intervals on macOS, check host writeback alongside PostgreSQL checkpoints.

We traced nine calls with `fs_usage` on macOS 26.4. The median gap between starts was **30.006 seconds**. Both filesystems’ modified pages first read clean during each call. One call fell between trials. The other eight lasted **116–1,120 ms**. Each control covered the same duration immediately before the call.

| Spans/s | Calls with a queue | Calls with a slow queue | Slow writes |
| ---: | ---: | ---: | ---: |
| 560 | 3/4 | 2/4 | 8 |
| 680 | 4/4 | 3/4 | 12 |

[![Eight launchd sync calls at 560 and 680 spans per second. Five overlap slow extension queues. The longest call lasted 1,120 ms.](otlp-fs-usage.png)](otlp-fs-usage.png)

We counted a queue when one writer held the lock to grow the large-span storage file (TOAST) and another waited. For a slow queue, we also matched the holder’s `DataFileExtend` and a waiter’s `extend` samples to span writes lasting at least 50 ms each. The longest of those writes took **296 ms at 560 spans/s** and **616 ms at 680 spans/s**. No checkpointer `DataFileSync` sample fell inside a call or control. The trace identifies the caller but cannot establish the cause of every slow write.

Across two rounds at 1 and 4 GiB write-ahead log limits, all **133,120 spans** matched on readback. Export order was correct. Each of 2,048 traces had 8,576 tokens and 0.5234375 in model cost.

```sh
python3 -m results.ingestion.compare_otlp_fs_usage results/otlp-sync/macos-fs-usage.json.gz
```

[Call intervals and replay data](../otlp-sync/macos-fs-usage.json.gz) · [Run the trace](../otlp-sync/README.md#check-the-caller-directly) · [Analysis](compare_otlp_fs_usage.py)

## Timed syncs and matched controls

**A system-wide sync can trigger a PostgreSQL write stall on this Mac.** Slow writers queued for the same TOAST file during **16 of 24** timed `os.sync()` calls. We saw no slow queues at the same time offsets in the 24 controls. PostgreSQL logged no checkpoints during ingestion.

We replayed the same hybrid batches twice per pair, each time on a fresh database. At the start of cycle seven a timer thread either called `os.sync()` or woke and returned. We balanced which ran first. Calls lasted 78–315 ms.

| Spans/s | Polls with an extension wait | Next second p95 | Run p95 |
| ---: | ---: | ---: | ---: |
| 560 | 10.6% / 0% | +99.2 ms | −5.5 ms |
| 680 | 7.5% / 0% | +25.6 ms | +3.4 ms |

Wait percentages show the median share of polls with an `extend` waiter in the next second, **sync / control**. That share rose in 23 of 24 pairs. Latency columns show the median paired change from scheduled arrival to acknowledgment. Next-second p95 rose in 9 of 12 pairs at 560 spans/s and 8 of 12 at 680. Over the full measured run, the change was small at both rates.

[![Paired p95 changes at both rates for arrivals in the next second and across the measured run. Filled dots identify slow queues in the sync trial.](otlp-timed-sync.png)](otlp-timed-sync.png)

The largest swings came from pairs with a backlog before the timer fired. Among pairs with no earlier spans outstanding in either trial, next-second p95 rose by a median **99.2 ms** at 560 spans/s (8 pairs) and **50.1 ms** at 680 (5 pairs). The chart uses a logarithmic scale beyond ±50 ms to show every pair.

The sampler also stalled. The median longest gap between polls rose from 14 ms in controls to 91 ms at 560 spans/s and 73 ms at 680. Independent driver timers recorded span writes of at least 50 ms in **18 of 24** sync windows and **2 of 24** controls. One control showed background writeback and the only slow control queue in the wider one-second window.

All **399,360 spans** matched on readback across 54,400 requests. We verified export order and checked 8,576 tokens and 0.5234375 in model cost for each of 6,144 traces.

```sh
python3 -m results.ingestion.compare_otlp_timed_sync results/otlp-sync/macos-timed.json.gz
```

[Paired trials](../otlp-sync/macos-timed.json.gz) · [Run the experiment](../otlp-sync/README.md#schedule-a-sync-during-ingestion) · [Analysis](compare_otlp_timed_sync.py)

## Separate storage sampling from wait polling

**The wait poller kept running through slow storage queries.** We moved the 100 ms file and host checks to a worker with its own PostgreSQL connection. In the second after the scheduled sync time, the median longest gap between polls fell from **91.2 to 6.1 ms** at 560 spans/s and **72.9 to 6.2 ms** at 680. The poller targets 5 ms.

In the rerun, 15 storage queries lasting at least 50 ms overlapped a timed sync. **346 polls** started and finished inside both intervals. **307** saw a writer waiting to extend a file. The original loop completed zero polls during 16 such queries.

[![Median longest gaps and share of polls with extension waits for both samplers. Each dot shows one trial in the second after the scheduled burst.](otlp-sampling.png)](otlp-sampling.png)

At 680 spans/s, the share of polls with an `extend` wait rose in all 12 sync trials relative to their controls. Next-second p95 latency rose in only six. At 560 spans/s it rose in ten. The table shows the median of the 12 differences at each rate, subtracting control p95 from sync p95 within each pair.

| Spans/s | Storage checks | Next second p95 | Run p95 |
| ---: | --- | ---: | ---: |
| 560 | Inline | +99.2 ms | −5.5 ms |
| 560 | Separate | +93.8 ms | +18.6 ms |
| 680 | Inline | +25.6 ms | +3.4 ms |
| 680 | Separate | −2.7 ms | −15.3 ms |

We observed slow extension queues during 12 of 24 sync calls and none of the matching control intervals. PostgreSQL logged no checkpoints. The two sampler designs ran at different times on the same Mac. The replay shows better coverage during stalls. Differences in p95 between runs cannot establish a speedup for MLflow.

All **399,360 spans** matched on readback. We verified export order across 54,400 requests and checked 8,576 tokens and 0.5234375 in model cost for each of 6,144 traces.

```sh
python3 -m results.ingestion.compare_otlp_timed_sync \
  --baseline results/otlp-sync/macos-timed.json.gz results/otlp-sync/macos-separate-storage.json.gz
```

[Separate sampler data](../otlp-sync/macos-separate-storage.json.gz) · [Replay and chart commands](../otlp-sync/README.md#separate-storage-sampling-from-wait-polling) · [Sampler](../../bench/ingestion/otlp_sampler.py)

## Why p95 rose in only six pairs

**At 680 spans/s, time blocked behind earlier requests moved in the same direction as p95 in 10 of 12 pairs.** Each PostgreSQL poll checked all four clients for an `extend` wait. The 95th percentile came from one span’s arrival-to-acknowledgment time. A different request set that percentile in every sync trial compared with its control.

We ranked the 19,328 spans that arrived in the target seconds, separately for each trial. Each bar splits the latency of the span at p95. Server time includes the database driver. Other time includes batching, dispatch, encoding and HTTP overhead. Wait polls show the share of samples with at least one writer waiting for a file extension lock.

[![All 12 pairs at 680 spans/s, with extension wait shares and p95 split into client blocking, server time and other work.](otlp-p95.png)](otlp-p95.png)

- **Pair 8.** Server time rose 166.8 ms, but client blocking fell 221.6 ms. Other time rose 1.0 ms, leaving p95 **53.8 ms lower**. The span that set p95 during sync actually took 201.6 ms longer than that same span in the control.
- **Pair 11.** At the scheduled burst, 130 earlier spans still awaited acknowledgment versus 10 in the control. Client blocking rose 334.5 ms and p95 rose **248.3 ms**, even though server time fell 35.1 ms.

Five sync trials had an `extend` wait in an earlier request while the p95 request was blocked. None had a matching sample in the p95 request’s own recorded database calls. We could only match SQL and fetch calls lasting at least 10 ms. Shorter waits could escape detection.

The 24 original trials verified **199,680 spans** and **3,072 trace totals**. We also replayed each distinct schedule once with sync and once without. All 49,920 spans matched on readback, with 8,576 tokens and 0.5234375 in model cost for each of 768 traces. The chart uses only the original timings.

```sh
python3 -m results.ingestion.compare_otlp_p95 results/otlp-sync/macos-separate-storage.json.gz --output p95-680.csv
```

[Per-trial measurements](../otlp-sync/p95-680.csv) · [Timing and wait definitions](../otlp-sync/README.md#follow-the-span-at-p95) · [Analysis](compare_otlp_p95.py)

## What blocked the client at 680 spans per second

**Each batch at p95 waited behind three to eight earlier requests on the same client.** Across 12 pairs, 82 of the 89 requests blocked the client for 100 ms or less each. Together they accounted for **67% of the backlog**. Looking only at long stalls would miss most of the delay.

[![Blocking requests by client for all 12 control and sync pairs, split into estimated PostgreSQL waits, Python garbage collection, other server time and client overhead.](otlp-backlog.png)](otlp-backlog.png)

Seven requests each blocked the client for over 100 ms.

- **Sync trials 2, 5, 7 and 10.** One span upsert per trial spent an estimated 150–180 ms waiting for PostgreSQL to extend a file or release its extension lock. That covered more than half the backlog in each trial.
- **Controls 3 and 8.** Full Python garbage collection overlapped 114.6 and 217.2 ms of blocking. During those collections PostgreSQL reported waiting for client input.
- **Sync trial 11.** Client 1’s first batch in the queue was ready 1.092 seconds before the scheduled burst. Request 212 waited **451.9 ms** behind requests 206–211. Request 207 alone contributed 201.1 ms, including [126.7 ms closing database cursors](#what-delayed-cursor-closes).

Other server time was the largest component in 18 of 24 trials. It includes driver work and waits that sampling missed. Garbage collection overlap alone cannot establish how much delay it caused.

All 24 backlogs match the [p95 measurements](../otlp-sync/p95-680.csv). Six fresh verification runs reproduced all 49,920 spans and 768 trace totals. The chart uses the original timings.

```sh
python3 -m results.ingestion.compare_otlp_backlog results/otlp-sync/macos-separate-storage.json.gz --output blockers-680.csv
```

[All 89 blocking requests](../otlp-sync/blockers-680.csv) · [How we separated waits and garbage collection](../otlp-sync/README.md#trace-the-blocking-requests) · [Analysis](compare_otlp_backlog.py)

## What delayed cursor closes?

**At least 117.59 ms of the original 126.7 ms fell inside the system-wide sync.** Less than 0.79 ms could have overlapped Python garbage collection. The original profiler summed all closes in request 207, so it cannot identify the exact call or PostgreSQL wait.

We repeated the 12 pairs at 680 spans/s on macOS and timed **253,952 individual closes**. In pair 11’s sync trial, client 1 spent **0.226 ms** on request 207’s 12 closes. The original stall did not recur.

| Cursor type | Closes | Median | Longest |
| --- | ---: | ---: | ---: |
| Buffered | 230,848 | 0.25 µs | 0.213 ms |
| Named (server-side) | 23,104 | 232.75 µs | 161.637 ms |

All 13 closes lasting at least 10 ms used named cursors. None overlapped a scheduled sync or the matching control window. For 12 of the 13, every sample showed PostgreSQL waiting for the client’s next command (`ClientRead`). The longest close overlapped **161.4 ms of full Python garbage collection**. The remaining close showed an active `CLOSE` with no reported wait.

The separate one-pair pilot captured a different delay. A **95.7 ms** close fell entirely inside a sync, with no garbage collection. All 19 samples showed PostgreSQL running `CLOSE` with no reported wait. Other connections reported file extension waits in those same polls. **Check the connection that closed the cursor** before attributing a delay to another writer’s wait.

[![Three cursor closes over 50 ms. Two overlap Python garbage collection while PostgreSQL is idle. The third overlaps a sync while PostgreSQL runs CLOSE.](otlp-closes.png)](otlp-closes.png)

The 12 pairs verified **199,680 spans** in 27,200 requests. The pilot verified another 16,640 spans. All 3,328 traces matched the expected 8,576 tokens and 0.5234375 in model cost.

```sh
python3 -m results.ingestion.compare_otlp_closes results/otlp-sync/macos-closes.json.gz \
  --original results/otlp-sync/macos-separate-storage.json.gz --output closes-680.csv
```

[Individual calls ≥10 ms](../otlp-sync/closes-680.csv) · [Pilot calls](../otlp-sync/closes-680-pilot.csv) · [How to reproduce the study](../otlp-sync/README.md#time-individual-cursor-closes) · [Analysis](compare_otlp_closes.py)

## Does a system-wide sync stall CLOSE?

**We reproduced the stall with PostgreSQL utility tracking on.** When we started the sync 180 ms before closing the cursor, all seven overlapping `CLOSE` commands took **69–109 ms**. With tracking off for the target command, all nine overlaps finished within **0.043 ms**.

We ran stock MLflow 3.18.0 at 680 spans/s on macOS with PostgreSQL 14.19. Just before the same named cursor closed in each pair, another thread called `os.sync()` or did nothing. Both trials held the cursor for the same scheduled delay before starting the close timer.

| Lead and tracking | 60 ms, on | 180 ms, on | 180 ms, off |
| --- | ---: | ---: | ---: |
| Sync overlaps | 11/12 | 7/12 | 9/12 |
| Sync (ms) | 0.0765 | 70.9450 | 0.0150 |
| Control (ms) | 0.0770 | 0.0540 | 0.0095 |
| Paired change (ms) | −0.0050 | +70.9100 | +0.0045 |

Times measure how long PostgreSQL stayed active on `CLOSE`. Medians include all 12 pairs per column, even when the sync ended before the close started. We subtract each control from its sync trial before taking the median paired change. Each line below connects one pair.

[![PostgreSQL active time by pair. Only the 180 ms lead with utility tracking on produced stalls over 50 ms.](otlp-close-sync.png)](otlp-close-sync.png)

**Where did the time go?** The seven slow commands recorded just 5–8 µs of execution in `pg_stat_statements`. All 114 polls showed the closing connection active without a named wait. None of the seven calls overlapped Python garbage collection. A different connection was extending a file, a pattern we also saw around the nine fast closes with tracking off.

For a slow MLflow cursor close, check `pg_stat_statements.track_utility` and compare the driver timer with both PostgreSQL timers. The extension records statement statistics after its execution timer stops. The [cursor name experiment](#does-writing-new-query-text-stall-close) isolates the write in a fresh replay. The original 126.7 ms request lacked that measurement.

All **599,040 spans** matched on readback across 81,600 requests. Each of the 9,216 traces had 8,576 tokens and 0.5234375 in model cost.

```sh
python3 -m results.ingestion.compare_otlp_close_sync \
  results/otlp-sync/target-closes-60.json.gz results/otlp-sync/target-closes-180.json.gz \
  results/otlp-sync/target-closes-180-untracked.json.gz --output target-closes.csv
```

[All 72 targeted closes](../otlp-sync/target-closes.csv) · [Run the experiment and interpret the timers](../otlp-sync/README.md#trigger-a-sync-before-a-named-cursor-close) · [Analysis](compare_otlp_close_sync.py)

## Does writing new query text stall CLOSE?

**Only new cursor names stalled during a sync.** On stock PostgreSQL 14.19, all ten overlapping closes with new names took **35–103 ms**. All seven with previously recorded names finished in **7–19 µs**. In the six blocks where both overlapped, the median difference was **78.46 ms**.

We ran MLflow 3.18.0 at 680 spans/s on macOS with a 180 ms lead. Utility tracking stayed on. Before each trial’s target close, another connection closed a cursor with either the same name or a different name of equal length. We checked the exact query text in the statistics file before and after each call.

| PostgreSQL active time | New name | Reused name |
| --- | ---: | ---: |
| Sync overlaps | 10/12 | 7/12 |
| Median with sync | 81.2805 ms | 0.0170 ms |
| Median control | 0.0365 ms | 0.0080 ms |
| Median paired change | +81.2485 ms | +0.0080 ms |

Medians in the table include every trial, even when the sync ended early. Each line connects the sync trial to its control.

[![PostgreSQL CLOSE duration for each pair. Nine unique names exceeded 50 ms during sync. Every reused name stayed below 0.05 ms.](otlp-close-names.png)](otlp-close-names.png)

**Where did the time go?** Stock PostgreSQL reported no wait in 158 active samples of the ten slow closes. In a separate 12-trial replay, we marked only the call that writes new query text in `pg_stat_statements`. Both overlapping new names stalled. All 45 active samples landed inside that write. The two overlapping reused names finished within 16 µs.

For a slow MLflow close, compare PostgreSQL active time with the extension’s execution counter. The counter stops before the write. This test explains the reproduced stalls without requiring a change to MLflow’s cursor naming.

Both runs passed readback for all **499,200 spans** in 68,000 requests. Each of the 7,680 traces had 8,576 tokens and 0.5234375 in model cost.

```sh
python3 -m results.ingestion.compare_otlp_close_names \
  results/otlp-sync/close-names.json.gz --output close-names.csv
```

[48 stock closes](../otlp-sync/close-names.csv) · [12 diagnostic closes](../otlp-sync/close-names-marked.csv) · [Run both experiments](../otlp-sync/README.md#compare-unique-and-reused-cursor-names) · [Analysis](compare_otlp_close_names.py)

## Does utility tracking distort ingestion latency?

**Utility tracking raised named cursor close p95 in 33 of 36 pairs** (median +0.33 ms). Span p95 rose in 18 pairs and fell in 18. The median throughput change was zero.

We replayed hybrid batching at 680 spans/s on macOS with MLflow 3.18.0 and PostgreSQL 14.19. Each pair used the same arrivals with `pg_stat_statements.track_utility` on and off. Both settings recorded span upserts. We removed the [deliberate pause before closing a cursor](#does-writing-new-query-text-stall-close).

| Run | Scheduled sync | Pairs | Span p95 | Spans/s | Close p95 |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | None | 12 | −59.1 ms | +1.63 | +0.345 ms |
| 1 | One | 12 | +18.9 ms | +0.79 | +0.357 ms |
| 2 | None | 6 | +11.8 ms | 0 | +0.293 ms |
| 2 | One | 6 | −4.3 ms | 0 | +0.181 ms |

The last three columns show median paired changes, tracking on minus off. Both settings saturated in the first 15 pairs of run 1. Neither saturated in the remaining nine or in the repeat. We kept all trials and [traced the recovery](#why-did-both-tracking-settings-recover).

[![Paired changes in span p95, throughput and named cursor close p95. Close p95 increased in 33 pairs. Span p95 moved in both directions.](otlp-utility.png)](otlp-utility.png)

**Stalls were rare.** Among closes overlapping a scheduled sync, 5 of 86 took at least 50 ms with tracking on, compared with 0 of 72 with it off. PostgreSQL was active on `CLOSE` during all five. The only other stall overlapped Python garbage collection while PostgreSQL was idle.

When comparing MLflow builds, keep utility tracking fixed and measure client latency separately. Both runs verified all **599,040 spans** across 81,600 requests. Each of the 9,216 traces matched 8,576 tokens and 0.5234375 in model cost.

```sh
python3 -m results.ingestion.compare_otlp_utility \
  results/otlp-sync/otlp-utility.json.gz results/otlp-sync/otlp-utility-repeat.json.gz \
  --output utility-680.csv --closes utility-closes.csv
```

[72 trials](../otlp-sync/utility-680.csv) · [Closes ≥10 ms](../otlp-sync/utility-closes.csv) · [Run the study and compare timings](../otlp-sync/README.md#compare-utility-tracking-during-ingestion)

## Why did both tracking settings recover?

**The clients started getting replies fast enough to drain their queues.** At 680 spans/s, each of four clients could spend 42.8–44.0 ms per request before falling behind. Each client waited for one reply before sending its next batch. Mean request time exceeded that budget in all 30 saturated trials and only one of the next 18.

| Run 1 medians | First 15 pairs | Last 9 pairs |
| --- | ---: | ---: |
| Delivered spans/s | 591 | 680 |
| End-to-end p95 | 2,015 ms | 297 ms |
| Time blocked behind earlier requests at p95 | 1,943 ms | 213 ms |
| Client time per request | 49.6 ms | 35.1 ms |
| Server time per request | 46.3 ms | 32.7 ms |
| Database driver time per request | 33.1 ms | 22.8 ms |
| Host CPU busy | 91.2% | 46.6% |

Server time includes the driver and sits inside client time. The client queue already held a median **817 spans** before the scheduled sync or no-op in saturated trials.

[![Across 48 trials, queue growth and host CPU use fell as requests became faster. PostgreSQL ClientWrite waits fell while file extension waits persisted.](otlp-recovery.png)](otlp-recovery.png)

**Host CPU contention is the strongest lead.** PostgreSQL reported waiting to send results to MLflow (`ClientWrite`) in 32.6% of polls before recovery and 17.1% afterward. CPU use, server time and this wait share fell in all 12 comparisons matched by schedule, sync and tracking. File extension waits fell in only five. The samples cannot identify which process freed CPU. We tested the explanation by [adding CPU load](#can-cpu-contention-cause-saturation).

A fresh 12-trial replay delivered a median **680 spans/s** at 44.7% host CPU use. All 99,840 spans matched on readback. Each of 1,536 traces returned 8,576 tokens and 0.5234375 in model cost.

[Inspect the transition and replay the study](../otlp-sync/README.md#trace-the-recovery-at-680-spans-per-second) · [Trial measurements](../otlp-sync/recovery-680.csv) · [Cycle measurements](../otlp-sync/recovery-cycles.csv)

## Can CPU contention cause saturation?

**Yes, on this Mac.** At 680 spans/s, all 12 trials with added CPU load saturated, compared with one of 12 controls. This reproduced the backlog with utility tracking both on and off. It cannot identify the process behind the earlier slowdown.

We ran four extra processes on the ten-core Mac. They slept in controls and performed arithmetic in loaded trials. Each pair replayed the same arrivals. We reversed trial order on the second pass through each schedule and issued no system syncs.

| Utility tracking | CPU load | Saturated | Span p95 | Queue growth | `ClientWrite` |
| --- | --- | ---: | ---: | ---: | ---: |
| On | Control | 1/6 | 311 ms | +12.5 | 19.3% |
| On | Added | 6/6 | 8,485 ms | +3,240.5 | 30.5% |
| Off | Control | 0/6 | 277 ms | 0 | 17.2% |
| Off | Added | 6/6 | 7,216 ms | +2,941 | 24.6% |

The last three columns show medians. Queue growth counts additional spans waiting to send. `ClientWrite` counts the share of polls where PostgreSQL was waiting to send data to a client.

[![Paired trials with and without CPU load. Queue growth increased in every pair. Span p95 and ClientWrite rose in 11 of 12 pairs.](otlp-cpu.png)](otlp-cpu.png)

Median host CPU use rose from 50.9% to 89.5%. The median of the trial means rose from 36.75 ms to 67.61 ms per request, beyond the 42.8–44.0 ms available. The median paired increase in p95 was **6.52 seconds**. Waiting behind earlier requests accounted for a median increase of 6.47 seconds at p95.

All **199,680 spans** matched on readback across 27,200 requests. Each of 3,072 traces returned 8,576 tokens and 0.5234375 in model cost.

```sh
python3 -m results.ingestion.compare_otlp_cpu results/otlp-sync/otlp-cpu.json.gz --output cpu-680.csv
```

[24 trials](../otlp-sync/cpu-680.csv) · [Run the experiment and inspect exceptions](../otlp-sync/README.md#test-cpu-contention-at-680-spans-per-second) · [Analysis](compare_otlp_cpu.py)

## How many CPU workers cause saturation?

**Two busy workers at 680 spans/s on this Mac.** With PostgreSQL utility tracking either on or off, two of three arrival schedules saturated at two workers. Every schedule saturated at three and four. None saturated at zero or one.

The threshold requires [saturation](#measure-sustained-overload) in at least two schedules at that worker count and every higher count tested. The last three columns show medians for **tracking on / off**. Queue growth counts additional spans waiting to send. `ClientWrite` is the share of polls where PostgreSQL was waiting to send results.

| Busy workers | Saturated per setting | Span p95 (ms) | Queue growth | `ClientWrite` |
| ---: | :---: | ---: | ---: | ---: |
| 0 | 0/3 | 278 / 297 | −17 / 0 | 19.0% / 17.4% |
| 1 | 0/3 | 376 / 414 | −7 / +68 | 20.7% / 20.3% |
| 2 | 2/3 | 1,162 / 1,332 | +393 / +559 | 21.3% / 21.4% |
| 3 | 3/3 | 3,321 / 3,266 | +1,452 / +1,640 | 21.1% / 20.9% |
| 4 | 3/3 | 4,573 / 5,283 | +2,141 / +2,221 | 24.3% / 22.8% |

[![At two busy workers, median span p95 exceeded one second with both tracking settings. The unsent queue grew in all six trials.](otlp-cpu-sweep.png)](otlp-cpu-sweep.png)

At two workers, the four clients had **42.8–44.0 ms per request** to keep up. All six trials exceeded that budget. Four also fell below 95% delivery. Moving to three workers more than doubled median queue growth under both settings while `ClientWrite` barely changed. Check the client queue alongside database waits.

**Check the baseline first.** In a separate [sweep on a busy host](../otlp-sync/cpu-sweep-busy.csv), all six zero-worker controls saturated. We kept those 30 trials separate. Across both sweeps, all **499,200 spans** matched on readback. Each of 7,680 traces returned 8,576 tokens and 0.5234375 in model cost.

```sh
python3 -m results.ingestion.compare_otlp_cpu results/otlp-sync/otlp-cpu-sweep.json.gz --output cpu-sweep.csv
```

[30 trials](../otlp-sync/cpu-sweep.csv) · [Run the sweep and inspect the threshold](../otlp-sync/README.md#sweep-cpu-workers-at-680-spans-per-second) · [Analysis](compare_otlp_cpu.py)

## Why did the backlog grow while ClientWrite barely changed?

**The four clients were already busy at least 99.57% of the time.** Each client waited for a reply before starting its next batch. Adding a third CPU worker cost an average of 7.30 ms per request across six matched pairs. The server accounted for 6.74 ms of that increase, including 3.09 ms in SQL calls and 1.24 ms fetching rows.

Every 10.706-second window released 7,280 spans. With three workers the clients started 77–178 fewer requests, so the queue grew by **566–1,305 more spans** per window. Median p95 queue time, measured from batch release to request start, rose from 1.17 to 3.21 seconds.

[![Request time and backlog grew in all six pairs. The share of PostgreSQL polls with ClientWrite rose in two pairs and fell in four.](otlp-cpu-backlog.png)](otlp-cpu-backlog.png)

The share of polls that caught PostgreSQL waiting to send data (`ClientWrite`) barely moved. Its median went from 21.32% to 21.00% while fewer requests finished. **Compare spans ready to send with spans in requests started during the same window.** The difference gives exact queue growth.

We rechecked the [saved sweep](../otlp-sync/otlp-cpu-sweep.json.gz). All 12 trials passed the recorded readback and totals checks for **99,840 spans across 1,536 traces**.

```sh
python3 -m results.ingestion.compare_otlp_cpu_backlog results/otlp-sync/otlp-cpu-sweep.json.gz --output cpu-backlog.csv
```

[Six matched pairs](../otlp-sync/cpu-backlog.csv) · [Request timings and database waits](../otlp-sync/README.md#explain-the-backlog-at-two-and-three-workers) · [Analysis](compare_otlp_cpu_backlog.py)

## Which SQL calls slowed down at three CPU workers?

**Span upserts had the largest individual increase.** The original 3.09 ms increase per request included 1.70 ms from span upserts lasting at least 10 ms and 0.07 ms from other calls above that cutoff. The profiler kept only the combined time for shorter calls, which added 1.32 ms.

We repeated the six comparisons at 680 spans/s and timed every SQL execute by query type. In this run, driver time rose **3.88 ms per request** with the same number of calls. Span upserts added 1.51 ms. Trace timestamp updates, tag reads and trace header reads together added another 1.37 ms.

[![The largest increase was in span upserts. The full replay compares the driver with PostgreSQL for the same statements.](otlp-cpu-sql.png)](otlp-cpu-sql.png)

For the 11 query types PostgreSQL counted under both tracking settings, the full replay showed **3.64 ms more driver time and 0.81 ms more PostgreSQL execution time** per request. Span upserts accounted for 0.78 ms of the PostgreSQL increase. Polls caught a database wait outside the Client category in 3.49% and 3.55% of sampled calls. The recordings cannot divide the remaining 2.83 ms among planning, communication and CPU scheduling.

All **99,840 spans** matched on readback. Token and cost totals passed for all 1,536 traces.

```sh
python3 -m results.ingestion.compare_otlp_cpu_sql results/otlp-sync/otlp-cpu-sql.json.gz \
  --original results/otlp-sync/otlp-cpu-sweep.json.gz --output cpu-sql.csv
```

[All 12 query types](../otlp-sync/cpu-sql.csv) · [Run the comparison and inspect waits](../otlp-sync/README.md#compare-sql-calls-at-two-and-three-workers) · [Analysis](compare_otlp_cpu_sql.py)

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

With the [driver dependencies and PostgreSQL tools installed](#reproduce-the-studies), run from the repository root. The first command prints byte counts and saves the report. The second regenerates the chart from that report.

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

With the [driver dependencies and PostgreSQL tools installed](#reproduce-the-studies), run the benchmark and regenerate the chart.

```sh
.venv/bin/python -m bench.ingestion.storage_reuse_study --cycles 4 --traces 256 --rounds 3 --output rolling-storage.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_rolling_storage.py --input rolling-storage.json.gz --output rolling-storage.png
```

## Reading traces from PostgreSQL and S3

On Linux, MLflow’s median `get_trace` latency rose from **3.13 to 7.03 ms** when a small span came from the archive. Adding 64 KiB of text moved the medians to **3.53 and 8.07 ms**. Both runners used stock MLflow 3.18.0, PostgreSQL 16.16 over a Unix socket, and a disk-backed rclone 1.73.5 S3-compatible endpoint over local HTTP. These are warm tracking-store calls with one reader on the same host as both services. WAN latency, TLS, and the MLflow REST server are outside this measurement.

![Linux median and 95th-percentile trace read latency for PostgreSQL and S3-compatible archive storage.](archive-reads.png)

Each cell gives **median / 95th percentile** in milliseconds. Each distribution contains 768 timed reads. The 95th percentile uses the nearest rank.

| Runner | Span | PostgreSQL (ms) | S3 archive (ms) |
| --- | --- | ---: | ---: |
| Linux x86-64 | Small | 3.13 / 3.50 | 7.03 / 7.53 |
| Linux x86-64 | +64 KiB | 3.53 / 3.85 | 8.07 / 8.72 |
| macOS arm64 | Small | 0.86 / 0.99 | 2.22 / 2.52 |
| macOS arm64 | +64 KiB | 1.02 / 1.18 | 2.40 / 2.76 |

A separate diagnostic read showed where the paths diverged. PostgreSQL served the complete trace in five SQL statements. The archive path used four SQL statements for metadata, then one HTTP `HEAD` and one `GET` for the span object. Both sizes and both hosts showed the same request counts. PostgreSQL stored 399 or 65,964 bytes of span JSON per trace. The corresponding S3 objects held 143 or 65,713 bytes of protobuf. [Linux samples and request counts](../archive-reads/linux.json.gz) · [macOS samples and request counts](../archive-reads/macos.json.gz) · [Linux benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46368593897/job/141679956628)

For each size, the runner wrote 128 completed single-span traces, cloned the database, then archived every trace in one copy. It warmed each route once per ID. In each of six timed rounds it shuffled the IDs and read the same ID from both copies back to back. Each route went first three times per ID. Only the `get_trace` call was timed. All **6,144 timed reads** matched the original span fields and trace headers, with the two archival routing tags checked against the expected location. The fixture also verified the exact S3 object keys and cleared database payloads. [Benchmark runner](../../bench/reads/archive_read_study.py) · [Readback and missing-object test](../../tests/reads/test_s3_read_fixture.py)

### Reproduce the read comparison

Run from the repository root with PostgreSQL’s `initdb`, `pg_ctl`, and `psql`, plus `rclone`, on your `PATH`. The runner creates a temporary PostgreSQL cluster and S3 endpoint with generated local credentials. [PostgreSQL setup](../../CONTRIBUTING.md#install-postgresql) · [rclone 1.73.5 downloads](https://downloads.rclone.org/v1.73.5/) · [rclone S3 server](https://rclone.org/commands/rclone_serve_s3/)

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-s3.txt
```

Run the PostgreSQL and S3 read comparison.

```sh
.venv/bin/python -m bench.reads.archive_read_study --traces 128 --rounds 6 --output archive-reads.json.gz
```

Optionally plot the saved results with Matplotlib.

```sh
.venv/bin/python results/ingestion/plot_archive_reads.py --input archive-reads.json.gz --output archive-reads.png
```

## Reading an archived trace with one S3 GET

**One S3 GET returned the same spans and saved about 23 ms per read on Linux with 20 ms of added delay per request.** For small spans, median read latency fell from 48.75 to 25.82 ms. With 64 KiB of extra text per span, it fell from 49.57 to 26.64 ms.

![Median MLflow read latency for stock and single-GET archive downloads at 0, 5 and 20 ms of added delay per S3 request.](single-get.png)

The table and chart show Linux x86-64 results. Each latency cell gives **median / 95th percentile** in milliseconds across 384 reads. Paired saving is the median of the stock time minus the single-GET time for the same trace in the same round.

| Extra text | Added delay | Stock (ms) | One GET (ms) | Paired saving |
| --- | ---: | ---: | ---: | ---: |
| Small | 0 ms | 6.18 / 15.67 | 4.26 / 18.01 | 1.90 ms |
| Small | 5 ms | 17.56 / 44.44 | 10.24 / 38.67 | 7.21 ms |
| Small | 20 ms | 48.75 / 93.41 | 25.82 / 64.11 | 22.84 ms |
| +64 KiB | 0 ms | 7.18 / 15.77 | 5.17 / 11.86 | 1.96 ms |
| +64 KiB | 5 ms | 18.61 / 31.87 | 11.24 / 25.55 | 7.33 ms |
| +64 KiB | 20 ms | 49.57 / 70.91 | 26.64 / 51.93 | 22.88 ms |

At zero added delay on Linux, the small-span median fell from 6.18 to 4.26 ms while the 95th percentile rose from 15.67 to 18.01 ms. On macOS arm64 the median paired saving at the 20 ms setting was 27.31 ms for small spans and 27.44 ms for larger spans. The median actual wait per request was 20.07 ms on Linux and 24.02–24.12 ms on macOS. [Linux samples and wire checks](../single-get/linux.json.gz) · [macOS samples and wire checks](../single-get/macos.json.gz) · [Linux benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46370118729/job/141684772873)

**Readback and missing objects.** All 9,216 timed reads matched the original trace headers, routing tags and span fields. We counted HTTP requests on every timed call. Stock issued one `HEAD` and one `GET`. The candidate issued one `GET`. We then deleted one known archive object per size on each host, leaving its database header in place. Stock received a 404 on `HEAD` and the candidate received a 404 on `GET`. Both returned the original header and zero spans. Restoring the exact bytes made both readers return the original span again. [Readback and HTTP checks](../../bench/reads/s3_read_fixture.py) · [Deletion and restoration](../../bench/reads/single_get_study.py)

**What changed.** Stock MLflow 3.18.0 downloads the archived protobuf through boto3’s managed transfer. The candidate streams one `GetObject` response into the same temporary file and uses MLflow’s existing parser. A malformed protobuf still raises MLflow’s corruption error. The measured objects were 143 and 65,713 bytes. For larger archives or unreliable connections, the stock downloader offers multipart transfers and retries after a response stream is interrupted. The candidate closes an interrupted response and passes the error to MLflow’s existing handler. [Candidate](../../bench/reads/single_get.py) · [Stream and parser tests](../../tests/reads/test_single_get.py) · [Boto3 transfer settings](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/customizations/s3.html#boto3.s3.transfer.TransferConfig)

**Method.** Both readers used the same 64 archived trace IDs per size, a single reader, PostgreSQL 16.16 and a disk-backed rclone 1.73.5 endpoint on loopback. Each reader warmed every ID once. Across six shuffled rounds, each route went first three times per ID and the delay order rotated. The benchmark adds one fixed wait before each actual S3 HTTP attempt and records the elapsed wait. Timing covers the complete `get_trace` call. Verification runs afterward. The delay models request latency on a local link at its native bandwidth.

Run with the [same dependencies and rclone setup](#reproduce-the-read-comparison).

```sh
.venv/bin/python -m bench.reads.single_get_study --traces 64 --rounds 6 --delays-ms 0 5 20 --output single-get.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_single_get.py --input single-get.json.gz --output single-get.png
```

## Interrupted reads across the S3 multipart threshold

**Stock MLflow returned the complete span on all 192 interrupted reads across Linux and macOS. The single-GET reader returned the correct header and zero spans on all 192 first calls.** Every archive object was still present. A second `get_trace` call recovered the original span in every case. A single-GET replacement needs to recover from an interrupted response before MLflow handles the download error as missing data. [MLflow archive reader](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/artifact/artifact_repo.py#L531-L552)

![Linux median time to a complete span with clean downloads and after one interruption. The single-GET recovery includes the caller’s second read.](multipart-reads.png)

Linux median `get_trace` time in milliseconds, with 32 observations per cell. For the last column we sum the two calls for each trace before taking the median. The benchmark knows each trace has one span and retries an empty result immediately, with no backoff.

| Archive size | Stock clean | One GET clean | Stock after cut, full span | One GET after cut, empty | One GET with caller retry, full span |
| --- | ---: | ---: | ---: | ---: | ---: |
| 8 MiB − 1 byte | 92.34 | 90.03 | 100.48 | 11.06 | 100.90 |
| 8 MiB + 1 byte | 93.62 | 90.28 | 101.67 | 10.74 | 101.08 |
| 12 MiB | 131.25 | 132.98 | 142.03 | 11.14 | 144.45 |

Within one byte of the threshold, median recovery times differed by less than 0.6 ms on both hosts. At 12 MiB, stock returned the full span in 142.03 ms on Linux and 41.76 ms on macOS. The two single-GET calls took 144.45 and 47.71 ms respectively. The raw reports include per-call timings, 95th percentiles, request ranges and delivered bytes. [Linux samples](../multipart-reads/linux.json.gz) · [macOS samples](../multipart-reads/macos.json.gz) · [Linux benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46376052249/job/141703712287)

**What retried.** Below 8 MiB, stock sent a `HEAD` and a full `GET`, then repeated the full `GET` after interruption. For each of the two larger objects, stock sent a `HEAD` and two range GETs. It repeated only the interrupted first range. At 12 MiB the intact second range held 4 MiB and was fetched once. The single-GET reader made no automatic retry at any size. Its caller’s second request downloaded the whole object. Both paths delivered the object size plus 4 MiB when recovering from this cut. [Pinned transfer implementation](https://github.com/boto/s3transfer/blob/0.19.3/s3transfer/download.py)

**How we tested.** A local HTTP proxy forwarded a disk-backed rclone response, kept the original content length, and closed the connection after exactly 4 MiB of the first GET covering byte zero. Clean reads used the same proxy. We checked each response’s byte range and delivered length. There was no added delay. Each reader warmed four archived trace IDs per size, then read them across eight paired rounds with alternating reader and condition order. We timed only the tracking-store calls and checked the original header, routing tags and every span field afterward. These timings include the local proxy and protobuf parsing. [Benchmark](../../bench/reads/multipart_read_study.py) · [HTTP proxy](../../bench/reads/multipart_fault.py) · [Retry test](../../tests/reads/test_multipart_fault.py)

Run with the [read-comparison setup](#reproduce-the-read-comparison).

```sh
.venv/bin/python -m bench.reads.multipart_read_study --traces 4 --rounds 8 --output multipart-reads.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_multipart_reads.py --input multipart-reads.json.gz --output multipart-reads.png
```

## Recovering a single GET with checksum validation

**With 20 ms added per S3 request, the prototype read a clean 64 KiB archive in 26.72 ms on Linux, down from 49.68 ms for default MLflow (medians).** When the stream broke, the prototype returned the full span in the original call. The prototype streams the first GET with boto3’s default response checksum policy. If the response body ends early, it closes the stream and asks MLflow’s existing managed downloader to fetch the whole object into the same temporary file. The caller makes one `get_trace` call. [Prototype](../../bench/reads/single_get.py)

![Linux median latency for default MLflow, SDK GET-first and GET with managed fallback for clean and interrupted reads with 20 ms added per S3 request.](sdk-reads.png)

Linux medians in milliseconds. Each cell covers 24 complete reads. “SDK GET-first” is unmodified MLflow with `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required`. On the pinned s3transfer 0.19.3 classic transfer path, that setting starts with an 8 MiB range GET and schedules any remaining ranges after the first completes. Default MLflow uses `when_supported`. [SDK implementation](https://github.com/boto/s3transfer/blob/0.19.3/s3transfer/download.py) · [AWS checksum settings](https://docs.aws.amazon.com/sdkref/latest/guide/feature-dataintegrity.html)

| Archive | Added delay per request | Download | Default MLflow | SDK GET-first | GET + fallback |
| --- | ---: | --- | ---: | ---: | ---: |
| 64 KiB | 0 ms | Clean | 7.67 | 6.10 | 5.28 |
| 64 KiB | 0 ms | Interrupted | 9.84 | 8.51 | 10.13 |
| 64 KiB | 20 ms | Clean | 49.68 | 27.70 | 26.72 |
| 64 KiB | 20 ms | Interrupted | 72.79 | 50.90 | 73.28 |
| 12 MiB | 0 ms | Clean | 153.53 | 151.37 | 147.78 |
| 12 MiB | 0 ms | Interrupted | 163.46 | 166.57 | 166.59 |
| 12 MiB | 20 ms | Clean | 190.76 | 192.99 | 168.54 |
| 12 MiB | 20 ms | Interrupted | 221.67 | 229.71 | 235.59 |

After a cut 4 MiB into a 12 MiB archive with 20 ms added per request, the fallback took 235.59 ms on Linux against 221.67 ms for default MLflow. The fallback had to restart the download, while default MLflow retried only the interrupted range. On macOS, clean 64 KiB medians at the same delay were 57.17 ms for default MLflow and 29.84 ms for the fallback. With no added delay on Linux, the fallback’s 64 KiB clean-read median fell to 5.28 ms but its 95th percentile reached 37.46 ms, versus 9.46 ms for default MLflow. [Linux samples](../sdk-reads/linux.json.gz) · [macOS samples](../sdk-reads/macos.json.gz) · [Linux benchmark](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46607471864/job/142503845425)

**Can the reader detect a changed span?** In a separate untimed test we changed one byte of a 143-byte archived protobuf on rclone’s disk, keeping its stored CRC32 checksum. The changed name, `Ingestion-root`, still parsed. Default MLflow and the fallback prototype rejected that payload and returned the original header with zero spans. SDK GET-first returned the changed name. Restoring the byte restored the original span on all three paths. Deleting the object produced one HTTP 404 and zero spans for each reader. The corruption check covered a single-part object with a CRC32 checksum. [Integrity test](../../bench/reads/sdk_integrity.py)

**Reproduce the comparison.** Each runner used four trace IDs per size, six rounds and all six reader orders for each ID. A loopback proxy cut one response after 32 KiB or 4 MiB. The two hosts used a local disk-backed S3 service. The 20 ms condition added a wait to every actual S3 request, including retries. We timed the tracking-store call, then verified the original header, every span field, request ranges and byte counts. All 1,152 timed reads completed in one call, including 576 interrupted downloads. [Setup](#reproduce-the-read-comparison) · [Runner](../../bench/reads/sdk_read_study.py)

```sh
.venv/bin/python -m bench.reads.sdk_read_study --traces 4 --rounds 6 --output sdk-reads.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_sdk_reads.py --input sdk-reads.json.gz --output sdk-reads.png
```

The [archive read failures study](../archive-read-outcomes/README.md) follows these errors through the Python client, the tracking server and a batch containing a healthy trace.

## Reproduce the studies

Run from the repository root on macOS or Linux as a non-root user. Put [PostgreSQL’s tools](../../CONTRIBUTING.md#install-postgresql) (`initdb`, `pg_ctl` and `psql`) on your `PATH`. Each runner creates and removes its own temporary database cluster.

Install the pinned MLflow and driver dependencies once.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-driver.txt
```

Start with the [agent trace quick check](#reproduce-the-agent-trace-study) or choose a full study below.

**Concurrent writes.** Compare the finder alone, the writer alone and both together.

```sh
.venv/bin/python -m bench.ingestion.chunk_ingest_study --output chunk-ingest.json.gz
```

**Span size.** Compare incoming payload sizes.

```sh
.venv/bin/python -m bench.ingestion.payload_study --output payload-study.json.gz
```

**Write phases.** Time serialization, database writes and commits.

```sh
.venv/bin/python -m bench.ingestion.phase_study --output phase-study.json.gz
```

**Span upsert.** Measure PostgreSQL execution, WAL and TOAST storage. Install the `pg_stat_statements` extension for your PostgreSQL version first.

```sh
.venv/bin/python -m bench.ingestion.upsert_study --output upsert-study.json.gz
```
