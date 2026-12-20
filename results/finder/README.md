# MLflow’s archival candidate finder

These studies time MLflow’s selection of the oldest eligible traces through its SQLAlchemy tracking store. They cover queue layout, a two-step alternative, ordering when MLflow splits a request across two SQL queries, and the cost of draining a queue three traces at a time. [Project overview](../../README.md)

The [proposed MLflow change](https://github.com/mlflow/mlflow/pull/28241) combines two tag writes during finalization. It saved six SQL statements per three-trace pass in the [PostgreSQL comparison](#writing-both-archival-tags-in-one-statement). A [separate SQLite review](https://github.com/mlflow/mlflow/pull/28241#pullrequestreview-6350427108) confirmed the statement savings after the patch moved to the tracing store.

## Through MLflow’s database driver

MLflow 3.18.0 took **112.18 ms** to select 100 traces from the oldest-first queue and **4.84 ms** from the equally archived scattered queue. We ran its actual SQLAlchemy candidate finder on three 100,000-trace databases initialized by MLflow’s migrations. Every timed call returned the expected trace IDs, experiment IDs and timestamps in order, with the same result digest as the earlier raw SQL study. [Upstream finder](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/tracking/sqlalchemy_store.py#L7151-L7230)

| Queue | MLflow finder (ms) | Raw global SQL (ms) | Replay of MLflow’s SQL (ms) |
| --- | ---: | ---: | ---: |
| Fresh | 1.70 | 0.94 | 0.95 |
| 95% archived, oldest first | 112.18 | 111.20 | 110.70 |
| 95% archived, scattered | 4.84 | 4.05 | 4.04 |

The raw column runs this repository’s global query directly. The replay runs the exact SQL and bound parameters captured from MLflow. Each value is the median of 12 caller-side measurements on PostgreSQL 16.16, from opening the managed session through fetching the batch, committing and closing the session. The methods shared one warm psycopg2 connection per queue and ran in all six possible orders. The finder’s median was 0.76 ms above raw SQL on the fresh queue and 0.98 ms above it on the oldest-first queue. [Timing samples, SQL and plans](../driver-study.json.gz) · [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45670762246)

The earlier reduced-schema study measured server planning and execution alone. Its fresh-queue plan scanned 30,882 tag rows looking for a span-location tag. MLflow’s migration puts the tag key first in the primary index, while the reduced fixture puts the trace ID first. Both migrated plans used that index for the lookup and found zero matching tags. [Earlier plan](../strategy-study/matrix.json.gz) · [MLflow migration](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/db_migrations/versions/867495a8f9d4_add_trace_tables.py#L57) · [Reduced schema](../../sql/schema.sql)

## Deferring the fallback

For a batch of 100, the two-step selector checks up to 200 of the oldest matching headers. If it fills the batch or finds fewer than 200 headers, it returns the eligible traces in order. Otherwise, it sends a second query that recomputes the entire batch. Both reads share a short, read-only, repeatable-read transaction. [Selector](../../bench/selection/two_step.py) · [Prefix query](../../sql/two_step_prefix.sql) · [Fallback query](../../sql/two_step_fallback.sql)

| Queue, 100,000 traces | MLflow finder (ms) | Single-statement probe (ms) | Two-step (ms) | Two-step fallback calls |
| --- | ---: | ---: | ---: | ---: |
| Fresh | 1.84 | 1.49 | **1.15** | 0/12 |
| 95% archived, oldest first | 112.71 | 28.46 | 28.96 | 12/12 |
| 95% archived, scattered | **5.36** | 27.72 | 27.41 | 12/12 |

Times are medians of 12 complete selection transactions per method, including checkout, isolation setup and commit on the same warm connection per queue. Every call returned the independently verified ordered batch. The two probes’ timing ranges overlapped within each archived layout. With archival scattered, two-step selection took **5.1× as long as MLflow’s finder**. For the rare experiment alone, all three medians were within 0.5 ms of one another on both archived queues. [Samples and plans](../two-step.json.gz) · [Rare experiment](../two-step-rare.json.gz) · [PostgreSQL 16.16 run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45672585264)

The largest fresh-queue difference appeared at **one million traces**. The single-statement probe took **14.79 ms** and its plan showed 67 just-in-time compilation functions, even though the fallback executed zero times. The two-step selector sent only the prefix query, whose plan showed no compilation, and took **1.40 ms**. MLflow’s finder took **2.10 ms**. [Million-trace samples and plans](../two-step-million-fresh.json.gz)

To verify the order under concurrent writes, a test commits two changes on a second PostgreSQL connection between the probe and fallback. An older trace becomes eligible and a tied candidate is archived. The fallback returns the exact pre-commit batch, including both tied IDs in order. A new transaction sees both changes and agrees with MLflow’s finder. [Concurrency test](../../tests/selection/test_two_step.py)

## From 1,000 to 1,001 experiments

Adding experiment 1,001 to the selection triggered a second candidate query and increased median batch-selection time by **0.90 ms** on this fixture. We asked MLflow 3.18.0 for the oldest 100 traces on the same migrated PostgreSQL 16.16 database, with 101 eligible traces in each of 1,001 experiments. [MLflow’s finder and merge](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/tracking/sqlalchemy_store.py#L7112-L7230)

| Selected experiments | Candidate SELECTs | Rows returned per SELECT | Rows kept per chunk | Median ms (min–max) |
| ---: | ---: | --- | --- | ---: |
| 1,000 | 1 | 100 | 100 | 2.68 (2.64–2.72) |
| 1,001 | 2 | 100 + 100 | 50 + 50 | 3.58 (3.52–3.73) |

Experiments 1,000 and 1,001 had traces with identical timestamps on either side of the chunk boundary. At the batch cutoff, trace ID `…0062` from experiment 1,000 ranked 100th and `…0063` from experiment 1,001 ranked 101st at the same timestamp. Every timed batch matched an independent global sort by timestamp and trace ID. Swapping the two experiments between chunks also preserved the exact order. [Fixture](../../bench/selection/chunk_fixture.py) · [Ordering test](../../tests/selection/test_chunk_study.py)

Timings cover 12 complete transactions per scope on one warm connection, alternating which scope ran first. The untimed query captures and replays verified the IDs, limits and row counts for each SELECT. [Raw samples, ordered rows and plans](../chunk-study.json.gz) · [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45676900586)

## Archive three traces per pass

On PostgreSQL 16.16 with local file storage, MLflow 3.18.0 took a median **22.14 ms** to archive a full batch of three traces. Selecting those traces took **3.11 ms**. Across all 210 full batches, selection accounted for **14.3%** of elapsed time. On the final empty pass it accounted for **94.6%**.

| Traces archived per pass | Measured passes | Median selection (ms) | Median complete pass (ms) |
| ---: | ---: | ---: | ---: |
| 3 | 210 | 3.11 | 22.14 |
| 2 | 7 | 2.58 | 15.14 |
| 0 | 7 | 2.51 | 2.65 |

![Candidate selection and complete archival time across 32 consecutive passes. The first full pass took 29.11 ms, the last full pass took 21.47 ms, and the empty pass took 2.65 ms.](drain-pass-times.png)

Each point is the median for that pass number across seven fresh queues. Each queue held 92 eligible traces across three experiments, with a root and child span per trace. Passes 1–30 archived three traces each, pass 31 archived the remaining two, and pass 32 confirmed the queue was empty. Selection includes experiment and retention lookups, the candidate query, and ordering. The complete pass includes selection, span serialization, local file writes, and database finalization. Readback runs after timing. [Pass timer](../../bench/archival/drain_measure.py) · [Per-pass measurements](../drain-study.json.gz) · [PostgreSQL run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45955942205)

The fixture logged traces in reverse archival order, with four traces sharing each timestamp. Every pass selected and successfully archived exactly the expected IDs in timestamp and trace-ID order, including ties split between passes. Across all seven queues, the benchmark verified **644 archive files** and **1,288 cleared database span payloads**. MLflow’s `get_trace` read back every root and child span, and each matched its original contents. [Fixture and readback checks](../../bench/archival/drain_fixture.py)

To repeat the run, [install the driver dependencies](#reproduce-these-studies) and run this command from the repository root.

```sh
.venv/bin/python -m bench.archival.drain_study --rounds 7 --traces 92 --output drain-study.json.gz
```

To redraw the chart from your own report, run `python3 results/finder/plot_drain.py --input drain-study.json.gz --output drain-pass-times.png` with Matplotlib installed.

### Where a three-trace pass spends its time

**Database finalization took 9.99 ms per full pass and loading the spans took 6.35 ms.** Together they accounted for **86.0% of the time outside candidate selection**. Writing the three local archive files took 1.67 ms, and serializing their contents took 0.54 ms.

The original full-pass median was **22.14 ms**. For this comparison, one PostgreSQL 16.16 runner measured the workload twice. The control used the original timers (**22.12 ms** median). The second run added four timers inside each pass (**22.23 ms** median). Each run drained seven fresh queues of 92 traces. The table gives mean times across the 210 full passes with phase timing enabled. Shares use total elapsed time across those passes. [Control measurements](../drain-phase-control.json.gz) · [Per-pass phase timings and call counts](../drain-phase-study.json.gz) · [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45958568812)

| Phase | Mean ms per three-trace pass | Share of elapsed time |
| --- | ---: | ---: |
| Select candidates | 3.13 | 14.1% |
| Load span rows and trace metadata, then check eligibility | 6.35 | 28.7% |
| Decode stored spans and serialize to protobuf | 0.54 | 2.4% |
| Stage the protobuf and write the local archive file | 1.67 | 7.6% |
| Recheck the trace, clear database span contents, update tags, and commit | 9.99 | 45.1% |
| Other work, including session handling outside the timers and repository setup | 0.46 | 2.1% |
| **Complete pass** | **22.15** | **100%** |

Each archived trace called all four timed operations once, in order. The seven empty passes called none. The intervals and residual account for each complete pass before rounding. All 224 profiled passes returned the same ordered IDs as the control, including ties across batch boundaries. After timing, MLflow read back all 1,288 spans from 644 archive files and matched them to the inputs. [Timing code](../../bench/archival/drain_measure.py) · [MLflow archival path](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/tracking/sqlalchemy_store.py#L7232-L7481)

To repeat the breakdown, use the same setup as the drain benchmark and enable phase timing.

```sh
.venv/bin/python -m bench.archival.drain_study --rounds 7 --traces 92 --profile-phases --output drain-phase-study.json.gz
```

### Inside database finalization

Of the **9.48 ms** MLflow spent finalizing a three-trace pass, **2.38 ms** went to executing SQL statements and **0.35 ms** to committing transactions. The largest part, **6.75 ms (71.2%)**, elapsed inside finalization but outside the measured driver calls.

| Work inside finalization | Calls per full pass | Mean ms per full pass | Share of finalization |
| --- | ---: | ---: | ---: |
| Read and lock trace headers, read tags, check for span content, and look up the archive-location tag | 12 | 1.290 | 13.61% |
| Clear span content, update the span-location tag, insert the archive-location tag, and delete any failure tag | 12 | 1.090 | 11.50% |
| Commit | 3 | 0.348 | 3.67% |
| Reset connections on return to the pool | 3 | 0.004 | 0.04% |
| Time outside these driver calls | — | 6.751 | 71.19% |
| **Total finalization** | | **9.483** | **100%** |

The timers surround actual psycopg2 cursor executions, commits, and pool-reset calls. A reset calls `rollback` after a successful commit. The next experiment measures how much of the remaining time goes to fetching rows, building objects, and managing sessions. [Timer implementation](../../bench/archival/finalize_probe.py) · [Individual operation times and counts](../drain-finalization.json.gz)

Each run recreated seven 92-trace queues on PostgreSQL 16.16 with local file storage. The table covers the 210 full passes. Finalization averaged **9.84 ms** in the phase-only control on the same runner and **9.99 ms** in the earlier study. All 224 passes matched the control’s ordered trace IDs. The seven empty passes issued no finalization calls. After timing, MLflow read back all **1,288 spans from 644 archive files** and matched them to the original inputs. [Control timings](../drain-finalization-control.json.gz) · [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45972390735)

To reproduce the comparison, run the phase-timing command above, then repeat with driver-call timing enabled.

```sh
.venv/bin/python -m bench.archival.drain_study --rounds 7 --traces 92 --profile-finalization --output drain-finalization.json.gz
```

### Fetching rows, building objects, and managing sessions

Across 210 three-trace passes, **SQLAlchemy session handling took 2.71 ms per pass**. Fetching results and constructing Python rows and mapped objects together took **0.21 ms**. The largest share, **4.31 ms**, remained outside the timed methods.

| Work after excluding driver executions, commits, and resets | Timed calls per full pass | Mean ms per full pass | Share of time outside those driver calls |
| --- | ---: | ---: | ---: |
| Fetch rows from the cursor and release it | 12 | 0.030 | 0.4% |
| Wrap rows, load or allocate mapped objects, and construct trace tags | 39 | 0.176 | 2.4% |
| Open and close sessions, begin transactions, acquire connections, merge tags, flush changes, and commit | 66 | 2.712 | 37.5% |
| Other finalization work | — | 4.309 | 59.6% |
| **Total outside the measured driver calls** | | **7.227** | **100%** |

The fetch timer starts when SQLAlchemy asks the buffered psycopg2 cursor for rows. Object timing covers the Python work that turns those rows into SQLAlchemy rows and model instances, plus explicit trace-tag construction. A session commit can trigger a flush, which can execute SQL. Driver calls keep their own time, and each remaining interval goes to the innermost timed method. The call counts include nested methods. The unassigned time includes work such as constructing queries outside those methods and timer bookkeeping. [SQLAlchemy timers](../../bench/archival/orm_probe.py) · [Timing calculation](../../bench/archival/finalize_probe.py)

On the same PostgreSQL 16.16 runner, the driver-only control averaged **7.09 ms** outside driver calls, compared with **7.23 ms** with the additional timers and **6.75 ms** in the earlier study. Median complete passes took **22.20 ms** in the control and **22.53 ms** with the additional timers. Both runs returned the same ordered IDs across all 224 passes. Each verified all **1,288 spans from 644 archives** against the inputs after clearing the database payloads. All seven empty passes recorded zero finalization calls. [Profiled passes](../drain-orm.json.gz) · [Same-runner control](../drain-orm-control.json.gz) · [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45994588581)

To reproduce the table, run the driver-only command above for the control, then enable the SQLAlchemy timers.

```sh
.venv/bin/python -m bench.archival.drain_study --rounds 7 --traces 92 --profile-orm --output drain-orm.json.gz
```

### Building, compiling, and dispatching queries

**Building queries took 1.20 ms per three-trace pass. Generating SQL took 0.028 ms.** SQLAlchemy found a compiled statement on 4,998 of 5,040 lookups across the 210 full passes. Each queue’s first pass issued six compilations. SQL generation accounted for 0.85 ms of previously unassigned time on those first passes and zero on every later pass.

| Work inside the previously unassigned time | Mean ms per full pass | Share |
| --- | ---: | ---: |
| Build queries, predicates, loader options, and statement objects | 1.204 | 27.1% |
| Build cache keys, look up compiled statements, and store new entries | 0.855 | 19.3% |
| Compile statements into SQL | 0.028 | 0.6% |
| Dispatch statements through SQLAlchemy | 0.829 | 18.7% |
| Outside all timed methods | 1.523 | 34.3% |
| **Total** | **4.440** | **100%** |

Dispatch covers processing execution options, selecting a database connection or engine, and calling `Connection.execute` through cursor-result setup. Driver calls, fetches, row and model construction, and session handling keep their own time. Each remaining interval counts once, even when a cache miss invokes the compiler inside a dispatch call. [Query timers](../../bench/archival/query_probe.py) · [Timing calculation](../../bench/archival/finalize_probe.py)

The earlier study left **4.31 ms** unassigned. A new PostgreSQL 16.16 run measured **4.22 ms** with the previous timers and **4.44 ms** with query timing enabled on the same runner. The four measured query operations accounted for **2.92 ms (65.7%)** of that 4.44 ms. Median complete passes took **22.40 ms** in the control and **23.39 ms** with query timing. [Per-pass measurements and cache counts](../drain-queries.json.gz) · [Same-runner control](../drain-queries-control.json.gz)

Both runs matched the expected trace IDs on all 224 passes, including timestamp ties split across batches. In each run, MLflow read back all 1,288 root and child spans from 644 archives after clearing the database payloads. Every span matched its input. All seven empty passes recorded zero finalization queries. [PostgreSQL benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46056302730)

To reproduce the comparison, run the control and then enable query timing.

```sh
.venv/bin/python -m bench.archival.drain_study --rounds 7 --traces 92 --profile-orm --output drain-orm.json.gz
```

```sh
.venv/bin/python -m bench.archival.drain_study --rounds 7 --traces 92 --profile-queries --output drain-queries.json.gz
```

### Eligibility checks and result processing

**SQLAlchemy result processing accounted for two-thirds of the remaining finalization time.** Across 210 three-trace passes on PostgreSQL 16.16, it took **1.012 ms** per pass. MLflow’s eligibility rechecks took **0.113 ms**. Together they accounted for **74.1%** of the remainder.

| Work inside the query-timing remainder | Timed calls per full pass | Mean ms per full pass | Share of remainder |
| --- | ---: | ---: | ---: |
| MLflow eligibility rechecks | 6 | 0.113 | 7.5% |
| SQLAlchemy result processing | 42 | 1.012 | 66.6% |
| Outside all timed methods | — | 0.394 | 25.9% |
| **Total** | | **1.520** | **100%** |

For each archived trace, eligibility timing starts when MLflow’s locked header query returns. MLflow checks that the header exists, the payload generation is unchanged, spans are database-backed, the trace has no archival failure tag, and its status permits archival. It then checks for nonempty span content. SQLAlchemy result timing covers setting up SELECT and bulk UPDATE/DELETE results, applying scalar and uniqueness filters, and consuming single rows, including the work that triggers the related tag query. Nested query, driver, fetch, object, and session calls keep their own time. [MLflow finalizer](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/tracking/sqlalchemy_store.py#L7423-L7480) · [Timers](../../bench/archival/result_probe.py)

The earlier study left **1.523 ms** unassigned. We repeated the workload twice on one runner. The query-only control measured a remainder of **1.487 ms**. With the additional timers, the same remainder was **1.520 ms** before the breakdown above. Median complete passes took **22.44 ms** in the control and **22.52 ms** with the new timers. [Control measurements](../drain-results-control.json.gz) · [Per-pass breakdown](../drain-results.json.gz)

Each run matched the expected timestamp and trace-ID order on all **224 passes**, including ties across batches. After the database span payloads were cleared, MLflow read back **1,288 spans from 644 archives** in each run. Every root and child span matched its input. The seven empty passes recorded zero calls to either set of timers. [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46103725854)

To reproduce the comparison, run the query-only control and then enable result timing.

```sh
.venv/bin/python -m bench.archival.drain_study --rounds 7 --traces 92 --profile-queries --output drain-queries.json.gz
```

```sh
.venv/bin/python -m bench.archival.drain_study --rounds 7 --traces 92 --profile-results --output drain-results.json.gz
```

### Result setup, filtering, and timer overhead

**Consuming rows took 0.705 ms per three-trace pass, 57.3% of SQLAlchemy result processing.** The earlier run measured 1.012 ms for all result processing. The new control measured 1.234 ms. Giving the same 42 calls more specific labels, using the same clocks, yielded 1.231 ms across 210 full passes.

| SQLAlchemy result operation | Calls per full pass | Mean ms per full pass | Share of result time |
| --- | ---: | ---: | ---: |
| Set up SELECT results and adapt bulk UPDATE/DELETE results | 18 | 0.510 | 41.4% |
| Configure scalar and uniqueness filters | 15 | 0.016 | 1.3% |
| Consume single rows, including uniqueness checks and eager tag loading | 9 | 0.705 | 57.3% |

The filtering timer covers calls to `scalars()` and `unique()`. Applying those filters as rows are read counts toward consumption. The timings exclude nested work already assigned to other operations. Each pass reconciles to its result-processing total before rounding. [Result timers](../../bench/archival/result_probe.py) · [Per-pass breakdown](../result-timing/detail.json.gz)

| Timing mode | Mean result processing (ms) | Mean time outside the prior timers (ms) | Median complete pass (ms) |
| --- | ---: | ---: | ---: |
| Original result timer | 1.234 | 0.500 | 30.34 |
| Three result categories, same clocks | 1.231 | 0.506 | 30.35 |
| Three categories plus timers around existing wrappers | 1.226 | 0.595 | 30.90 |

**Timer entry and exit accounted for 0.101 ms (17.0%) of the 0.595 ms remainder in the run that measured them.** The outer timers capture wrapper entry, forwarding, and recording the original timer’s event. Nested intervals count once. The remaining **0.494 ms** includes other work and the outer timers’ own event recording wherever it falls outside all timed intervals. Enabling the outer timers increased the mean remainder by **0.089 ms** compared with the three-category run. The bookkeeping share of the earlier **0.394 ms** remains uncertain because observing it changed the timing. [Bookkeeping timer](../../bench/archival/timer_overhead.py) · [Control](../result-timing/control.json.gz) · [Overhead measurements](../result-timing/overhead.json.gz)

All three modes ran on the same PostgreSQL 16.16 runner. Each round recreated the same 92-trace queue for each mode. The first six rounds covered all six execution orders, and the seventh repeated the first order. Each mode matched the expected IDs on all **224 passes**, including ties across batches, and read back all **1,288 spans from 644 archives** after the database payloads were cleared. Every span matched its input. [Comparison runner](../../bench/archival/result_timing_study.py) · [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46114148244)

This command runs all three modes and saves their per-pass reports.

```sh
.venv/bin/python -m bench.archival.result_timing_study --rounds 7 --traces 92 --output-dir result-timing
```

### Row iteration, uniqueness checks, and eager tag loading

**Loading the locked traces’ tags accounted for 78.4% of row-consumption time.** Across 210 three-trace passes on PostgreSQL 16.16, SQLAlchemy spent 0.599 ms per pass on that work after excluding time already assigned to SQL execution, fetching, and other measured operations.

| Work inside row consumption | Calls per full pass | Mean ms per full pass | Share |
| --- | ---: | ---: | ---: |
| Advance the single-row iterator | 12 | 0.071 | 9.3% |
| Check uniqueness in the single-row consumer | 3 | 0.012 | 1.5% |
| Eagerly load and attach trace tags | 3 | 0.599 | 78.4% |
| Other row-consumer work and timer bookkeeping | — | 0.082 | 10.7% |
| **Total row consumption** | | **0.764** | **100%** |

On each full pass, six iterator advances returned a row and six reached the end of a result. The uniqueness check prepared the first row’s identity and looked for a second row. Across all 630 checks, zero additional rows required an equality comparison. The time spent advancing the iterator during that check appears in the iteration row. [SQLAlchemy’s single-row consumer](https://github.com/sqlalchemy/sqlalchemy/blob/ce50c07cc877d5e78ad058da300bc9a22a7e13ed/lib/sqlalchemy/engine/result.py#L788-L871) · [Timing code](../../bench/archival/consumption_probe.py)

MLflow requests the trace’s tags when it loads the locked header. Each tag load issued exactly one SELECT. The three loads together took **1.784 ms** end to end, including **0.281 ms** executing those SELECTs in the driver. The 0.599 ms in the table is the portion charged to row consumption. It includes iterating the separate tag result and attaching the tags to the header. [MLflow finalizer](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/tracking/sqlalchemy_store.py#L7423-L7480) · [Per-pass measurements](../row-consumption/detail.json.gz)

The earlier study measured **0.705 ms** for row consumption. On this runner the control measured **0.737 ms** and the detailed timers measured **0.764 ms**, a difference of **0.027 ms** per full pass. Median complete passes took **28.67 ms** and **28.95 ms**, respectively. The two modes alternated which ran first across seven fresh queues each. Both matched the expected timestamp and trace-ID order on all **224 passes**, including ties across batches. In each mode, MLflow read back all **1,288 spans from 644 archives** after the database payloads were cleared. Every span matched its input. [Same-runner control](../row-consumption/control.json.gz) · [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46116568768)

Run the matched comparison and save both reports with this command.

```sh
.venv/bin/python -m bench.archival.result_timing_study --study consumption --rounds 7 --traces 92 --output-dir row-consumption
```

### Preparing tag queries, grouping rows, and attaching collections

**Preparing the three tag queries took 0.283 ms per full pass.** That was 57.0% of the time charged to eager tag loading and more than twice the time spent grouping six returned tag rows and attaching them to three trace headers. The table gives means across 210 three-trace passes on PostgreSQL 16.16.

| Work inside eager tag loading | Mean ms per full pass | Share of exclusive loader time |
| --- | ---: | ---: |
| Prepare the tag SELECT and its parent keys | 0.283 | 57.0% |
| Group returned tag rows by trace ID | 0.091 | 18.3% |
| Attach each tag collection to its trace header | 0.041 | 8.2% |
| Other loader work and timer bookkeeping | 0.082 | 16.6% |
| **Total** | **0.497** | **100%** |

Each query loaded two tags for one header. Preparation ends before `Session.execute`. Grouping starts after execution returns and SQLAlchemy configures the result’s uniqueness filter. Attachment looks up the group for each header and sets its loaded collection. The table excludes work already charged to SQL execution, fetching, and other earlier timers. Including that nested work, the three tag loads took **1.490 ms** end to end. [SQLAlchemy loader](https://github.com/sqlalchemy/sqlalchemy/blob/ce50c07cc877d5e78ad058da300bc9a22a7e13ed/lib/sqlalchemy/orm/strategies.py#L3165-L3434) · [Timers](../../bench/archival/tag_load_probe.py) · [Per-pass breakdown](../tag-load/detail.json.gz)

The earlier study measured **0.599 ms** of exclusive loader time. We repeated the workload in two modes on one runner. The control measured **0.478 ms** and the detailed timers measured **0.497 ms**. Median complete passes took **23.10 ms** and **22.97 ms**, respectively. The modes alternated which ran first across seven matched pairs of 92-trace queues. [Control measurements](../tag-load/control.json.gz) · [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46117667862)

Both modes matched the expected timestamp and trace-ID order on all **224 passes**, including ties across batches. Each read back all **1,288 spans from 644 archives** after the database payloads were cleared. Every span matched its input. A separate test loaded three headers in one tag query and verified the correct collection for headers with two tags, one tag, and no tags. [Ordering, grouping, and readback tests](../../tests/archival/test_tag_load.py)

```sh
.venv/bin/python -m bench.archival.result_timing_study --study tag-load --rounds 7 --traces 92 --output-dir tag-load
```

### Inside tag query preparation

**Constructing the three SELECTs took 0.242 ms per full pass, or 84.0% of tag query preparation.** The earlier study measured 0.283 ms for preparation. Across 210 three-trace passes per mode on PostgreSQL 16.16, the matched control averaged 0.2866 ms and the detailed run averaged 0.2882 ms. The difference was 0.0016 ms, with round-by-round differences ranging from −0.0158 to +0.0147 ms. [Control measurements](../tag-prep/control.json.gz) · [Per-pass breakdown](../tag-prep/detail.json.gz)

| Work before the tag query executes | Mean ms per three-trace pass | Share of preparation |
| --- | ---: | ---: |
| Construct the SELECT, its columns, and its `FROM` and `IN` clauses | 0.242 | 84.0% |
| Resolve the relationship path and apply loader and compile options | 0.025 | 8.7% |
| Collect parent identities and build each batch of keys | 0.008 | 2.9% |
| Other preparation and timer bookkeeping | 0.013 | 4.4% |
| **Total preparation** | **0.288** | **100%** |

Each full pass loaded tags for three locked trace headers in three separate queries. Each query received a batch of one trace ID. The SELECT timer covers building the Python statement. The loader-options timer covers configuring that statement for the trace’s tags. Nested calls already measured elsewhere, including `Select.options()`, retain their original attribution. SQL compilation and database execution occur after preparation. [SQLAlchemy loader](https://github.com/sqlalchemy/sqlalchemy/blob/ce50c07cc877d5e78ad058da300bc9a22a7e13ed/lib/sqlalchemy/orm/strategies.py#L3165-L3412) · [Timing code](../../bench/archival/tag_load_probe.py)

The modes alternated which ran first across seven matched pairs of 92-trace queues. Median full-pass time was 22.38 ms in the control and 22.43 ms with the detailed timers. Both modes matched the expected timestamp and trace-ID order on all 224 passes, including ties across batches. Each read back all 1,288 spans from 644 archives after the database payloads were cleared. Every span matched its input. [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46123909403)

A separate test loads five headers in batches of two, two, and one. SQLAlchemy constructs the SELECT once and applies its loader options once across all three batches. The original and instrumented loaders issue identical SQL with identical parameters and return the same filtered tags, including an empty collection. [Regression tests](../../tests/archival/test_tag_prep.py)

```sh
.venv/bin/python -m bench.archival.result_timing_study --study tag-prep --rounds 7 --traces 92 --output-dir tag-prep
```

### Inside tag SELECT construction

**Column and bundle setup took 0.1110 ms per three-trace pass. Building the `IN` predicate took another 0.0941 ms.** Together they accounted for 83.9% of the time SQLAlchemy spent constructing the three tag queries. The table gives means across 210 full passes on PostgreSQL 16.16. [Per-pass breakdown](../tag-select/detail.json.gz)

| Work inside SELECT construction | Mean ms per three-trace pass | Share |
| --- | ---: | ---: |
| Prepare the key column, its bundle, and the tag entity’s SQL expression | 0.1110 | 45.4% |
| Create the SELECT and set its FROM clause | 0.0375 | 15.3% |
| Build and apply the `IN` predicate | 0.0941 | 38.5% |
| Time outside the three scopes, including timer bookkeeping | 0.0019 | 0.8% |
| **Total SELECT construction** | **0.2445** | **100%** |

SQLAlchemy wraps the trace ID column in a bundle so it can match returned tags to their trace header. It builds a SELECT from that bundle and the tag entity, sets `FROM trace_tags`, then constructs the `IN` filter with a placeholder for the trace IDs. Supplying the IDs, compiling SQL, and executing the query happen later. A separate test checked each timing boundary against the corresponding SQLAlchemy method and verified identical SQL, parameters, and tag values with the timers enabled. [SQLAlchemy loader](https://github.com/sqlalchemy/sqlalchemy/blob/ce50c07cc877d5e78ad058da300bc9a22a7e13ed/lib/sqlalchemy/orm/strategies.py#L3223-L3270) · [Timing code](../../bench/archival/tag_load_probe.py) · [Regression tests](../../tests/archival/test_tag_select.py)

The earlier study measured **0.2422 ms** for SELECT construction. In this comparison, the control averaged **0.2542 ms** and the detailed run **0.2445 ms**. The modes alternated which ran first across seven matched pairs of 92-trace queues. The difference in round means (detailed minus control) ranged from −0.0389 to +0.0100 ms. Median complete passes took 25.09 ms in the control and 24.53 ms with the new timers. [Earlier measurements](../tag-prep/detail.json.gz) · [Matched control](../tag-select/control.json.gz)

Both modes selected the expected trace IDs in timestamp and trace-ID order on all **224 passes**, including ties across batch boundaries. After the database span payloads were cleared, each mode read back **1,288 spans from 644 archives**. Every root and child span matched its input. [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46125564455)

```sh
.venv/bin/python -m bench.archival.result_timing_study --study tag-select --rounds 7 --traces 92 --output-dir tag-select
```

## Three-key finalizer

**Keep stock finalization as the default.** With 50 extra tags per trace, the three-key filter returned 98.1% fewer rows from the finalizer’s tag-collection queries and lowered median paired pass time by 1.3% and 2.0% on two PostgreSQL 16.16 runners. With default tags, it increased paired pass time by 7.9% and 1.8%. The default-tag slowdown occurred in six of seven rounds on each runner. The tag-heavy improvement occurred in five of seven. [Runner 1 measurements](../three-key/runner-1.json.gz) · [Runner 2 measurements](../three-key/runner-2.json.gz)

| Extra user tags per trace | Runner | Stock median (ms) | Three-key median (ms) | Median paired change (ms) |
| --- | ---: | ---: | ---: | ---: |
| 0 | 1 | 28.05 | 29.70 | +2.20 |
| 0 | 2 | 22.01 | 22.49 | +0.42 |
| 50 | 1 | 31.25 | 30.28 | −0.39 |
| 50 | 2 | 24.58 | 23.97 | −0.50 |

Each stock or three-key median uses 210 full three-trace passes. For the paired change, we first subtracted the stock median from the three-key median within each round, then took the median of those seven differences. Negative values mean the three-key finalizer was faster.

| Extra user tags per trace | Finalizer tag rows, stock → three-key | SQL statements per full pass, stock → three-key |
| --- | ---: | ---: |
| 0 | 6 → 3 | 41 → 41 |
| 50 | 156 → 3 | 41 → 41 |

The counts were identical on both runners. Of the 41 driver cursor executions per full pass, 24 occurred during finalization, including three tag-collection SELECTs and three individual tag lookups. The row counts cover the rows returned by those three collection SELECTs. Commit and rollback are separate driver calls.

MLflow locks each trace header and loads its tags before it clears the database span payloads. The candidate changes one query in MLflow 3.18.0. It limits that tag read to the span location, archive location, and archival failure keys. The first and third keys determine tag-based eligibility. Loading an existing archive location also lets SQLAlchemy reuse that tag when MLflow writes the new location. The earlier span-loading phase still reads the full tag collection. [Stock finalizer](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/tracking/sqlalchemy_store.py#L7423-L7480) · [Three-key candidate](../../bench/archival/three_key_finalizer.py)

Each runner used seven matched rounds. Every round drained a fresh 92-trace queue for each combination of finalizer and tag count. The default queue started with MLflow’s artifact-location and span-location tags. The heavier queue added 50 user tags with trace-specific values. Stock and candidate alternated which ran first. Timings cover complete archival passes with SQL listeners and detailed timers disabled. Four additional queues on each runner supplied the SQL counts. [Benchmark code](../../bench/archival/three_key_study.py) · [SQL counters](../../bench/archival/three_key_counts.py)

Across both runners, all **1,792 timed passes** selected and archived the expected trace IDs in timestamp and trace-ID order, including ties across batches. After verifying that the database payloads were cleared, MLflow read back **10,304 spans from 5,152 archives**. Every span matched its input. Every trace had the expected final tag keys and values, including all 50 user tags on the heavier queues. [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46185755027)

In a separate concurrency test, a writer committed a replacement child span and added a user tag after upload but before finalization. Both versions rejected the stale archive, removed its file, and retained both span payloads in PostgreSQL. On retry, MLflow archived the updated child and preserved both user tags. Tests also covered an existing archive location, an empty-valued failure tag, an in-progress trace, and a legacy trace without a span-location tag. [Concurrent-write and eligibility tests](../../tests/archival/test_three_key_finalizer.py)

```sh
.venv/bin/python -m bench.archival.three_key_study --rounds 7 --traces 92 --output three-key-study.json.gz
```

```sh
.venv/bin/python -m unittest -v tests.archival.test_three_key_finalizer tests.archival.test_three_key_counts tests.archival.test_three_key_study
```

### Crossover by tag count

**50 extra tags per trace was the first tested count at which the three-key finalizer was faster on both runners.** Its median paired saving per full pass was **1.17 ms (5.1%)** on runner 1 and **0.55 ms (2.4%)** on runner 2. It won five of seven rounds on each. At 5 and 25 tags the runners favored different finalizers, and at 10 tags stock won all seven rounds on both. These measurements leave the exact crossover unresolved. [Runner 1 measurements](../three-key-crossover/runner-1.json.gz) · [Runner 2 measurements](../three-key-crossover/runner-2.json.gz)

| Extra tags per trace | Runner 1 stock / three-key (ms) | Runner 1 paired change (ms) | Runner 2 stock / three-key (ms) | Runner 2 paired change (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 20.86 / 21.37 | +0.80 | 21.12 / 22.77 | +1.74 |
| 5 | 20.09 / 21.68 | +1.44 | 21.81 / 21.74 | −0.34 |
| 10 | 19.80 / 21.97 | +1.93 | 21.58 / 22.58 | +0.85 |
| 25 | 21.40 / 22.03 | +0.31 | 22.26 / 22.36 | −0.09 |
| 50 | 22.86 / 21.83 | −1.17 | 23.44 / 23.10 | −0.55 |

The stock and three-key columns give medians across 210 full passes per finalizer. To get the paired change, we subtracted stock’s median from the three-key median within each round, then took the median of those seven differences. Points left of zero favor the three-key finalizer.

![Paired round times at five tag counts. Both runners favor stock at 0 and 10 tags and the three-key finalizer at 50. The medians fall on opposite sides of zero at 5 and 25 tags.](three-key-crossover.png)

Each of the seven rounds paired fresh 92-trace queues at all five tag counts on each PostgreSQL 16.16 runner. We rotated the tag counts through the schedule and reversed each round’s execution order on the second runner. Separate diagnostic queues recorded **41 SQL statements per full pass** for both finalizers at every tag count. Stock’s three tag-collection queries returned 6, 21, 36, 81, and 156 rows per full pass as the tag count rose. The three-key queries returned 3 throughout.

Across both runners, all **4,480 timed passes** selected and archived the expected trace IDs in timestamp and trace-ID order, including ties across batches, partial batches, and empty queues. MLflow restored **25,760 spans from 12,880 archives** after clearing their database payloads. Every span and all **231,840 user-tag values** matched their inputs. [Benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46209326276)

To reproduce the two schedules on separate runners, use offsets 0 and 1.

```sh
.venv/bin/python -m bench.archival.three_key_study --study crossover --schedule-offset 0 --rounds 7 --traces 92 --output runner-1.json.gz
```

```sh
.venv/bin/python -m bench.archival.three_key_study --study crossover --schedule-offset 1 --rounds 7 --traces 92 --output runner-2.json.gz
```

To redraw the chart with Matplotlib installed, run `python results/finder/plot_crossover.py --reports runner-1.json.gz runner-2.json.gz`.

## Writing both archival tags in one statement

**Writing both tags together removed six SQL statements per three-trace pass and reduced complete pass time on all four PostgreSQL 16.16 runners.** The median paired reduction was **4.7–11.5%** with default tags and **6.6–8.7%** with 50 additional user tags per trace. The patch kept stock tag reads in both workloads. [All per-pass reports](../tag-upsert/) · [Patch for MLflow](../../upstream/trace-archive-tag-upsert.patch)

| Run / runner | Default tags, stock → upsert (ms) | Paired change | 50 extra tags, stock → upsert (ms) | Paired change |
| --- | ---: | ---: | ---: | ---: |
| 1 / 1 | 21.26 → 19.68 | −6.4% | 23.52 → 21.39 | −7.0% |
| 1 / 2 | 22.62 → 21.00 | −4.7% | 25.78 → 23.27 | −7.9% |
| 2 / 1 | 20.71 → 19.99 | −5.2% | 23.67 → 21.88 | −8.7% |
| 2 / 2 | 21.12 → 18.81 | −11.5% | 23.58 → 22.07 | −6.6% |

Each timing is the median of 210 full passes. The percentage is the median of seven within-round percentage changes, pairing fresh 92-trace queues on the same runner. The patch was faster in 23 of 28 paired rounds with default tags and 24 of 28 with extra tags. SQL counting used separate queues. The first workflow’s PostgreSQL jobs completed while the MySQL service failed to initialize MLflow’s schema. We corrected the service and repeated the workflow. Both sets of timings are included. [First run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46210936354) · [Repeat](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46211135725)

Every full pass issued **41 → 35 SQL statements**, including **24 → 18 in finalization**. Stock issued three individual tag lookups, three updates, and three inserts. The patch issued three two-row upserts instead, one per locked trace. Both versions read the same 6 tag rows on the default workload and 156 on the tag-heavy workload in the finalizer’s collection SELECTs. Across 3,584 timed passes, every selected trace matched the expected order. MLflow restored **20,608 spans from 10,304 archives**, and every user tag matched its input.

When a trace is ready to archive, MLflow clears its database span payloads and writes two tags in the same transaction. One marks the spans as archived and the other records the archive URI. Stock MLflow calls `session.merge()` for each tag. The patch passes the two rows to MLflow’s existing `_bulk_upsert` helper, which inserts missing rows and updates existing ones. The benchmark applies the same patch file contributors can apply to an MLflow checkout. [MLflow finalizer](https://github.com/mlflow/mlflow/blob/30224156d73b8ca5ea06993622ae4a815855c9df/mlflow/store/tracking/sqlalchemy_store.py#L7558-L7617) · [MLflow upsert helper](https://github.com/mlflow/mlflow/blob/30224156d73b8ca5ea06993622ae4a815855c9df/mlflow/store/tracking/sqlalchemy_store_upsert_utils.py)

The rollback test forced PostgreSQL to reject the archive URI after span clearing. Both finalizers rolled back the span and tag changes, removed the staged artifact, and archived both original spans on retry. A separate test committed a span update after upload. Both finalizers rejected the stale generation and read back the updated child span and user tag on retry. [Rollback test](../../tests/archival/test_tag_upsert_finalizer.py) · [Concurrent writer test](../../tests/archival/test_three_key_finalizer.py)

PostgreSQL and SQLite executed a single two-row `INSERT ... ON CONFLICT DO UPDATE`. MySQL 8.4.13 executed a single `INSERT ... ON DUPLICATE KEY UPDATE`, both when the archive URI already existed and when it was absent. MLflow read the expected spans and tags back in each case. SQL Server uses the helper’s per-row merge fallback and was outside the compatibility run. [MySQL test](../../tests/archival/test_tag_upsert_mysql.py) · [MySQL CI result](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46211135725/job/141184873093)

The patch applied to MLflow 3.18.0 and upstream revision `30224156`. On the patched upstream checkout, the archival test selection below passed 75 tests on PostgreSQL 14.19 and 75 on SQLite. Each suite skipped three workspace-only cases when workspaces were disabled. [Upstream test suite](https://github.com/mlflow/mlflow/blob/30224156d73b8ca5ea06993622ae4a815855c9df/tests/store/tracking/sqlalchemy_store/test_sqlalchemy_store_traces.py)

### Reproduce the tag-write comparison

For the published measurements, use the [pinned MLflow 3.18.0 environment](#reproduce-these-studies) in the benchmark repository. Run the PostgreSQL study and its rollback and concurrency checks. For the second runner, use `--schedule-offset 1` to reverse each round’s execution order.

```sh
.venv/bin/python -m bench.archival.three_key_study --study tag-upsert --rounds 7 --traces 92 --output tag-upsert-study.json.gz
```

```sh
.venv/bin/python -m unittest -v tests.archival.test_tag_upsert_finalizer tests.archival.test_three_key_finalizer tests.archival.test_tag_upsert_study
```

To check the upstream code, choose one of the following revisions. Both examples create a temporary checkout. Run the commands from the benchmark repository in the same shell.

**Original patch.** The [bundled patch](../../upstream/trace-archive-tag-upsert.patch) targets the tracking store at [`30224156`](https://github.com/mlflow/mlflow/commit/30224156d73b8ca5ea06993622ae4a815855c9df). The diff should show one file under `mlflow/store/tracking/`.

```sh
patch="$PWD/upstream/trace-archive-tag-upsert.patch"
src=$(mktemp -d) &&
git -C "$src" init -q &&
git -C "$src" fetch -q --depth=1 https://github.com/mlflow/mlflow.git 30224156d73b8ca5ea06993622ae4a815855c9df &&
git -C "$src" checkout -q --detach FETCH_HEAD &&
git -C "$src" apply --check "$patch" &&
git -C "$src" apply "$patch" &&
git -C "$src" diff --stat
```

**Rebased proposal.** MLflow moved the finalizer to `mlflow/store/tracing/`. The bundled patch will fail there. The [PR #28241 revision](https://github.com/mlflow/mlflow/pull/28241) at `4a010c8e` already includes the change. This compares it with its parent, `35058694`.

```sh
src=$(mktemp -d) &&
git -C "$src" init -q &&
git -C "$src" fetch -q --depth=2 https://github.com/mlflow/mlflow.git 4a010c8e6fbab718d3e82d9bf78dd50f35678342 &&
git -C "$src" checkout -q --detach FETCH_HEAD &&
git -C "$src" diff --stat HEAD~1 HEAD
```

After checking the diff, activate an [MLflow development environment](https://github.com/mlflow/mlflow/blob/30224156d73b8ca5ea06993622ae4a815855c9df/CONTRIBUTING.md#environment-setup-and-python-configuration) with the test dependencies. Run the archival tests in the checkout you just created.

```sh
(cd "$src" && python -m pytest -q tests/store/tracking/sqlalchemy_store/test_sqlalchemy_store_traces.py -k 'archive_traces or finalize_archived_trace')
```

## Reproduce these studies

Run the commands from the repository root. The runner uses a disposable PostgreSQL cluster and initializes the tracking tables with MLflow’s migrations. [PostgreSQL prerequisites](../../README.md#reproduce-the-benchmark)

Install the pinned MLflow release and driver.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-driver.txt
```

Compare the finder, raw SQL and a replay of MLflow’s SQL on all three queues.

```sh
.venv/bin/python -m bench.selection.driver_study --output driver-study.json.gz
```

Verify the two-step selector under concurrent writes.

```sh
.venv/bin/python -m unittest -v tests.selection.test_two_step
```

Reproduce the comparison for all eight experiments.

```sh
.venv/bin/python -m bench.selection.two_step_study --output two-step.json.gz
```

Select only the rare experiment.

```sh
.venv/bin/python -m bench.selection.two_step_study --scope 8 --output two-step-rare.json.gz
```

Test a fresh million-trace queue.

```sh
.venv/bin/python -m bench.selection.two_step_study --rows 1000000 --fresh-only --output two-step-million-fresh.json.gz
```

To compare 1,000 and 1,001 selected experiments on the same database and verify the merged order, run the chunk study.

```sh
.venv/bin/python -m bench.selection.chunk_study --output chunk-study.json.gz
```
