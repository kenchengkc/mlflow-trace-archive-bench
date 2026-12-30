# Disk writes on macOS

**A system-wide sync can stall PostgreSQL span writes on this Mac.** Slow writers queued to grow the same file during 16 of 24 timed `os.sync()` calls and in none of the 24 matching controls. A rerun with a separate storage sampler saw the queue during 12 of 24. macOS makes the same call by itself. We traced `launchd` calling `sync()` about every 30 seconds. [All ingestion studies](README.md)

## PostgreSQL waits and host activity

**One PostgreSQL writer growing the span data file held up as many as three others.** We repeated the [hybrid replay](backlog-680-spans.md#why-the-hybrid-queue-grew-on-macos) on macOS with stock MLflow 3.18.0 and PostgreSQL 14.19. The earlier stall had no wait samples, so its cause remains open.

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

Install the sampling dependency after [setup](README.md#reproduce-the-studies).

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

The first command analyzes the 12 main trials, including confirmed lock queues during sync regardless of burst size. The second analyzes the separate page checks. Replays need macOS, PostgreSQL 14, the [driver setup](README.md#reproduce-the-studies) and `pg_stat_statements`. A forced checkpoint after readback validates logging outside the measurement window.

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
