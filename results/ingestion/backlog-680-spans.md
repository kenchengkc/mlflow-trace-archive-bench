# Backlog at 680 spans/s

**Many short waits caused most of the delay.** We traced the batch containing the 95th-percentile (p95) span in 12 pairs of trials. It waited behind three to eight earlier requests on the same client. Of those 89 requests, 82 blocked the client for at most 100 ms each. Together they accounted for 67% of the wait. With added CPU load on the same Mac, all 12 trials fell behind, compared with one of 12 without it.

All of these runs replay [hybrid batches](batching.md#hybrid-batching-at-the-deadline) through stock MLflow 3.18.0 and PostgreSQL 14.19 on macOS. The sync trials come from the [disk write study](macos-disk-writes.md#separate-storage-sampling-from-wait-polling). [All ingestion studies](README.md)

## Why the hybrid queue grew on macOS

**A short slowdown can explain the reversal.** In the [earlier macOS repeat](batching.md#otlp-saturation-under-repeated-bursts), each client waited for one HTTP acknowledgment before sending again. Round three sent the same batches at both rates. At 560 spans/s, encoding through acknowledgment averaged 121.9 ms per request against a 52.0 ms budget. At 680 it took 39.4 ms against 42.8 ms. Waiting for the previous response accounted for over 99.5% of queue time in both trials. Faster responses let the clients keep up at the higher arrival rate.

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
- **Sync trial 11.** Client 1’s first batch in the queue was ready 1.092 seconds before the scheduled burst. Request 212 waited **451.9 ms** behind requests 206–211. Request 207 alone contributed 201.1 ms, including [126.7 ms closing database cursors](cursor-closes.md#what-delayed-cursor-closes).

Other server time was the largest component in 18 of 24 trials. It includes driver work and waits that sampling missed. Garbage collection overlap alone cannot establish how much delay it caused.

All 24 backlogs match the [p95 measurements](../otlp-sync/p95-680.csv). Six fresh verification runs reproduced all 49,920 spans and 768 trace totals. The chart uses the original timings.

```sh
python3 -m results.ingestion.compare_otlp_backlog results/otlp-sync/macos-separate-storage.json.gz --output blockers-680.csv
```

[All 89 blocking requests](../otlp-sync/blockers-680.csv) · [How we separated waits and garbage collection](../otlp-sync/README.md#trace-the-blocking-requests) · [Analysis](compare_otlp_backlog.py)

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

The threshold requires [saturation](batching.md#measure-sustained-overload) in at least two schedules at that worker count and every higher count tested. The last three columns show medians for **tracking on / off**. Queue growth counts additional spans waiting to send. `ClientWrite` is the share of polls where PostgreSQL was waiting to send results.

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
