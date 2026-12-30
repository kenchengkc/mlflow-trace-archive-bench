# Slow cursor closes

**Closing a database cursor stalled when PostgreSQL recorded new query text during a system-wide sync.** When we timed a sync to overlap the close, all ten closes with a new cursor name took 35–103 ms. All seven with a previously recorded name finished in 7–19 µs. Without that deliberate timing, stalls were rare. With utility tracking on, 5 of 86 closes that overlapped a scheduled sync took at least 50 ms. [All ingestion studies](README.md)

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

The last three columns show median paired changes, tracking on minus off. Both settings saturated in the first 15 pairs of run 1. Neither saturated in the remaining nine or in the repeat. We kept all trials and [traced the recovery](backlog-680-spans.md#why-did-both-tracking-settings-recover).

[![Paired changes in span p95, throughput and named cursor close p95. Close p95 increased in 33 pairs. Span p95 moved in both directions.](otlp-utility.png)](otlp-utility.png)

**Stalls were rare.** Among closes overlapping a scheduled sync, 5 of 86 took at least 50 ms with tracking on, compared with 0 of 72 with it off. PostgreSQL was active on `CLOSE` during all five. The only other stall overlapped Python garbage collection while PostgreSQL was idle.

When comparing MLflow builds, keep utility tracking fixed and measure client latency separately. Both runs verified all **599,040 spans** across 81,600 requests. Each of the 9,216 traces matched 8,576 tokens and 0.5234375 in model cost.

```sh
python3 -m results.ingestion.compare_otlp_utility \
  results/otlp-sync/otlp-utility.json.gz results/otlp-sync/otlp-utility-repeat.json.gz \
  --output utility-680.csv --closes utility-closes.csv
```

[72 trials](../otlp-sync/utility-680.csv) · [Closes ≥10 ms](../otlp-sync/utility-closes.csv) · [Run the study and compare timings](../otlp-sync/README.md#compare-utility-tracking-during-ingestion)
