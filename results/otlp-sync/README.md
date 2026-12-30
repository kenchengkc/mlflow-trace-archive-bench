# Identifying the periodic sync scheduler

The [ingestion study](../ingestion/macos-disk-writes.md#who-schedules-the-30-second-writeback) compares writes on two filesystems with PostgreSQL extension locks. The experiment ran on macOS 26.4, build 25E246. PID 1 was `/sbin/launchd` from `libxpc_executables-3102.100.102~70`.

## Inspect the installed timer

Apple’s [published launchd code](https://github.com/apple-oss-distributions/launchd/blob/main/src/launchd.c#L277-L285) calls `sync()` with a [30-second default](https://github.com/apple-oss-distributions/launchd/blob/main/src/launchd.c#L109). The installed version uses a dispatch timer. These commands inspect the arm64e executable with Apple’s command line tools.

```sh
ps -p 1 -o pid=,comm=
launchctl version
xcrun dwarfdump --uuid /sbin/launchd
xcrun otool -arch arm64e -s __DATA __data /sbin/launchd | grep 100081d98
xcrun otool -arch arm64e -tvV /sbin/launchd | grep -E '^00000001000(0f7|4f3|177fc)'
```

These addresses apply only to arm64e UUID `90634754-C242-386F-A21C-CDEED18A012E`.

| Address | Observation |
| --- | --- |
| `0x10004f3c8` | The configuration code associates `SyncInterval` with the value at `0x100081da4`. Its initial value is `0x1e` (30). |
| `0x1000177fc` | Startup calls the timer setup at `0x10000f708`. |
| `0x10000f73c` | The timer setup converts that interval from seconds to nanoseconds and passes it to `dispatch_source_set_timer`. |
| `0x10000f764` | The registered handler at `0x10000f7cc` calls `sync()`. |

The [matching kernel source](https://github.com/apple-oss-distributions/xnu/blob/xnu-12377.101.15/bsd/vfs/vfs_syscalls.c#L3198-L3245) shows how `sync()` asks writable filesystems to flush. Filesystems can finish at different times.

## Check the caller directly

Analyze the [published trace](macos-fs-usage.json.gz) on any platform with Python 3.10 or later.

```sh
python3 -m results.ingestion.compare_otlp_fs_usage results/otlp-sync/macos-fs-usage.json.gz
```

To collect a new trace, follow the [macOS disk study setup](../ingestion/macos-disk-writes.md#reproduce-the-disk-measurements). Use a test machine where you can run [Apple’s file activity tracer](https://developer.apple.com/library/archive/documentation/Performance/Conceptual/FileSystem/Articles/FileSystemCalls.html). The replay issues system-wide syncs for calibration. Only `fs_usage` runs with administrator privileges. Run these commands in the same terminal from the repository root.

```sh
sudo -v
.venv/bin/python -m bench.ingestion.otlp_fs_usage --output otlp-fs-usage.json.gz
python3 -m results.ingestion.compare_otlp_fs_usage otlp-fs-usage.json.gz
.venv/bin/python -m results.ingestion.plot_otlp_fs_usage --input otlp-fs-usage.json.gz --output otlp-fs-usage.png
```

The [recorder](../../bench/ingestion/otlp_fs_usage.py) runs `fs_usage -w -f filesys -t 350` for PID 1 and the replay process. It retains only exact `sync` timings. The suffix on a process name identifies a thread. The report omits paths, thread IDs and wall-clock timestamps.

### Align the clocks

The [tracer](https://github.com/apple-oss-distributions/system_cmds/blob/system_cmds-671.10.3/fs_usage.tproj/fs_usage.c) prints a completion time and elapsed duration. Subtracting the duration gives the entry time. Python measures one `os.sync()` before the replay and one after it on the same monotonic clock as PostgreSQL sampling. Both traced intervals must fit inside those measurements with a single clock offset. The recorder uses the midpoint of the allowed range, which was 7.125 microseconds wide in this run.

The observer checked each modified page about every 5 ms. The first clean reading came 1.4–5.6 ms after entry on the disk image and 19–842 ms after entry on the database volume. These are observation times. They tell us when the page appeared clean, without measuring when the physical device finished writing.

### Compare extension waits

The [analysis](../ingestion/compare_otlp_fs_usage.py) uses only complete calls between the first and last observer samples. For each call inside ingestion it counts complete PostgreSQL samples in that interval and in the equally long interval immediately before it. A control must fit inside the same trial, exclude other sync calls and contain at least one activity poll. Shifting by a fixed second would have overlapped the longest call.

Two earlier control polls saw an `extend` wait, but the following lock snapshots showed no queue on the span TOAST file. During sync, 235 paired activity and lock samples identified slow queues. Counting each backend and write start time once yielded [20 distinct slow writes](../ingestion/macos-disk-writes.md#direct-tracing-of-launchd-sync-calls).

## Schedule a sync during ingestion

The [timed experiment](../ingestion/macos-disk-writes.md#timed-syncs-and-matched-controls) changes one thing within each pair. A timer thread either calls `os.sync()` once or wakes and returns. Four clients send the same scheduled batches to stock MLflow in each trial. Each trial starts with a new PostgreSQL cluster and a 4 GiB write-ahead log limit to reduce checkpoint interference.

Use the [macOS disk study setup](../ingestion/macos-disk-writes.md#reproduce-the-disk-measurements) on a test machine. A system-wide flush can slow unrelated work. This experiment needs no administrator privileges. Use `--pairs 1` for a short check at both rates.

```sh
.venv/bin/python -m bench.ingestion.otlp_timed_sync --output otlp-timed-sync.json.gz
python3 -m results.ingestion.compare_otlp_timed_sync otlp-timed-sync.json.gz
.venv/bin/python -m results.ingestion.plot_otlp_timed_sync --input otlp-timed-sync.json.gz --output otlp-timed-sync.png
```

### Match the workload

Each rate gets 12 pairs. Three arrival schedules repeat four times each. We randomly choose which arm runs first for each schedule and reverse that order on its next use. Both arms replay eight cycles. The timer targets the first burst of cycle seven, 11.143 seconds after the start at 560 spans/s and 9.176 seconds at 680 spans/s.

### Measure the effect

- **Latency** runs from scheduled span arrival to HTTP acknowledgment. We include arrivals in the first second starting at the planned burst, even when the timer wakes late or the acknowledgment falls outside that second. The longer comparison includes cycles two through eight. Each paired change subtracts the control p95 from its matching sync p95 before taking the median.
- **Extension waits** use the fraction of complete PostgreSQL activity polls with at least one `extend` waiter. Polls target a 5 ms interval and can miss short waits. The [slow queue check](../ingestion/macos-disk-writes.md#direct-tracing-of-launchd-sync-calls) also requires a matching lock holder and waiter on the TOAST file. We repeat the check within each measured sync interval and the same time offsets in its control.
- **Sampling gaps** can grow when the observer’s own file query blocks. We report the longest gap between poll starts in each window, including its edges. Independently, driver timers count span upserts that start in that second and take at least 50 ms.
- **Background writeback** can occur in either arm. We keep all pairs in the primary comparison. A separate check drops pairs if a modified page in an unrelated file on the control volume appeared clean between samples spanning any part of the target second. The observer checks about every 100 ms.

## Separate storage sampling from wait polling

The original [sampler](../../bench/ingestion/otlp_sampler.py) checked file sizes, pages and host counters in the same loop that polled PostgreSQL for waits. A slow `pg_stat_file` query could hide the very waits we wanted to observe.

With `--separate-storage`, one worker handles the 100 ms storage and host checks on its own PostgreSQL connection. It skips a tick if the previous check is still running. The 5 ms poller keeps the activity query and its follow-up lock lookup together so a lock holder and waiter can be matched to the same span writes.

Run the [inline experiment](#schedule-a-sync-during-ingestion) first to create the baseline. The same test-machine precautions apply. Use the same pair count in both runs.

```sh
.venv/bin/python -m bench.ingestion.otlp_timed_sync --separate-storage --output otlp-separate-storage.json.gz
python3 -m results.ingestion.compare_otlp_timed_sync --baseline otlp-timed-sync.json.gz otlp-separate-storage.json.gz
.venv/bin/python -m results.ingestion.plot_otlp_sampling --baseline otlp-timed-sync.json.gz --input otlp-separate-storage.json.gz --output otlp-sampling.png
```

The [comparison](../ingestion/compare_otlp_timed_sync.py) checks workload settings, batch contents, release times, payload sizes and readback totals across runs. To verify that polling continued through a storage stall, count only polls that started and finished inside both the timed `os.sync()` call and a storage query lasting at least 50 ms. The wait share counts each poll once even if several writers waited.

## Follow the span at p95

Use the [separate storage report](macos-separate-storage.json.gz) to reproduce the [680 spans/s breakdown](../ingestion/backlog-680-spans.md#why-p95-rose-in-only-six-pairs). The first command prints sync minus control for each pair and writes [one row per trial](p95-680.csv).

```sh
python3 -m results.ingestion.compare_otlp_p95 results/otlp-sync/macos-separate-storage.json.gz --output p95-680.csv
.venv/bin/python -m results.ingestion.plot_otlp_p95 --input results/otlp-sync/macos-separate-storage.json.gz --output otlp-p95.png
```

We sort spans by latency within each trial and take rank `ceil(0.95 × count)`, counting from one. Spans in a batch can tie. Export order breaks ties. We include every arrival in the scheduled second, even when its acknowledgment arrives later.

| CSV fields | Meaning |
| --- | --- |
| `pending` | Earlier spans across all clients still awaiting acknowledgment at the scheduled burst. |
| `polls`, `extend_polls`, `wait_pct` | Complete polls in that second, polls with at least one `extend` waiter and their percentage. |
| `client`, `request`, `trace_index`, `span_index` | Client and request numbers start at one. Trace and span indexes follow the zero-based replay data. |
| `arrival_ms`, `p95_ms`, `same_span_other_arm_ms` | Arrival relative to the burst, latency at p95 and latency of that exact span in the paired trial. |
| `blocked_ms`, `server_ms`, `other_ms` | Time from batch release until the previous request finished, if still outstanding, then time inside MLflow and all remaining latency. The three add to p95. |
| `driver_ms`, `batch_ms`, `blocked_gc_ms` | Driver time within server time, batching within other time and overlap of client blocking with Python generation-2 garbage collection. |
| `own_*`, `prior_*` | Wait samples for the selected request and earlier requests that still occupied the same client after batch release. |

Each client sends one request at a time. We match a poll only when it fits entirely inside a recorded SQL or fetch call on the same PostgreSQL backend, after the selected batch became ready. We follow that request through acknowledgment, including any part after the target second. `extend` indicates a lock waiter. `DataFileExtend` and `DataFileWrite` identify file I/O. These samples cannot tell us exactly how long a writer waited.

In pairs 3, 7 and 8, the span that set p95 during sync took 184.9, 189.7 and 201.6 ms longer than its counterpart. The control’s p95 came from a different, slower request in all three cases. In pair 8, 217.2 ms of control blocking overlapped a full Python garbage collection. The overlap alone cannot establish how much delay the collection caused.

## Trace the blocking requests

The [pair chart](../ingestion/backlog-680-spans.md#what-blocked-the-client-at-680-spans-per-second) follows the client that sent the batch containing the span at p95. Run both commands from the repository root with the [original replay](macos-separate-storage.json.gz).

```sh
python3 -m results.ingestion.compare_otlp_backlog results/otlp-sync/macos-separate-storage.json.gz --output blockers-680.csv
.venv/bin/python -m results.ingestion.plot_otlp_backlog --input results/otlp-sync/macos-separate-storage.json.gz --output otlp-backlog.png
```

Each row of the [request log](blockers-680.csv) covers one earlier request. We follow the queue back to the last batch that could start without waiting. We count blocking only from the p95 batch’s scheduled release until the preceding acknowledgment. In 18 trials a request was already in flight at release. We exclude its elapsed time before release.

The table sums the 12 blocking intervals in each arm. Each millisecond counts once.

| Trial | Requests | Blocked (ms) | PostgreSQL waits, estimated | Python GC overlap | Other server | Client and HTTP |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control | 47 | 2,145.0 | 0.0 | 368.7 | 1,617.2 | 159.1 |
| Sync | 42 | 2,090.7 | 738.4 | 29.0 | 1,199.4 | 123.9 |

- **Python garbage collection (GC)** uses start and stop times from the shared client and server process. We count overlap across all generations first. This measures coincidence. A collection can run while PostgreSQL works independently.
- **PostgreSQL waits** use adjacent polls inside the same SQL or fetch call lasting at least 10 ms. Both polls must fall within the blocking interval and show the same active backend waiting on the same lock or I/O event. We count the time between poll midpoints up to a gap of 10 ms, twice the sampling interval. We subtract any GC overlap. One control poll saw an extension lock wait, but no adjacent poll confirmed it. Zero means no qualifying interval. We exclude `ClientRead` because PostgreSQL was waiting for the client.
- **Other server** covers the remaining time from MLflow request entry until response start. It includes driver calls and waits the polls missed. In 18 of 24 trials it was the largest component. The [profiler](../../bench/ingestion/otlp_profile.py) records total cursor close time per request without individual call timestamps or backend IDs.
- **Client and HTTP** covers dispatch, encoding and transport outside the server interval, after removing GC overlap.

| CSV fields | Meaning |
| --- | --- |
| `client`, `p95_request`, `request`, `chain_start` | One-based client, selected batch, blocking request and first request in the uninterrupted queue. Request numbers are local to each client. |
| `chain_ready_ms`, `ready_ms`, `p95_ready_ms`, `from_ms`, `to_ms` | Scheduled releases and the counted interval’s endpoints relative to the planned sync burst. Negative values precede it. |
| `pg_ms`, `gc_ms`, `server_other_ms`, `client_ms` | Four components that sum to `blocked_ms`. Each trial’s rows sum to the [published blocking time](p95-680.csv). |
| `lock_ms`, `io_ms`, `gc_and_pg_ms`, `full_gc_ms` | Lock and I/O estimates sum to `pg_ms`. The last two fields show overlap assigned to GC and generation-2 collection time, both included in `gc_ms`. |
| `*_polls` | Matching samples, including isolated observations. |
| `request_ms`, `request_driver_ms`, `request_close_ms` | Whole request duration, time inside the driver and the portion spent closing cursors. These can include time before the selected batch’s release. |

## Time individual cursor closes

The [cursor study](../ingestion/cursor-closes.md#what-delayed-cursor-closes) replays only the 680 spans/s trials. It preserves the original arrival seeds, trial order, separate storage worker and 4 GiB WAL limit. The profiler records each psycopg2 cursor close, including calls shorter than the 10 ms threshold for SQL and fetches. The original timing mode still records only the sum per request.

### Inspect the saved measurements

Run from the repository root with Python 3.10 or later. The comparison checks the original request schedules, payload sizes and trace totals. It also checks that individual close durations add up to each new request’s close time.

```sh
python3 -m results.ingestion.compare_otlp_closes results/otlp-sync/macos-closes.json.gz \
  --original results/otlp-sync/macos-separate-storage.json.gz --output closes-680.csv
```

For the original server interval, we subtract all the time outside the sync from the total close time to get a lower bound on sync overlap. In pair 11, client 1, request 207, only 9.074 ms of server time fell outside the sync. The entire server interval overlapped 0.784 ms of Python garbage collection, which bounds how much could overlap its closes. Two other clients recorded 132.3 and 132.6 ms of close time in concurrent requests.

The [CSV](closes-680.csv) includes every close lasting at least 10 ms. The [compressed report](macos-closes.json.gz) includes all closes. Request and close numbers start at one within each client and request, respectively.

- **Timing.** `start_ms` is relative to the scheduled burst. `duration_ms` measures elapsed time inside the driver. `thread_cpu_ms` measures CPU time on the calling Python thread. `sync_ms` measures overlap with the actual system sync. `gc_ms` includes all Python collections, including the generation-2 portion in `full_gc_ms`. These times can overlap.
- **PostgreSQL.** Every 5 ms we sample the backend ID, state, wait event and whether the current or last command starts with `CLOSE `. We keep the flag without storing SQL text. We match only complete polls inside the call on that backend. `active_close` counts polls while PostgreSQL was running `CLOSE`. `active_waits` counts the subset with a named wait. `idle_client_read` counts polls after PostgreSQL returned to waiting for the next command.
- **Other writers.** `active_with_peer_extension` counts active `CLOSE` polls where a different backend reported `extend` or `DataFileExtend`. A concurrent file extension cannot establish what the closing backend was waiting for.
- **Matched windows.** Both trials use the measured sync start and end offsets from the sync trial. `active_in_window` counts complete active `CLOSE` polls within those offsets. `window_end_delta_ms` is the time from the end of the window until the close returned. A negative value means the close finished first.

In the 12 pairs, 19 named closes overlapped a sync and 132 overlapped the corresponding control windows. The longest lasted 4.66 and 3.14 ms, respectively. The [pilot](macos-closes-pilot.json.gz) used the first pair’s schedule. We report it [separately](closes-680-pilot.csv). The [chart](../ingestion/otlp-closes.png) shows every close lasting at least 50 ms across both runs. Dots mark poll midpoints. Shading runs from driver entry to return.

```sh
python3 -m results.ingestion.compare_otlp_closes results/otlp-sync/macos-closes-pilot.json.gz \
  --original results/otlp-sync/macos-separate-storage.json.gz --output closes-680-pilot.csv
```

```sh
.venv/bin/python -m results.ingestion.plot_otlp_closes \
  --input results/otlp-sync/macos-closes.json.gz \
  --pilot results/otlp-sync/macos-closes-pilot.json.gz --output otlp-closes.png
```

### Run a new replay

Use the [macOS disk study setup](../ingestion/macos-disk-writes.md#reproduce-the-disk-measurements) on a test machine. A system-wide sync can slow unrelated work. Add `--pairs 1` for a short check. A new run may have no calls above the chart threshold.

```sh
.venv/bin/python -m bench.ingestion.otlp_timed_sync --cursor-study --output otlp-closes.json.gz
```

## Trigger a sync before a named cursor close

The [targeted study](../ingestion/cursor-closes.md#does-a-system-wide-sync-stall-close) moves the timer from a scheduled burst to a specific cursor. This makes the same call observable in both trials even when clients fall behind.

### Reproduce the comparison

Use Python 3.10 or later to analyze the saved reports. The plot also needs Matplotlib.

```sh
python3 -m results.ingestion.compare_otlp_close_sync \
  results/otlp-sync/target-closes-60.json.gz results/otlp-sync/target-closes-180.json.gz \
  results/otlp-sync/target-closes-180-untracked.json.gz --output target-closes.csv
```

```sh
.venv/bin/python -m results.ingestion.plot_otlp_close_sync \
  --input target-closes.csv --output otlp-close-sync.png
```

For a fresh run, use the [macOS disk study setup](../ingestion/macos-disk-writes.md#reproduce-the-disk-measurements) on a test machine. The sync flushes writes system-wide and can slow unrelated work. Add `--pairs 1` to try one pair per lead time.

```sh
for lead in 60 180; do
  .venv/bin/python -m bench.ingestion.otlp_timed_sync \
    --close-lead-ms "$lead" --output "target-closes-$lead.json.gz"
done
.venv/bin/python -m bench.ingestion.otlp_timed_sync \
  --close-lead-ms 180 --skip-close-stats --output target-closes-180-untracked.json.gz
```

### Match the cursor

Each series has 12 pairs at 680 spans/s. We replay three schedules four times each, with sync first twice and control first twice per schedule. Both trials start with a fresh PostgreSQL cluster. The analysis checks the sequence of spans, release times and payload sizes for every request.

We select client 1’s first batch due strictly after cycle seven starts. The batches due at the boundary have no named cursor. The selected batch is due at 9,226 ms and contains one named cursor. Depending on the schedule, it is the fifth close in request 209, 215 or 221.

When that cursor is ready to close, a worker starts the timer and calls `os.sync()` or returns immediately. The MLflow worker holds the cursor until the same deadline in both trials. The other three clients keep sending. The deliberate hold and subsequent inspection fall outside the close timer but affect end-to-end latency, so this experiment compares only the targeted close.

The measured `driver_start_ms` landed within 6 ms of the scheduled delay in 71 of 72 trials. In pair 11’s control with tracking off, the close began at 307.3 ms. Python garbage collection overlapped 127.0 ms of the delay after the 180 ms deadline (`late_gc_ms`). We kept this pair.

### Read the three timers

| [CSV](target-closes.csv) column | Measurement |
| --- | --- |
| `driver_ms` | Monotonic elapsed time inside psycopg2’s `cursor.close()`, including time waiting for Python to resume. |
| `pg_ms` | Time from PostgreSQL’s `query_start` until the backend returned to idle in the transaction, from [pg_stat_activity](https://www.postgresql.org/docs/14/monitoring-stats.html#MONITORING-PG-STAT-ACTIVITY-VIEW). |
| `execution_ms` | [pg_stat_statements](https://www.postgresql.org/docs/14/pgstatstatements.html) execution time for that exact `CLOSE`. PostgreSQL 14.19 [stops this timer](https://github.com/postgres/postgres/blob/REL_14_19/contrib/pg_stat_statements/pg_stat_statements.c#L1157-L1188) before storing the statement statistics. |

A separate connection inspects the idle backend immediately after the driver returns, before it can run another command. We require the exact generated cursor name and one execution when tracking is on. The report omits the name and SQL text. These times overlap and should never be added.

### Check the effect of measurement

In a third series we repeated the 180 ms lead with `--skip-close-stats`. We set `pg_stat_statements.track_utility` to `off` locally on the target connection before starting the timer and restored it after inspecting the close. The activity clock stays available. We require the statement counter to be absent and leave `execution_ms` blank.

This check matters because PostgreSQL 14.19 [appends new statement text to a file](https://github.com/postgres/postgres/blob/REL_14_19/contrib/pg_stat_statements/pg_stat_statements.c#L1287-L1306) after its execution timer stops. Each cursor name makes the recorded statement distinct. We did not time that file write directly. The additional series ran later and included the local setting change, so it cannot isolate a particular internal operation.

### Check actual overlap

The [runner](../../bench/ingestion/otlp_timed_sync.py) records both wall and monotonic clocks. It rejects a difference over 1 ms in the elapsed timer readings. The [analysis](../ingestion/compare_otlp_close_sync.py) intersects the PostgreSQL interval with the measured Python sync interval on the same host’s wall clock. That interval includes the worker signal and any delay returning to Python. A poll is unnecessary to establish overlap for a submillisecond command.

The CSV keeps full, partial and missed overlaps. Each paired difference subtracts the control from its sync trial, including misses. Compare each series with its own controls. We sample every 5 ms and count only complete polls inside the driver call on the closing backend. File extension waits on other backends have their own column.

At 180 ms with tracking on, six commands fell entirely within the sync. One ended 0.097 ms after it. The median paired increase was 70.91 ms for PostgreSQL active time and 70.83 ms for the driver call. No control reached 50 ms in any series.

For calls shorter than a polling interval, `peer_extension_at_entry` checks the last complete sample before driver entry and the first complete sample after it. Both must fit within 10 ms of entry and show the same other backend in `DataFileExtend`. This held for all 16 overlapping calls at 180 ms, including the nine fast ones with tracking off. Two samples cannot establish continuous waiting between them.

[60 ms replay](target-closes-60.json.gz) · [180 ms replay](target-closes-180.json.gz) · [180 ms with utility tracking off](target-closes-180-untracked.json.gz) · [Targeted calls](target-closes.csv)

## Compare unique and reused cursor names

Start with the [stock replay](close-names.json.gz). The [analysis](../ingestion/compare_otlp_close_names.py) uses only the Python standard library. The chart uses the study environment.

```sh
python3 -m results.ingestion.compare_otlp_close_names \
  results/otlp-sync/close-names.json.gz --output close-names.csv
.venv/bin/python -m results.ingestion.plot_otlp_close_names \
  --input close-names.csv --output otlp-close-names.png
```

To collect new data, use the [macOS disk study setup](../ingestion/macos-disk-writes.md#reproduce-the-disk-measurements) with PostgreSQL 14.19. Run on a test machine because `os.sync()` flushes writes system-wide. Add `--pairs 1` for four trials.

```sh
.venv/bin/python -m bench.ingestion.otlp_timed_sync \
  --close-lead-ms 180 --compare-close-names --output close-names.json.gz
```

### Change only what PostgreSQL has seen

Each block replays the [same target](#match-the-cursor) at 680 spans/s in four fresh clusters. Both name treatments get a sync and a no-op control. We reverse name order between sync and control and again after six blocks. All trials keep utility tracking on.

Before the 180 ms lead, a separate connection in the same database and role closes one cursor. It uses the target name for reuse and a different name of the same length for the unique case. MLflow still closes its own cursor with the name SQLAlchemy generated.

The runner counts exact, NUL-delimited copies of the target `CLOSE` in `pg_stat_tmp/pgss_query_texts.stat` before and after the call. It also checks the statement ID and call count. For reuse, it subtracts the priming execution time from the cumulative counter. The [stock CSV](close-names.csv) omits query text and cursor names.

| Target name | Text records | Tracked calls | Statement ID matches prime |
| --- | ---: | ---: | --- |
| Unique | 0 → 1 | 0 → 1 | No |
| Reused | 1 → 1 | 1 → 2 | Yes |

In blocks 3, 4, 5, 7, 8 and 9, both names overlapped a sync in their respective trials. Subtracting the reused time from the unique time within each of those blocks gives a median difference of **78.46 ms**. Across all 12 blocks the median difference was **81.27 ms**. None of the 48 target driver calls overlapped Python garbage collection.

### Sample the query text write

A new entry also requires [locking and hash table work](https://github.com/postgres/postgres/blob/REL_14_19/contrib/pg_stat_statements/pg_stat_statements.c#L1287-L1306). To isolate the write, the [diagnostic runner](../../bench/ingestion/otlp_query_write.py) marks only the [first `pg_pwrite` in `qtext_store`](https://github.com/postgres/postgres/blob/REL_14_19/contrib/pg_stat_statements/pg_stat_statements.c#L2087-L2097) as an `Extension` wait. The marker excludes opening and closing the file, writing the terminating byte and updating the hash table.

```sh
python3 -m results.ingestion.compare_otlp_close_names \
  results/otlp-sync/close-names-marked.json.gz --output close-names-marked.csv
```

To repeat the [diagnostic replay](close-names-marked.json.gz), use Homebrew PostgreSQL 14.19 with server headers and Apple’s command line tools. The runner checks the source digest and compiles the extension into a temporary PostgreSQL directory. It leaves the installed library untouched.

```sh
source_file=$(mktemp)
curl -fsSL https://raw.githubusercontent.com/postgres/postgres/REL_14_19/contrib/pg_stat_statements/pg_stat_statements.c -o "$source_file"
.venv/bin/python -m bench.ingestion.otlp_query_write \
  --source "$source_file" --pairs 3 --output close-names-marked.json.gz
rm "$source_file"
```

In the [diagnostic CSV](close-names-marked.csv), `write_polls` counts complete polls of the closing backend while it was active on `CLOSE` with the marker set. `write_span_ms` measures the gap from the end of the first such poll to the start of the last. It is zero with fewer than two samples. A 5 ms sampler can miss short writes. Time inside the call includes any time the backend was descheduled.

| Diagnostic block | Unique name, active | Execution counter | Samples in write / active | Time between samples | Reused name, active |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 113.485 ms | 5.25 µs | 22/22 | 104.73 ms | 7 µs (missed sync) |
| 2 | 0.320 ms (missed sync) | 8.96 µs | No samples | — | 16 µs |
| 3 | 117.497 ms | 12.33 µs | 23/23 | 109.54 ms | 15 µs |

These are the six sync trials. All six controls finished within 0.160 ms. In block 3, both names overlapped the sync and only the new name stalled. The samples locate the delay inside the query text write in this replay. They cannot tell us how long the storage device itself was busy.

The stock replay verified 399,360 spans across 6,144 traces and 54,400 requests. The diagnostic replay verified 99,840 spans across 1,536 traces and 13,600 requests. Both checked every stored span against its input, the number of upserted rows and each trace’s token and cost totals.

## Compare utility tracking during ingestion

The [cursor name experiment](#compare-unique-and-reused-cursor-names) held one cursor open to catch a sync. Here, MLflow closes every cursor as soon as it is ready. The driver timers, 5 ms activity polling and separate storage sampler run in both settings. We use the installed PostgreSQL extension throughout.

### Replay the measurements

Analyze [run 1](otlp-utility.json.gz) and [run 2](otlp-utility-repeat.json.gz) with the Python standard library. Use the study environment for the chart.

```sh
python3 -m results.ingestion.compare_otlp_utility \
  results/otlp-sync/otlp-utility.json.gz results/otlp-sync/otlp-utility-repeat.json.gz \
  --output utility-680.csv --closes utility-closes.csv
.venv/bin/python -m results.ingestion.plot_otlp_utility \
  --input utility-680.csv --output otlp-utility.png
```

For a fresh run, follow the [macOS disk study setup](../ingestion/macos-disk-writes.md#reproduce-the-disk-measurements) on a test machine. The sync can slow unrelated writes. Use `--pairs 1` for a four-trial check.

```sh
.venv/bin/python -m bench.ingestion.otlp_timed_sync \
  --compare-utility --pairs 12 --output otlp-utility.json.gz
.venv/bin/python -m bench.ingestion.otlp_timed_sync \
  --compare-utility --pairs 6 --output otlp-utility-repeat.json.gz
```

### Match the workload

Each block has four fresh PostgreSQL clusters. We toggle [`pg_stat_statements.track_utility`](https://www.postgresql.org/docs/14/pgstatstatements.html) at startup and test both settings with and without a scheduled system sync. This setting affects utility commands including `DECLARE`, `FETCH`, `CLOSE` and `COMMIT`. Both settings record the span upserts.

Four clients offer 680 spans/s in bursts using hybrid batching with a 50 ms deadline. We schedule one `os.sync()` or a no-op for the start of cycle seven. Overlap uses the actual start and return times. Background system activity can occur in any trial. Run 1 repeats three arrival schedules four times each. For each schedule, every combination of tracking and sync runs once in each of the four positions. Run 2 repeats each schedule twice, reversing the order of the settings for each sync condition.

The [analysis](../ingestion/compare_otlp_utility.py) checks request order, release times, span membership and encoded sizes across each block. It recalculates the [trial metrics](utility-680.csv) from the client timestamps. Within each sync condition, subtract off from on in each pair before taking the median difference.

| Metric | How to read it |
| --- | --- |
| `p95_ms` | The 95th percentile from scheduled span arrival to HTTP acknowledgment for the 7,280 spans arriving in cycles 2–8. Includes late replies. |
| `spans_per_second` | All spans acknowledged in those 10.706 seconds divided by the window length. Catching up on cycle one can push this above 680. |
| `named_closes`, `stalls_ge50ms` | All named psycopg2 cursor closes and the subset lasting at least 50 ms over the entire eight-cycle replay, including drain. |
| `close_calls`, `close_statements` | Executions and distinct entries for named `CLOSE` commands in PostgreSQL, after resetting statistics at the warmup barrier and before readback. |

The driver timer includes time waiting for Python to resume. A sample with the closing backend active on `CLOSE` has a different interpretation from one where PostgreSQL is idle and waiting for the next command. A slow driver call alone cannot identify a database stall.

### Interpret the two runs

Run 1 switched from sustained queue growth to much shorter response times partway through. We kept all 12 blocks and ran another six separately. In the first run both settings met the [saturation rule](../../bench/ingestion/otlp_saturation.py) in 15 of 24 pairs. In the second run neither met it. These measurements do not establish what changed on the host.

The table shows median timings and throughput, plus total stalls, with tracking **on / off**. Because the trials are paired, subtracting these two medians can give a different result from the [median paired change](../ingestion/cursor-closes.md#does-utility-tracking-distort-ingestion-latency).

| Run | Scheduled sync | Span p95 (ms) | Delivered spans/s | Close p95 (ms) | Closes ≥50 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | None | 1,861.4 / 1,720.2 | 594.7 / 599.7 | 2.724 / 2.310 | 0 / 1 |
| 1 | One | 1,759.5 / 1,893.8 | 602.4 / 597.7 | 2.699 / 2.337 | 5 / 0 |
| 2 | None | 233.0 / 226.2 | 680.0 / 680.0 | 1.742 / 1.538 | 0 / 0 |
| 2 | One | 240.5 / 233.2 | 680.0 / 680.0 | 1.674 / 1.483 | 0 / 0 |

The last column counts [individual stalls](utility-closes.csv). The five during scheduled syncs lasted 105–184 ms in four trials, all in run 1. Of 136 complete polls on those connections, 135 showed `CLOSE` active and one showed the connection idle. PostgreSQL reported no wait event in those 135 active samples. The 83.6 ms stall without a scheduled sync overlapped 82.0 ms of Python garbage collection. All 17 polls found that backend idle.

The driver recorded 34,656 named closes per setting. PostgreSQL recorded all 34,656 with tracking enabled, each as a separate statement entry within its trial, and zero with it disabled. Every trial upserted and read back 8,320 spans. The comparison measures the cost of tracking utility commands as a group. It cannot isolate the contribution of `CLOSE` to span p95.

## Trace the recovery at 680 spans per second

Use the [first utility run](otlp-utility.json.gz), its [repeat](otlp-utility-repeat.json.gz) and the [fresh verification replay](otlp-recovery.json.gz) in capture order. The analysis uses the Python standard library. The chart follows run 1, where both tracking settings crossed the [saturation threshold](../ingestion/batching.md#measure-sustained-overload).

```sh
python3 -m results.ingestion.compare_otlp_recovery \
  results/otlp-sync/otlp-utility.json.gz results/otlp-sync/otlp-utility-repeat.json.gz \
  results/otlp-sync/otlp-recovery.json.gz --output recovery-680.csv --cycles recovery-cycles.csv
.venv/bin/python -m results.ingestion.plot_otlp_recovery \
  --input recovery-680.csv --output otlp-recovery.png
```

To verify all three schedules again, run the [utility comparison](#compare-utility-tracking-during-ingestion) on a macOS test machine. It issues system-wide syncs that can slow unrelated work. Each schedule runs once per tracking and sync combination. This checks the workload under current conditions. It cannot recreate the original host activity.

```sh
.venv/bin/python -m bench.ingestion.otlp_timed_sync \
  --compare-utility --pairs 3 --output otlp-recovery.json.gz
```

### Find the turning point

Run 1 has 12 blocks of four trials. A pair compares tracking on and off under the same sync condition. The first 15 pairs cover trials 1–30. The [trial table](recovery-680.csv) preserves execution order.

Trial 31 had tracking off and no scheduled sync. Its queue still grew by 167 spans overall. It delivered 664 spans/s, above the 95% cutoff, and its queue shrank over the last three cycles. In trial 32 the same schedule with tracking on finished with no spans waiting to send.

| Trial 31 cycle | Host CPU busy | Mean time per dispatched request | Spans waiting at cycle end |
| --- | ---: | ---: | ---: |
| 5 | 89.0% | 44.9 ms | 412 |
| 6 | 85.1% | 42.4 ms | 404 |
| 7 | 80.7% | 41.6 ms | 358 |
| 8 | 70.8% | 38.2 ms | 239 |

The schedule allowed 42.8 ms per request. The [cycle table](recovery-cycles.csv) groups requests by actual dispatch so it follows work in progress. The trial table groups requests by scheduled arrival in cycles 2–8 and includes late replies. The budget divides four clients’ available time by the number of arriving requests. Queue depth counts released spans whose request has yet to start.

### Separate server work from client blocking

The [analysis](../ingestion/compare_otlp_recovery.py) ranks spans by arrival-to-acknowledgment latency. It splits the span at p95 into time blocked by earlier requests on its client, its own server time and other work. These components sum to p95 within each trial. Across trials their medians need not add up.

Database fetch time per request fell from 13.1 to 7.5 ms. In the saturated trials, 1,188 of 1,437 named fetches lasting at least 10 ms had a complete sample showing [`ClientWrite`](https://www.postgresql.org/docs/14/monitoring-stats.html) on that backend. Afterward, 19 of 29 did. These counts cover fetches starting in the measurement window. The wait means PostgreSQL was waiting to send data to its client. It cannot explain why the client was slow to receive it.

| Median per trial | Saturated | Below saturation |
| --- | ---: | ---: |
| Polls with a non-client wait | 4.84% | 4.86% |
| Polls with `extend` or `DataFileExtend` | 2.29% | 1.92% |
| Host disk writes | 118 MiB/s | 138 MiB/s |
| CPU cores used by the replay and observed database backends | 2.02 | 1.80 |

Each wait percentage counts complete polls with at least one active backend reporting that event. Categories can overlap. To control for the workload, we also compare medians within each combination of three arrival schedules, two sync conditions and two tracking settings. Each combination has observations on both sides of the transition.

The ten-core Mac recorded CPU activity in batches. Host CPU busy divides the change in busy CPU seconds by the change in total CPU seconds between the first and last readings inside each window. Short windows are approximate. Process CPU seconds divided by elapsed time give average cores used. Only backend IDs present in consecutive samples contribute to backend CPU. The replay and observed backends account for a small part of the host-wide drop. The samples lack a complete breakdown by process.

### Verify the workload

The analysis matches span membership, order, release times and encoded sizes across repeats of each schedule. It recomputes queue growth, throughput, p95 and request timings, checks the recorded upsert and readback counts, and validates token and cost totals. The live runner compares every stored span with its input.

Across all 84 trials, the three reports cover 95,200 requests, 698,880 spans and 10,752 traces. None of the 24 trials in the second run or the 12 fresh verification trials saturated.

## Test CPU contention at 680 spans per second

The [earlier recovery](#trace-the-recovery-at-680-spans-per-second) coincided with lower host CPU use. Here we change CPU demand directly. Every trial uses stock MLflow 3.18.0, PostgreSQL 14.19 and the same four hybrid clients on a ten-core Mac. No trial schedules a system sync, primes a cursor name or holds a cursor open.

### Reproduce the comparison

Use the [four-worker report](otlp-cpu.json.gz) with the Python standard library. The plot uses the study environment. Analyze the [six-worker pilot](otlp-cpu-pilot.json.gz) separately.

```sh
python3 -m results.ingestion.compare_otlp_cpu results/otlp-sync/otlp-cpu.json.gz --output cpu-680.csv
.venv/bin/python -m results.ingestion.plot_otlp_cpu --input cpu-680.csv --output otlp-cpu.png
python3 -m results.ingestion.compare_otlp_cpu results/otlp-sync/otlp-cpu-pilot.json.gz --output cpu-pilot.csv
```

For a live run, use the [macOS disk study setup](../ingestion/macos-disk-writes.md#reproduce-the-disk-measurements). This benchmark intentionally competes for CPU and can slow other applications. Try one block on a test machine first.

```sh
.venv/bin/python -m bench.ingestion.otlp_cpu --blocks 1 --workers 6 --output otlp-cpu-pilot.json.gz
.venv/bin/python -m bench.ingestion.otlp_cpu --blocks 6 --workers 4 --output otlp-cpu.json.gz
```

### Isolate added CPU demand

The [pilot](cpu-pilot.csv) reached 99% host CPU use with six busy processes. We reduced the main run to four workers to get closer to the earlier 91% median. We kept the pilot out of the main comparison.

The [runner](../../bench/ingestion/otlp_cpu.py) starts the same number of [worker processes](../../bench/ingestion/cpu_load.py) in both trials of a pair. After the connection warmup, control workers sleep on a pipe. Loaded workers repeatedly sum integers in memory. The runner closes the pipes after the HTTP server shuts down and before readback. A 60-second limit bounds each worker. The report records each worker’s start, stop and CPU time. `worker_cores` sums each worker’s CPU seconds divided by its elapsed seconds. This covers the worker’s full run, including queue drain and server shutdown. Host CPU and wait percentages cover cycles 2–8.

Each block uses a single arrival schedule in four fresh PostgreSQL clusters. The two utility tracking settings each get adjacent control and loaded trials. Blocks 4–6 repeat the schedules of blocks 1–3 in reverse treatment order. The [analysis](../ingestion/compare_otlp_cpu.py) rebuilds each schedule, checks the batch contents, release times and payload sizes, and compares each loaded trial with its control under the same tracking setting.

### Read the measurements

- **Latency** measures time from scheduled span arrival to HTTP acknowledgment for the 7,280 spans arriving in cycles 2–8. Late replies still count toward p95.
- **Queue growth** counts the change in spans ready to send between the ends of cycles 1 and 8. It excludes in-flight requests. [Saturation](../ingestion/batching.md#measure-sustained-overload) requires delivery below 95% of arrivals, net growth and increases across at least five of seven intervals.
- **ClientWrite** is the share of complete PostgreSQL polls with at least one active backend waiting to send data to its client. Each poll counts once. The [trial table](cpu-680.csv) also separates file extension waits and matches named cursor fetches lasting at least 10 ms to samples on the same connection.

### Compare each loaded trial with its control

At 680 spans/s the loaded workers used a median 3.65 cores. Every loaded trial exceeded its client time budget. For each row below, we subtract the control from its loaded partner before taking the median. The two utility settings have six pairs each.

| Median paired change | Tracking on | Tracking off |
| --- | ---: | ---: |
| Span p95 | +6,050 ms | +6,960 ms |
| Time blocked behind earlier batches at p95 | +6,062 ms | +6,949 ms |
| Queue growth | +2,458.5 spans | +2,951.5 spans |
| Delivered spans/s | −230.4 | −275.7 |
| `ClientWrite` share | +10.2 percentage points | +7.4 percentage points |

Each trial ranks its own spans, so a different span can set p95 in each partner. The change in time blocked behind earlier requests tracks most of the p95 change. This experiment does not establish that `ClientWrite` caused the backlog.

- **Block 2, tracking off** was the only pair where p95 and `ClientWrite` fell under load. The control queue was empty at the first four cycle boundaries and then reached 1,982 spans. It missed the five-interval growth criterion. The loaded trial added 2,398 spans and saturated.
- **Block 3, tracking on** had the only saturated control. Host CPU use was already 88.8%. Its loaded partner reached 99.6% CPU and added another 879 spans of queue growth relative to the control.

We retained both pairs. Reversing trial order reduces sensitivity to when a trial ran. Background activity still varied, and the delay sizes apply to this host and workload. For an MLflow comparison, record CPU use alongside queue depth and flag controls that already fall behind.

The main run checked all 199,680 spans and 3,072 trace totals. The separate pilot checked another 33,280 spans and 512 trace totals. Both loaded pilot trials saturated, and neither control did.

## Sweep CPU workers at 680 spans per second

Recompute the threshold from the [30-trial report](otlp-cpu-sweep.json.gz) with the Python standard library. Use the study environment to draw the chart.

```sh
python3 -m results.ingestion.compare_otlp_cpu results/otlp-sync/otlp-cpu-sweep.json.gz --output cpu-sweep.csv
.venv/bin/python -m results.ingestion.plot_otlp_cpu_sweep --input cpu-sweep.csv --output otlp-cpu-sweep.png
python3 -m results.ingestion.compare_otlp_cpu results/otlp-sync/otlp-cpu-sweep-busy.json.gz --output cpu-sweep-busy.csv
```

To repeat the sweep, use the [macOS setup](../ingestion/macos-disk-writes.md#reproduce-the-disk-measurements) on a test machine with at least five logical CPUs. The benchmark competes with other applications for CPU. Use the resulting file as the input to the analysis above.

```sh
.venv/bin/python -m bench.ingestion.otlp_cpu --sweep --output otlp-cpu-sweep.json.gz
```

### How the sweep works

The [runner](../../bench/ingestion/otlp_cpu.py) starts four extra processes in every trial. Between zero and four perform arithmetic while the others sleep. The [analysis](../ingestion/compare_otlp_cpu.py) checks how many workers completed arithmetic and verifies that all four covered the measured window through the final reply.

Each arrival schedule runs once per worker count and tracking setting. We paired the two settings back to back and reversed which ran first at each count on successive schedules. Worker counts ran in these orders so every count averaged third place.

| Arrival schedule | Busy workers in replay order |
| --- | --- |
| 1 | 0, 4, 3, 2, 1 |
| 2 | 3, 2, 1, 0, 4 |
| 3 | 1, 4, 2, 0, 3 |

We apply the [same saturation rule](#read-the-measurements) to each trial. During cycles 2–8, 7,280 spans arrive. A trial saturates if clients receive acknowledgments for fewer than 6,916 spans, the unsent queue grows overall and it grows in at least five of seven intervals.

For each tracking setting, start at four workers and step down until fewer than two schedules saturate. The lowest count reached with a majority is the threshold. If fewer than two schedules saturate at four workers, the sweep reports no threshold.

### Where the queue starts growing

The first [sweep](otlp-cpu-sweep-busy.json.gz) ran alongside other CPU-intensive work and switched from battery to AC power. All 30 trials saturated. Even with zero busy workers, median host CPU use reached 99.7% and the median backlog grew by 2,334 spans. We kept the [trial data](cpu-sweep-busy.csv) and [chart](../ingestion/otlp-cpu-sweep-busy.png) separate because this run had no baseline that could keep up.

We repeated the same sweep on AC power after host CPU use averaged below 30% for 30 seconds. It measured 23.7% immediately before the run. In the [repeat](cpu-sweep.csv), median host CPU use during replay rose from 51.0% with zero workers to 71.5% with two and 85.6% with four. These values describe this ten-core Mac and workload.

At two workers the [threshold](../ingestion/backlog-680-spans.md#how-many-cpu-workers-cause-saturation) was the same for both tracking settings, but different schedules crossed it. All six queues grew in at least five of seven intervals. Two trials kept delivery above the cutoff despite a growing queue.

| Schedule | Tracking | Spans/s | Span p95 | Queue growth | Growing intervals | `ClientWrite` | Saturated |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | On | 642.4 | 1,162 ms | +393 | 7/7 | 21.3% | Yes |
| 1 | Off | 656.8 | 1,105 ms | +248 | 7/7 | 21.4% | No |
| 2 | On | 569.0 | 2,470 ms | +1,188 | 7/7 | 20.0% | Yes |
| 2 | Off | 576.4 | 2,278 ms | +1,115 | 7/7 | 22.1% | Yes |
| 3 | On | 665.2 | 667 ms | +147 | 5/7 | 23.4% | No |
| 3 | Off | 627.6 | 1,332 ms | +559 | 6/7 | 21.1% | Yes |

Compared with the matching zero-worker trials, median paired increases were 967 ms at p95, 476.5 queued spans and 4.32 percentage points of `ClientWrite`. The trial with the highest wait share at two workers also had the fastest delivery. Use queue growth and acknowledgments together to detect overload.

Each sweep verified 249,600 spans in 34,000 requests. All 3,840 traces per sweep matched the expected token and cost totals.

## Explain the backlog at two and three workers

Recompute the [six matched pairs](cpu-backlog.csv) from the [original sweep](otlp-cpu-sweep.json.gz) with the Python standard library. The chart uses the study environment.

```sh
python3 -m results.ingestion.compare_otlp_cpu_backlog results/otlp-sync/otlp-cpu-sweep.json.gz --output cpu-backlog.csv
.venv/bin/python -m results.ingestion.plot_otlp_cpu_backlog --input cpu-backlog.csv --output otlp-cpu-backlog.png
```

The [analysis](../ingestion/compare_otlp_cpu_backlog.py) validates all 30 trials, then matches two and three workers by arrival schedule and utility tracking. The first sweep on the [already busy host](cpu-sweep-busy.csv) stays separate. The 12 selected trials used identical batch membership, order, release times and payload sizes within each pair.

### Account for each queued span

Each of four clients sends one request at a time. We count starts from the beginning of encoding. A batch leaves the queue when its request starts and stays in flight until the HTTP reply. Across cycles 2–8, **queue growth equals spans released minus spans started**. We checked this identity against the two boundary snapshots in every trial.

For example, schedule 1 with tracking on released 7,280 spans both times. At two workers, 919 requests started with 6,887 spans, adding 393 spans to the queue. At three workers, 792 requests started with 5,929 spans, adding 1,351. The 127 fewer starts account for exactly 958 extra queued spans.

We clipped each start-to-reply interval to the measurement window. Together, the clients occupied at least 99.57% of the available 42.824 client-seconds in all 12 trials. The median paired increase in queue growth was 951 spans.

| Median across six trials per level | Two workers | Three workers |
| --- | ---: | ---: |
| Time clients spent on requests | 99.791% | 99.996% |
| Spans in requests started | 6,804 | 5,734 |
| Growth in spans waiting to start | 476 | 1,546 |
| Queue p95 | 1,170 ms | 3,209 ms |
| End-to-end p95 | 1,247 ms | 3,294 ms |

Queue p95 ranks the time each span waited between batch release and request start. We also followed the span at **end-to-end p95** in each trial. Across pairs its latency increased by a median 1,821 ms. Its time blocked behind prior replies increased by a median 1,778 ms. Different spans can set the two percentiles. Paired medians use differences within schedules and can differ from subtracting the columns above.

### Where each request took longer

We timed requests whose first span arrived in cycles 2–8, including replies during drain. The four clients had 42.8–44.0 ms per request to keep up. Mean request duration rose from 47.35 to 54.66 ms, giving each pair equal weight. The following changes are means of paired differences and add up before rounding.

| Part of the request | Extra time per request |
| --- | ---: |
| Driver SQL calls | 3.091 ms |
| Driver row fetching | 1.239 ms |
| Other driver calls, including commit and cursor close | 0.453 ms |
| Other server work | 1.953 ms |
| Encoding and HTTP outside the server timer | 0.569 ms |
| **Total** | **7.305 ms** |

The server timer runs from application entry to response start. It accounted for **92.2%** of the increase. SQL call counts matched within each pair. PostgreSQL also recorded more execution time per span upsert in all six pairs, a median increase of 96.6 µs per span. That counter covers the full replay, including warmup cycle and drain. It overlaps the driver measurements.

### What the database samples show

Each complete poll in cycles 2–8 counts once per category if any active backend matched. A poll can count in several categories. We retained empty polls in the denominator.

| Median share of polls | Two workers | Three workers | Higher in |
| --- | ---: | ---: | ---: |
| Waiting to send data (`ClientWrite`) | 21.32% | 21.00% | 2/6 |
| Any wait outside the Client category | 4.50% | 4.33% | 2/6 |
| I/O | 4.24% | 4.19% | 2/6 |
| Locks (`Lock` or `LWLock`) | 0.51% | 0.40% | 1/6 |
| File extension (`extend` or `DataFileExtend`) | 1.55% | 1.71% | 4/6 |

Median completed requests fell from 922.5 to 785 per window. Dividing each window’s `ClientWrite` poll count by completed requests gives **50.3 to 56.8 observations per 100 completions**. This rate rose in four pairs. A poll can catch several connections or repeatedly observe one wait. These samples cannot assign wait duration to a request or distinguish CPU scheduling delays from database execution.

The [original replay](../../bench/ingestion/otlp_arrivals.py) compared every stored span with its input. We rechecked recorded readback counts against the request contents and PostgreSQL upsert counts for 99,840 spans in 13,600 requests. Each of 1,536 traces returned 8,576 tokens and 0.5234375 in model cost.

## Compare SQL calls at two and three workers

Recompute the [query breakdown](cpu-sql.csv) from the [complete SQL recording](otlp-cpu-sql.json.gz) and [original sweep](otlp-cpu-sweep.json.gz). The analysis uses the Python standard library. Plotting uses the study environment.

```sh
python3 -m results.ingestion.compare_otlp_cpu_sql results/otlp-sync/otlp-cpu-sql.json.gz \
  --original results/otlp-sync/otlp-cpu-sweep.json.gz --output cpu-sql.csv
.venv/bin/python -m results.ingestion.plot_otlp_cpu_sql --input cpu-sql.csv --output otlp-cpu-sql.png
```

For a live run, use the [macOS setup](../ingestion/macos-disk-writes.md#reproduce-the-disk-measurements) on a test machine. The runner deliberately competes for CPU. Substitute the new report for the first file above.

```sh
.venv/bin/python -m bench.ingestion.otlp_cpu --sql --output otlp-cpu-sql.json.gz
```

### What the original recording can explain

The earlier [3.091 ms increase](#where-each-request-took-longer) is the mean change in SQL execute time per request across six pairs. The profiler saved every request’s SQL total and labeled individual calls lasting at least 10 ms. We subtracted the labeled calls from each request’s total.

| Contribution to the original increase | Change per request |
| --- | ---: |
| Span upserts lasting at least 10 ms | +1.697 ms |
| Other executes lasting at least 10 ms | +0.071 ms |
| All shorter executes combined | +1.323 ms |

An upsert could cross the cutoff between trials. The first row measures the change in time spent on slow upserts. Recovering the change for **all** upserts required another run.

### Match the driver to PostgreSQL

We held arrivals, batch membership, payload sizes and MLflow 3.18.0 fixed. We ran each schedule with PostgreSQL 14.19 utility tracking on and off. Each pair ran back to back, with two workers first in three pairs and three workers first in the other three. The repeat ran on battery after a 30-second host CPU reading of 26.9%. The original sweep ran on AC power. Host conditions, run order and recording overhead differed, so we report the runs separately.

- **Cycles 2–8** include every request whose first span arrived in the measurement window, even if the reply came later. Each worker level had 5,950 requests and 55,552 SQL executes. Driver time rose from 14.55 to 18.43 ms per request, increasing in all six pairs. The thread running the driver used 0.093 ms more CPU per request.
- **Full replay** includes cycle one and queue drain. We reset `pg_stat_statements` after connection warmup and read it before span verification. Each worker level had 6,800 requests and 63,488 executes. We compared driver and PostgreSQL times over this same set. Cursor declarations have a PostgreSQL counter only with utility tracking on. Later fetches, closes, connection checks and commits fall outside the execute timer.

For each type, we divided total time by all requests in the corresponding period, subtracted two workers from three, then averaged the six differences. The [analysis](../ingestion/compare_otlp_cpu_sql.py) checks each request’s execute count and duration, matched query counts and PostgreSQL counters. The [chart](../ingestion/otlp-cpu-sql.png) shows all 12 types.

| Full replay, per request | Driver change | PostgreSQL execution change |
| --- | ---: | ---: |
| Span upserts | +1.519 ms | +0.776 ms |
| Other ten comparable query types | +2.121 ms | +0.033 ms |
| **All eleven comparable types** | **+3.640 ms** | **+0.809 ms** |

The original PostgreSQL upsert counter rose by a similar 0.802 ms per request. Most of the gap between the two timers came from the other ten query types. Their combined driver time rose in all six pairs. The counters cannot isolate how much elapsed time went to planning, transferring results or waiting to run on a CPU.

### Which waits overlapped SQL calls?

We matched a poll only when it covered the same backend and fit entirely inside an execute call from cycles 2–8. The table counts each call once per category. A single call can appear in several rows.

| Calls with at least one matching observation | Two workers | Three workers |
| --- | ---: | ---: |
| Any backend state | 9,558 | 11,325 |
| Active wait outside the Client category | 334 | 402 |
| I/O | 282 | 347 |
| Lock or lightweight lock | 58 | 60 |
| File extension | 208 | 238 |
| `ClientWrite` | 0 | 0 |

Span upserts accounted for 333 of 334 and 398 of 402 calls with a sampled non-client wait. At a nominal 5 ms interval, polls covered just 17.2% and 20.4% of executes. Longer calls are easier to sample. These counts show overlap only. A brief wait can fall between polls, and the [earlier window-wide ClientWrite measurement](#what-the-database-samples-show) includes time outside execute calls.

Across the 12 new trials, the runner compared every stored span with its input. All 99,840 spans matched the exported payloads and PostgreSQL upsert row counts. Each of 1,536 traces returned 8,576 tokens and 0.5234375 in model cost.
