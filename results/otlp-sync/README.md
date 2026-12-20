# Identifying the periodic sync scheduler

The [ingestion study](../ingestion/README.md#who-schedules-the-30-second-writeback) compares writes on two filesystems with PostgreSQL extension locks. The experiment ran on macOS 26.4, build 25E246. PID 1 was `/sbin/launchd` from `libxpc_executables-3102.100.102~70`.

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

To collect a new trace, follow the [macOS disk study setup](../ingestion/README.md#reproduce-the-disk-measurements). Use a test machine where you can run [Apple’s file activity tracer](https://developer.apple.com/library/archive/documentation/Performance/Conceptual/FileSystem/Articles/FileSystemCalls.html). The replay issues system-wide syncs for calibration. Only `fs_usage` runs with administrator privileges. Run these commands in the same terminal from the repository root.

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

Two earlier control polls saw an `extend` wait, but the following lock snapshots showed no queue on the span TOAST file. During sync, 235 paired activity and lock samples identified slow queues. Counting each backend and write start time once yielded [20 distinct slow writes](../ingestion/README.md#direct-tracing-of-launchd-sync-calls).

## Schedule a sync during ingestion

The [timed experiment](../ingestion/README.md#timed-syncs-and-matched-controls) changes one thing within each pair. A timer thread either calls `os.sync()` once or wakes and returns. Four clients send the same scheduled batches to stock MLflow in each trial. Each trial starts with a new PostgreSQL cluster and a 4 GiB write-ahead log limit to reduce checkpoint interference.

Use the [macOS disk study setup](../ingestion/README.md#reproduce-the-disk-measurements) on a test machine. A system-wide flush can slow unrelated work. This experiment needs no administrator privileges. Use `--pairs 1` for a short check at both rates.

```sh
.venv/bin/python -m bench.ingestion.otlp_timed_sync --output otlp-timed-sync.json.gz
python3 -m results.ingestion.compare_otlp_timed_sync otlp-timed-sync.json.gz
.venv/bin/python -m results.ingestion.plot_otlp_timed_sync --input otlp-timed-sync.json.gz --output otlp-timed-sync.png
```

### Match the workload

Each rate gets 12 pairs. Three arrival schedules repeat four times each. We randomly choose which arm runs first for each schedule and reverse that order on its next use. Both arms replay eight cycles. The timer targets the first burst of cycle seven, 11.143 seconds after the start at 560 spans/s and 9.176 seconds at 680 spans/s.

### Measure the effect

- **Latency** runs from scheduled span arrival to HTTP acknowledgment. We include arrivals in the first second starting at the planned burst, even when the timer wakes late or the acknowledgment falls outside that second. The longer comparison includes cycles two through eight. Each paired change subtracts the control p95 from its matching sync p95 before taking the median.
- **Extension waits** use the fraction of complete PostgreSQL activity polls with at least one `extend` waiter. Polls target a 5 ms interval and can miss short waits. The [slow queue check](../ingestion/README.md#direct-tracing-of-launchd-sync-calls) also requires a matching lock holder and waiter on the TOAST file. We repeat the check within each measured sync interval and the same time offsets in its control.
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
