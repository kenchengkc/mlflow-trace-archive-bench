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
