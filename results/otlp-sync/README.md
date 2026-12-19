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

The published replay ran without administrator privileges. On a Mac where you can run [Apple’s file activity tracer](https://developer.apple.com/library/archive/documentation/Performance/Conceptual/FileSystem/Articles/FileSystemCalls.html), this optional command observes PID 1 for 65 seconds. It prints only exact `sync` calls. Run it in a separate terminal during ingestion. Keep the replay itself unprivileged.

```sh
sudo /usr/bin/fs_usage -w -f filesys -t 65 1 | awk '$2 == "sync" { print $1, $2, $NF }'
```

The suffix after the process name is a thread ID. The final `1` in the command selects PID 1. An empty result leaves the caller unconfirmed. A file-specific `fsync` or a database checkpoint does not establish a system-wide call.
