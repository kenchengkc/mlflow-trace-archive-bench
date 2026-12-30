# Retry delays and repairs

**Splitting a failed batch immediately cut the wait for ten healthy traces from 29.75 s to 274.7 ms, but the client then ran out of retries sooner.** It missed all eight repairs made 20 seconds into a search. A server prototype that names the failed trace delivered the healthy traces in 121.6 ms and recovered every repair. The three times are single Linux runs with trace 10 malformed. [Archive read failures](README.md)

## Recovering across the 10-trace batch boundary

MLflow’s Python client fetched the first ten traces together and the eleventh separately. **Keeping successful batches was enough to recover all ten healthy traces when trace 11 failed.** When trace 10 failed, the client had to split the first batch to find it. The server prototype identified the failed ID in its first batch response and avoided 16 repeat downloads of healthy archives.

![S3 downloads when trace 10 or 11 stays malformed, with repeat reads separated by healthy and malformed ID.](batch-boundary.png)

### When the archive stays malformed

The table shows Linux medians from six trials with retry delays disabled. Timing starts before metadata search and ends when the caller receives decoded traces. With trace 10 malformed, the client first returned trace 11 alone. The server prototype first returned traces 1 through 9.

| Fault | Reader | First traces | All 10 |
| ---: | --- | ---: | ---: |
| 10th | Stock | None | — |
| 10th | Client | 1 at 61.2 ms | 189.9 ms |
| 10th | Server | 9 at 75.9 ms | 88.1 ms |
| 11th | Stock | None | — |
| 11th | Client | 10 at 77.2 ms | 77.2 ms |
| 11th | Server | 10 at 78.2 ms | 78.2 ms |

Stock raised `INVALID_STATE` in both cases. Both recovery readers delivered ten healthy traces and identified the exact failed ID. At position 10, stock repeated **63** healthy downloads, the client repeated **16**, and the server prototype repeated **0**. They made 10, 14, and 10 tracking requests, respectively, including metadata. At position 11, all three made 10 tracking requests and 18 S3 GETs. The seven extra GETs read only the malformed archive.

On macOS, with trace 10 malformed, the median time to all ten healthy traces was 77.1 ms for the client and 37.3 ms for the server prototype. With trace 11 malformed, the corresponding medians were 35.9 ms and 36.9 ms.

### When the archive is repaired

We restored the original bytes after the first batch attempt that read the malformed object. **All three readers returned all 11 traces in search order.** The table shows Linux median milliseconds to the first usable result and to the full page, in that order.

| Reader | 10th repaired | 11th repaired |
| --- | ---: | ---: |
| Stock | 137.2 / 137.2 | 98.7 / 98.7 |
| Client only | 63.6 / 139.3 | 77.2 / 97.5 |
| Server prototype | 77.3 / 99.4 | 78.5 / 98.9 |

At position 10, stock and the client each used 21 S3 GETs, including nine repeat downloads of healthy archives. The server prototype used 12 GETs and reread only the repaired ID. At position 11, every reader used 12 GETs.

### Run the boundary study

The stock Python client schedules its own batch requests. Both recovery readers request the two groups in sequence before retrying. The client uses ordinary `batchGet` responses and splits a group only after HTTP 500 with `INVALID_STATE`. A failed single-ID request identifies the affected trace. The error code alone cannot confirm the cause. The server prototype checks the underlying protobuf decoding exception before reporting a per-trace error.

Each ID gets up to seven retries, counting split probes. We disabled retry delays and jitter for these timings. Each host ran all six reader orders on MLflow 3.18.0, SQLite, and local S3-compatible storage. Each trace had one span with 64 KiB of extra text. We checked every delivered header and span, the order at each update, and the final IDs. Clean and restored searches returned all 11 traces with 11 downloads. [Local setup](README.md#reproduce) · [Readers](../../bench/reads/boundary_readers.py) · [Verification](../../bench/reads/boundary_checks.py)

```sh
.venv/bin/python -m bench.reads.batch_boundary_study --rounds 6 --output batch-boundary.json.gz
```

```sh
.venv/bin/python results/archive-read-outcomes/plot_boundary.py --input batch-boundary.json.gz --output batch-boundary.png
```

Request counts and outcomes matched across 216 trials on Linux and macOS. [Linux trials](batch-boundary-linux.json.gz) · [macOS trials](batch-boundary-macos.json.gz) · [Linux workflow](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/47409786368/job/145309906874) · [Study runner](../../bench/reads/batch_boundary_study.py)

## Recovery with default retry delays

When trace 10 stayed malformed, client-only recovery took **29.15 s** to return all ten healthy traces on Linux. The server prototype took **149.9 ms**. When trace 11 failed in its own batch, both recovery readers returned ten healthy traces before any retry wait. Stock MLflow returned none.

### Persistent failure

Times start before metadata search. Each row is one Linux run. The first result includes decoded spans. Repeat downloads count S3 GETs beyond the first read of each archive.

| Fault | Reader | First result | All 10 |
| ---: | --- | ---: | ---: |
| 10th | Stock | None | — |
| 10th | Client | 1 at 87.5 ms | 29.15 s |
| 10th | Server | 9 at 131.9 ms | 149.9 ms |
| 11th | Stock | None | — |
| 11th | Client | 10 at 116.9 ms | 116.9 ms |
| 11th | Server | 10 at 106.1 ms | 106.1 ms |

The client split the failed batch into smaller groups. It delivered six traces by 141 ms, eight by 4.21 s, nine by 12.60 s and ten by 29.15 s. In the same Linux job without retry delays, the six-trial median for all ten was 271.2 ms. The server identified the failed ID in its first response, so it could return the healthy traces before retrying. On macOS, the client took 29.71 s and the server took 47.9 ms.

All three readers exhausted seven retries in **245.7–248.5 s** across both hosts. Stock raised `INVALID_STATE`. Both recovery readers kept the ten traces and reported the failed ID. Download counts matched the [no-delay chart](#recovering-across-the-10-trace-batch-boundary).

| Fault | Reader | GETs | Repeats | Healthy repeats |
| ---: | --- | ---: | ---: | ---: |
| 10th | Stock | 81 | 70 | 63 |
| 10th | Client | 34 | 23 | 16 |
| 10th | Server | 18 | 7 | 0 |
| 11th | All three | 18 | 7 | 0 |

### Full recovery after repair

We restored the original object after its first or third failed read. **Every reader returned all 11 traces in search order with matching headers and spans.** The table shows time from search start to the full page on Linux. First-read repair uses six-trial medians. Third-read repair uses one run per row.

| Fault | Reader | After 1 read | After 3 reads |
| ---: | --- | ---: | ---: |
| 10th | Stock | 202.2 ms | 12.88 s |
| 10th | Client | 202.8 ms | 13.21 s |
| 10th | Server | 142.5 ms | 13.80 s |
| 11th | Stock | 138.1 ms | 12.70 s |
| 11th | Client | 136.7 ms | 13.13 s |
| 11th | Server | 137.2 ms | 13.88 s |

With third-read repair at position 10, the client first delivered one trace at 84.9 ms. The server delivered nine at 103.2 ms and all ten healthy traces by 119.7 ms. At position 11, the client delivered ten at 105.7 ms and the server at 111.8 ms. Stock returned nothing until the full page was ready.

With third-read repair at position 10, stock, client and server repeated 27, 15 and zero healthy downloads, respectively. With first-read repair those counts were nine, nine and zero. At position 11 no reader repeated a healthy download. Each reader downloaded the affected ID once more after repair.

### Reproduce the delayed runs

MLflow 3.18.0 defaults to seven retries, a backoff factor of 2 and up to one second of random jitter. The first retry is immediate. Subsequent waits start at 4, 8, 16, 32 and 64 seconds plus jitter, then reach the 120-second cap. Third-read repair incurs the 4- and 8-second waits. Jitter makes small differences in full-page times unreliable.

Stock uses the SDK's HTTP retries. The experimental readers disable automatic HTTP retries and use the same delay policy. The client waits once per level of splitting, so the two halves of a failed group share a wait. The server prototype retries only the failed ID. These timings apply to that client strategy and local S3-compatible storage.

```sh
.venv/bin/python -m bench.reads.batch_boundary_study --stock-delay --output batch-boundary-timed.json.gz
```

Allow about 26 minutes per host. Each host ran 84 trials with default delays and 108 without delays on the same 11-trace workload. Clean, restored and first-read repair cases covered all six reader orders. [Linux delays](boundary-delays-linux.json.gz) · [macOS delays](boundary-delays-macos.json.gz) · [Linux control](boundary-control-linux.json.gz) · [macOS control](boundary-control-macos.json.gz) · [Linux workflow](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/47414755434/job/145327403705)

## Splitting failed batches immediately

When trace 10 stayed malformed, splitting immediately cut the Linux wait for all ten healthy traces from **29.75 s to 274.7 ms**. Both clients repeated 16 healthy downloads. Only the server prototype avoided those repeats. The immediate client also stopped retrying after **13.25 s**, so a later repair would require a new search.

![Time to deliver ten healthy traces and to exhaust retries when trace 10 stays malformed. Stock returns no traces.](immediate.png)

### What the client changes

Both clients keep successful batches and split a group in half after HTTP 500 with `INVALID_STATE`. The [immediate client](../../bench/reads/boundary_readers.py) tries both halves without waiting. Once an ID fails on its own, it starts MLflow’s delay schedule using only the retries left for that ID. The error code alone cannot establish that an archive is malformed.

For trace 10, the failed group shrank from 10 IDs to 5, 3, 2 and 1. Those probes used four of seven retries. The three remaining retries waited zero, four and eight seconds, with jitter on the last two. This sends requests closer together and shortens the time available for repair. Trace 11 started alone and kept the full retry schedule.

### Healthy traces and repeat downloads

Each row shows one Linux search with trace 10 persistently malformed. Times start before metadata search. The first result counts traces with decoded spans. GETs count S3 downloads, including repeats.

| Reader | First result | All 10 | GETs |
| --- | ---: | ---: | ---: |
| Stock | None | — | 81 |
| Delayed | 1 at 88.3 ms | 29.75 s | 34 |
| Immediate | 1 at 95.4 ms | 274.7 ms | 34 |
| Server | 9 at 105.8 ms | 121.6 ms | 18 |

All four downloaded the malformed archive eight times. Stock repeated 63 healthy downloads, each split client repeated 16 and the server repeated zero. On macOS, all ten healthy traces arrived in 29.80 s with delayed splits, 103.2 ms with immediate splits and 46.4 ms with the server prototype.

With **trace 11** malformed, all four made 18 GETs with zero healthy repeats. The delayed client, immediate client and server delivered all ten healthy traces together at 112.6, 281.6 and 111.7 ms on Linux. No split occurred. Those single-run differences preceded any retry wait. Stock raised `INVALID_STATE` without returning traces at either position.

### Ordered recovery after repair

All four readers returned **all 11 traces in search order with matching headers and spans** after repair. We restored the object after its first or third failed read. The immediate client reached the third read sooner, so this comparison does **not** measure recovery from an outage of fixed duration.

The table shows Linux time from search start to the full page with trace 10 repaired. Healthy repeats are counts for first-read and third-read repair, respectively.

| Reader | First read | Third read | Repeats |
| --- | ---: | ---: | ---: |
| Stock | 191.9 ms | 12.95 s | 9 / 27 |
| Delayed | 196.5 ms | 13.56 s | 9 / 15 |
| Immediate | 194.7 ms | 269.8 ms | 9 / 15 |
| Server | 139.0 ms | 13.12 s | 0 / 0 |

With trace 11 repaired, all four recovered the full page in 136.2–139.9 ms after the first failed read and 12.69–14.05 s after the third. None repeated a healthy download.

### Run the four-reader comparison

```sh
.venv/bin/python -m bench.reads.batch_boundary_study --immediate --stock-delay --rounds 24 --output immediate.json.gz
```

```sh
.venv/bin/python results/archive-read-outcomes/plot_immediate.py --input immediate.json.gz --output immediate.png
```

Allow about 32 minutes. Each host ran 400 searches on MLflow 3.18.0 with SQLite, local S3-compatible storage and 11 one-span traces with 64 KiB of extra text per span. Clean, restored and first-read repair cases covered all 24 reader orders. First-read repair times are medians. Persistent and third-read repair cases ran once per reader and position on each host. Download counts and ordered results matched across hosts. [Linux trials](immediate-linux.json.gz) · [macOS trials](immediate-macos.json.gz) · [Linux workflow](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/47427070763/job/145370276930)

## Repairs at 5 and 20 seconds

**Immediate splitting missed all eight repairs of trace 10 at 20 seconds.** It delivered the ten healthy traces, then exhausted its retries after 12.51–13.73 s. The server prototype recovered every repair without repeating a healthy download. All four readers recovered trace 11 at both deadlines.

### Time to the full page

The table gives median seconds from search start to all 11 decoded traces. Each cell covers eight searches, four on Linux and four on macOS. A miss means the original search ended without the repaired trace. In **120 of 128 searches**, the full page matched the original order, headers and spans.

| Fault | Reader | Repair at 5 s | At 20 s |
| ---: | --- | ---: | ---: |
| 10th | Stock | 12.95 | 29.73 |
| 10th | Delayed | 13.16 | 29.71 |
| 10th | Immediate | 12.53 | 8 misses |
| 10th | Server | 13.23 | 29.68 |
| 11th | Stock | 12.71 | 29.81 |
| 11th | Delayed | 12.86 | 29.50 |
| 11th | Immediate | 13.28 | 29.80 |
| 11th | Server | 12.99 | 29.83 |

At 5 s, the repair fell close to a retry. Nine searches recovered at 5.02–5.19 s and the other 55 at 12.33–13.92 s. At 20 s, successful searches waited another 8.58–10.81 s after the write finished. Each marker below shows one successful Linux search.

![Full-page recovery times on Linux. Immediate splitting missed all four 20-second repairs of trace 10.](clock-repairs.png)

### Repeat downloads

For trace 10, each cell lists **all repeats / healthy repeats** per search. Add 11 first reads for total S3 GETs. Ranges show the observed minimum and maximum across both hosts.

| Reader | Repair at 5 s | At 20 s |
| --- | ---: | ---: |
| Stock | 20–30 / 18–27 | 40 / 36 |
| Delayed | 15–18 / 13–15 | 20 / 16 |
| Immediate | 22–23 / 16 | 23 / 16 |
| Server | 3 / 0 | 4 / 0 |

The immediate client spent four of seven retries splitting the first batch, then started the delay schedule with three retries left. In the missed searches, it still delivered all ten healthy traces within 235 ms. Trace 11 started alone, so no split used up retries. At that position, only the affected archive was downloaded again. It accounted for two or three repeats at 5 s and four at 20 s.

### Verify the repair independently

A background worker restored the original object 5 or 20 seconds after the search clock started, even if the reader had stopped. All writes finished within 18 ms of their target. Three batch requests overlapped a write. We used the response to determine which version the reader saw.

After each miss, a fresh stock search with retries disabled returned all 11 traces in order with matching headers and spans **before fixture cleanup**. Its 11 downloads and elapsed time are excluded from the original search. The raw trials include both searches and the actual write times.

```sh
.venv/bin/python -m bench.reads.batch_boundary_study --timed-repair --output timed-repair.json.gz
```

```sh
.venv/bin/python results/archive-read-outcomes/plot_clock_repairs.py --input timed-repair.json.gz --output clock-repairs.png
```

Allow about 23 minutes per host. The [four readers](#splitting-failed-batches-immediately) rotated through every run position with MLflow 3.18.0, default retry delays, SQLite and local S3-compatible storage. Each of the 11 traces had one span with 64 KiB of extra text. [Linux trials](clock-linux.json.gz) · [macOS trials](clock-macos.json.gz) · [Linux workflow](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/47438050180/job/145408203192)
