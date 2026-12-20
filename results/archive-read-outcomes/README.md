# Archive read failures

MLflow can return a successful response with no spans or fail an entire batch because of one archive. We tested the default S3 reader on MLflow 3.18.0 and upstream commit `2a94f49`.

## What callers see

### HTTP 200 with zero spans

If you requested spans and expected data, fetch the archived object directly and read the full body with checksum validation enabled. MLflow gave the same [missing-payload warning](#why-the-warning-matters) for two different failures.

- **S3 returned 404 with `NoSuchKey`.** Check the archive key and whether the object was deleted.
- **S3 returned 200 but reading the body raised `FlexibleChecksumError`.** The object was present but failed its integrity check.

### HTTP 500 on a batch

If the server reports `INVALID_STATE`, check for an archive that passes its checksum but fails to decode. In our test, one malformed protobuf blocked every trace in the batch.

To list trace IDs without downloading spans, use your configured `MlflowClient` as `client` and set `experiment_id` to the experiment you searched. Keep any filters from the failed search.

```python
headers = client.search_traces(
    locations=[experiment_id],
    include_spans=False,
)
trace_ids = [
    trace.info.trace_id
    for trace in headers
]
```

This returns metadata only. In the [ten-trace retry test](#what-the-python-client-retries), the header search returned all ten IDs with **zero S3 downloads**. A full search exhausted seven retries, made **80 downloads** and returned no traces.

If you need spans, fetch a healthy ID separately with `client.get_trace(trace_id)` or [split the failed batch](#recovering-healthy-traces-from-a-failed-batch) to isolate the bad ID. Returning nine healthy traces in the first response required the [opt-in recovery prototype](#returning-healthy-traces-from-a-failed-batch).

### Read outcomes by object state

Each row changes one of two archived one-span traces. The healthy trace was readable on its own in every case. Metadata-only searches returned both trace headers throughout.

| Affected object | Direct S3 GET | Tracking server, single read | Tracking server, two-trace batch |
| --- | --- | --- | --- |
| Original or restored | 200, checksum and protobuf valid | 200, original span | 200, both original spans |
| Deleted | 404, `NoSuchKey` | 200, zero spans | 200, empty affected trace and full healthy trace |
| One byte changed on disk | 200, body read raises `FlexibleChecksumError` | 200, zero spans | 200, empty affected trace and full healthy trace |
| Invalid protobuf uploaded with a matching checksum | 200, body read succeeds | 500, `INVALID_STATE` | 500, `INVALID_STATE`, no records returned |

The Python client showed one more difference. On the malformed object, `MlflowClient.get_trace` raised `BAD_REQUEST` when connected directly to SQLite and `INVALID_STATE` over HTTP. A search with `include_spans=True` raised `INVALID_STATE` on both connections. With `include_spans=False`, both returned the headers. [Release observations](release.json) · [Upstream observations](upstream.json)

This leaves a batch API question for maintainers. When one archive cannot be decoded, should the batch fail as a unit, or should callers receive the healthy traces alongside a per-trace error? The healthy trace in this experiment was recoverable with a separate GET.

## Why the warning matters

The original archival review asked how to distinguish missing files from other download failures across storage backends. [Upstream review discussion](https://github.com/mlflow/mlflow/pull/23136#discussion_r3229547353) · [Maintainer’s explanation](https://github.com/mlflow/mlflow/pull/23136#discussion_r3230034895)

The shared archive reader catches exceptions from the download and returns an empty span list. Both deletion and checksum failure produced the same warning saying the payload was missing. Protobuf parsing happens after that exception handler, so a parse error reaches the caller. [Upstream archive reader](https://github.com/mlflow/mlflow/blob/2a94f49e46455690835c46a54779416431b32024/mlflow/store/artifact/artifact_repo.py#L531-L552)

A small patch keeps the metadata fallback and reports the download exception class at warning level. In the checksum case the warning names `FlexibleChecksumError`. In the deletion case it names `ClientError`, a general SDK error whose HTTP status was independently verified as 404. The patch adds no raw exception message to the normal warning. All 50 read outcomes matched stock upstream after applying it. [MLflow PR #28359](https://github.com/mlflow/mlflow/pull/28359) · [Patch and regression test](../../upstream/archive-download-warning.patch) · [Patched observations](with-warning-patch.json)

## Recovering healthy traces from a failed batch

**Both strategies recovered all 31 healthy traces and identified the malformed trace. Splitting cut tracking requests from 33 to 11 at every failure position.** The cost was repeated S3 reads. With the malformed trace last, splitting made 94 downloads and individual retries made 64.

![Tracking requests and S3 downloads for individual and bisected retries on a clean batch and three malformed-trace positions.](batch-recovery.png)

Each strategy starts with the same 32-ID batch. On HTTP 500 with MLflow error code `INVALID_STATE`, individual recovery issues one `get` per ID. Bisection tries both halves through `batchGet` and splits only a half that fails. A failed singleton identifies the ID. Both keep the caller’s order and propagate other errors. A successful response with zero spans stays a success, as in the deleted-object case above. [Recovery code](../../bench/reads/batch_recovery.py) · [Tests](../../tests/reads/test_batch_recovery.py)

| Malformed trace | Tracking requests, individual / split | S3 GETs, individual / split | Linux median ms, individual / split | macOS median ms, individual / split |
| --- | ---: | ---: | ---: | ---: |
| None | 1 / 1 | 32 / 32 | 163.78 / 163.83 | 67.10 / 66.29 |
| First (1) | 33 / 11 | 33 / 37 | 271.43 / 219.49 | 124.42 / 99.86 |
| Middle (17) | 33 / 11 | 49 / 53 | 340.20 / 288.03 | 139.27 / 127.69 |
| Last (32) | 33 / 11 | 64 / 94 | 401.85 / 462.85 | 184.96 / 196.05 |

The counts include the initial batch and exclude metadata discovery. Each S3 GET had a preceding HEAD. With the first trace malformed, neither strategy downloaded a healthy object twice. With the last trace malformed, individual recovery repeated **31** healthy downloads and bisection repeated **57**. Each failed batch returned no records, including the traces it had already downloaded.

Both runners showed the same tradeoff. Splitting was faster when the malformed trace came first or 17th. When it came last, individual retries finished sooner on both runners. These medians cover eight runs per strategy on each host using local S3-compatible storage. [Linux samples and per-request IDs](batch-recovery-linux.json.gz) · [macOS samples and per-request IDs](batch-recovery-macos.json.gz) · [Linux benchmark](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46819620412/job/143249799609)

**Reproduce.** We used stock MLflow 3.18.0, SQLite, a local tracking server and disk-backed S3-compatible storage. Each healthy trace contained one span with 64 KiB of extra text. We verified the initial archive traversal, placed one correctly checksummed malformed protobuf at position 1, 17 or 32, and alternated the strategies over eight timed pairs per case. Timing covers the failed batch and recovery through decoding the REST response. After timing, we checked all healthy headers and spans against their inputs, the exact failing ID, and returned order. Separate checks reversed the requested IDs and restored the original archive. [Benchmark](../../bench/reads/batch_recovery_study.py) · [Local setup](#reproduce)

```sh
.venv/bin/python -m bench.reads.batch_recovery_study --traces 32 --rounds 8 --output batch-recovery.json.gz
```

```sh
.venv/bin/python results/archive-read-outcomes/plot_batch_recovery.py --input batch-recovery.json.gz --output batch-recovery.png
```

## What the Python client retries

On stock MLflow 3.18.0, one call to `MlflowClient.search_traces(include_spans=True)` made **80 S3 downloads for a page of 10 traces** when the last archive contained malformed protobuf. The caller received `INVALID_STATE` after **246.02 seconds** on macOS with the stock retry delays. Nine archives were healthy. MLflow downloaded each of those eight times and returned none of them to the caller.

![Cumulative archive GETs at each completed batch response during a stock Python client search.](sdk-retries.png)

The table compares zero retries with the default budget of seven. Tracking counts include the initial metadata request.

| Python call | Tracking requests, 0 / 7 retries | S3 GETs, 0 / 7 retries | Caller received |
| --- | ---: | ---: | --- |
| Get the malformed trace | 2 / 9 | 1 / 8 | `INVALID_STATE` |
| Search with spans | 2 / 9 | 10 / 80 | `INVALID_STATE` |
| Search headers only | 1 / 1 | 0 / 0 | 10 headers |
| Search with spans, repair after first error | 2 / 3 | 10 / 20 | `INVALID_STATE` / 10 full traces |

The Python client fetches spans for up to 10 IDs per request by default. We placed the malformed object last in the observed download order. By the time the server returned HTTP 500, it had already read nine healthy objects. Each retry issued a new HEAD and GET for every object in that group. Both the clean and restored searches returned all 10 original headers and spans in order.

**What a retry can recover.** We restored the original object after the first failed batch. The server returned the same HTTP 500 with `INVALID_STATE`. The next attempt recovered all 10 traces in order. This gives maintainers two requirements to weigh for a batch API with per-trace errors. It could preserve the nine successful reads and let the caller retry the failed trace.

**Reproduce.** From the repository root, follow the [local setup](#reproduce). Each trace contains one span with 64 KiB of extra text. The first command sets the retry delays to zero and compares the request counts at both retry budgets. The second measures one failing search with MLflow’s default delays and jitter. Each command uses stock clients and handlers, SQLite, and a loopback S3-compatible service.

```sh
.venv/bin/python -m bench.reads.sdk_retry_study --traces 10 --output sdk-retries.json
```

```sh
.venv/bin/python -m bench.reads.sdk_retry_study --traces 10 --stock-delay --output sdk-retries-stock-delay.json
```

```sh
.venv/bin/python results/archive-read-outcomes/plot_sdk_retries.py --input sdk-retries-stock-delay.json --output sdk-retries.png
```

The request counts and SDK outcomes matched on the release on Linux and macOS, and on upstream commit [`ed38488`](https://github.com/mlflow/mlflow/commit/ed38488a077e6fb223a538d960df324f639cc2f3) using the release dependencies on macOS. Only the timed macOS run used the stock retry delays. [Linux observations](sdk-retries-linux.json.gz) · [macOS observations](sdk-retries-macos.json.gz) · [Upstream observations](sdk-retries-upstream.json.gz) · [Timed search](sdk-retries-stock-delay.json) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46916737656/job/143586711862) · [Study runner](../../bench/reads/sdk_retry_study.py)

MLflow preserves the server’s error after the last retry. [Upstream retry discussion](https://github.com/mlflow/mlflow/pull/27304) · [MLflow retry settings](https://github.com/mlflow/mlflow/blob/v3.18.0/mlflow/environment_variables.py#L234-L263)

## Returning healthy traces from a failed batch

The prototype returned nine complete traces in the first batch response and retried only the malformed archive. With the same seven-retry allowance, S3 downloads fell from **80 to 17**. When we repaired that object after the first attempt, the next request fetched just the repaired trace and completed the page in the original order.

![S3 downloads by stock MLflow and the opt-in reader for healthy, persistent, repaired and mixed-failure batches.](partial-batch.png)

The table lists stock first and the prototype second. The last column counts the IDs the prototype reported as malformed.

| Archive condition | S3 GETs | Full traces | Failed IDs |
| --- | ---: | ---: | ---: |
| All healthy | 10 / 10 | 10 / 10 | 0 |
| Last stays malformed | 80 / 17 | 0 / 9 | 1 |
| Last repaired after first attempt | 20 / 11 | 10 / 10 | 0 |
| 6th repaired, 10th stays malformed | 76 / 18 | 0 / 9 | 1 |

Both readers made the same number of tracking requests in each case. When two archives failed, stock stopped at the sixth on its first attempt. The prototype read through both failures, delivered eight healthy traces immediately, then delivered the repaired ninth trace. A caller can also stop after the first batch response. That used 10 downloads for the nine healthy traces in the single-failure case.

### Time until traces are usable

These are single persistent-failure runs on each host with the default retry delays and jitter. The first delivery time includes the metadata search, HTTP transfer, and decoding into Python trace objects. Stock returned zero full traces on both hosts. Waiting through every retry still took about four minutes with either reader.

| Runner | Nine healthy traces available, prototype | Stock search finished | Prototype retries finished |
| --- | ---: | ---: | ---: |
| Linux | 96.0 ms | 246.0 s | 246.1 s |
| macOS | 64.5 ms | 246.5 s | 246.1 s |

With delays disabled and the last archive repaired, the Linux prototype delivered nine traces at 102.8 ms and all ten at 117.7 ms. Stock delivered all ten at 163.3 ms. These are medians across five trials per reader.

Returning healthy spans costs response bandwidth. On Linux, the persistent case sent **590.0 KiB** of tracking response bodies with the prototype and **6.4 KiB** with stock, including metadata. The prototype delivered nine spans with 64 KiB of extra text each. Median clean search time across five runs was 102.2 ms for stock and 102.9 ms for the prototype. The prototype reserializes the stock JSON to add the per-trace errors.

### Run the comparison

Follow the [local setup](#reproduce). The first command alternates which reader runs first over five paired rounds with retry delays set to zero. The second runs both readers with the default delays. Each trial checks the requested IDs, actual S3 HEAD/GET pairs, every returned span and header, order, and the IDs still in error.

```sh
.venv/bin/python -m bench.reads.partial_batch_study --traces 10 --rounds 5 --output partial-batch.json.gz
```

```sh
.venv/bin/python -m bench.reads.partial_batch_study --traces 10 --stock-delay --output partial-batch-timed.json.gz
```

```sh
.venv/bin/python results/archive-read-outcomes/plot_partial_batches.py --input partial-batch.json.gz --output partial-batch.png
```

The opt-in runs inside the benchmark’s local MLflow server. The response keeps healthy records in `traces` and maps each failed ID to `INVALID_STATE` in `trace_errors` only when an archived protobuf fails to decode. The client yields those results before its next retry. Request-wide errors propagate to the caller. A separate PostgreSQL test mixes live and archived traces in one batch, verifies identical SQL for a healthy request, and reads full traces on both sides of a damaged archive. [Server adapter](../../bench/reads/partial_batch_api.py) · [Progressive client](../../bench/reads/partial_batch_client.py) · [PostgreSQL test](../../tests/reads/test_partial_batch_mixed_storage.py)

The comparison ran on MLflow 3.18.0 with SQLite and disk-backed S3 on Linux and macOS. An additional pass on upstream commit `ed38488` matched the request counts and readback. [Linux workflow](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46934084853/job/143650792780) · [Upstream revision](https://github.com/mlflow/mlflow/commit/ed38488a077e6fb223a538d960df324f639cc2f3) · [Linux trials](partial-batch-linux.json.gz) · [macOS trials](partial-batch-macos.json.gz) · [Linux default delays](partial-batch-timed-linux.json.gz) · [macOS default delays](partial-batch-timed-macos.json.gz) · [Upstream trials](partial-batch-upstream.json.gz)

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

Each ID gets up to seven retries, counting split probes. We disabled retry delays and jitter for these timings. Each host ran all six reader orders on MLflow 3.18.0, SQLite, and local S3-compatible storage. Each trace had one span with 64 KiB of extra text. We checked every delivered header and span, the order at each update, and the final IDs. Clean and restored searches returned all 11 traces with 11 downloads. [Local setup](#reproduce) · [Readers](../../bench/reads/boundary_readers.py) · [Verification](../../bench/reads/boundary_checks.py)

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

## Reproduce

From the repository root, install rclone on your path (the published run used 1.73.5) and run the commands below. The probe starts a temporary SQLite database, a disk-backed S3-compatible service and MLflow’s HTTP handlers on loopback. It checks five object states through two Python client connections and four REST operations. HTTP client retries are disabled for this probe so the first server failure is visible. [Study runner](../../bench/reads/archive_read_outcomes.py) · [Object checks](../../bench/reads/archive_read_states.py) · [rclone downloads](https://rclone.org/downloads/)

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-s3.txt
```

Run the five object checks against the installed MLflow release.

```sh
.venv/bin/python -m bench.reads.archive_read_outcomes --output archive-read-outcomes.json
```

To repeat the upstream and patched runs, fetch the tested revision into a temporary checkout. Both commands below use the same installed dependencies.

```sh
src=$(mktemp -d)
git -C "$src" init -q
git -C "$src" fetch -q --depth=1 https://github.com/mlflow/mlflow.git 2a94f49e46455690835c46a54779416431b32024
git -C "$src" checkout -q --detach FETCH_HEAD
PYTHONPATH="$src" .venv/bin/python -m bench.reads.archive_read_outcomes --output "$src/stock.json"
git -C "$src" apply "$PWD/upstream/archive-download-warning.patch"
PYTHONPATH="$src" .venv/bin/python -m bench.reads.archive_read_outcomes --output "$src/patched.json"
```
