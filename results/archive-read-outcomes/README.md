# Archive read failures

**MLflow can return a successful response with no spans or fail an entire batch because of one archive.** We tested the default S3 reader on MLflow 3.18.0 and upstream commit `2a94f49`. Two more pages cover [what the Python client retries](sdk-retries.md) and [how retry delays affect recovery](retry-timing.md).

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

This returns metadata only. In the [ten-trace retry test](sdk-retries.md#what-the-python-client-retries), the header search returned all ten IDs with **zero S3 downloads**. A full search exhausted seven retries, made **80 downloads** and returned no traces.

If you need spans, fetch a healthy ID separately with `client.get_trace(trace_id)` or [split the failed batch](#recovering-healthy-traces-from-a-failed-batch) to isolate the bad ID. Returning nine healthy traces in the first response required the [opt-in recovery prototype](sdk-retries.md#returning-healthy-traces-from-a-failed-batch).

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

## Retries and repairs

These sections moved to their own pages. Links to them still work from here.

- **[SDK retries](sdk-retries.md).** <a id="what-the-python-client-retries"></a>[What the Python client retries](sdk-retries.md#what-the-python-client-retries) · <a id="returning-healthy-traces-from-a-failed-batch"></a>[Returning healthy traces from a failed batch](sdk-retries.md#returning-healthy-traces-from-a-failed-batch) · <a id="time-until-traces-are-usable"></a>[Time until traces are usable](sdk-retries.md#time-until-traces-are-usable) · <a id="run-the-comparison"></a>[Run the comparison](sdk-retries.md#run-the-comparison)
- **[Retry delays and repairs](retry-timing.md).** <a id="recovering-across-the-10-trace-batch-boundary"></a>[Recovering across the 10-trace batch boundary](retry-timing.md#recovering-across-the-10-trace-batch-boundary) · <a id="when-the-archive-stays-malformed"></a>[When the archive stays malformed](retry-timing.md#when-the-archive-stays-malformed) · <a id="when-the-archive-is-repaired"></a>[When the archive is repaired](retry-timing.md#when-the-archive-is-repaired) · <a id="run-the-boundary-study"></a>[Run the boundary study](retry-timing.md#run-the-boundary-study) · <a id="recovery-with-default-retry-delays"></a>[Recovery with default retry delays](retry-timing.md#recovery-with-default-retry-delays) · <a id="persistent-failure"></a>[Persistent failure](retry-timing.md#persistent-failure) · <a id="full-recovery-after-repair"></a>[Full recovery after repair](retry-timing.md#full-recovery-after-repair) · <a id="reproduce-the-delayed-runs"></a>[Reproduce the delayed runs](retry-timing.md#reproduce-the-delayed-runs) · <a id="splitting-failed-batches-immediately"></a>[Splitting failed batches immediately](retry-timing.md#splitting-failed-batches-immediately) · <a id="what-the-client-changes"></a>[What the client changes](retry-timing.md#what-the-client-changes) · <a id="healthy-traces-and-repeat-downloads"></a>[Healthy traces and repeat downloads](retry-timing.md#healthy-traces-and-repeat-downloads) · <a id="ordered-recovery-after-repair"></a>[Ordered recovery after repair](retry-timing.md#ordered-recovery-after-repair) · <a id="run-the-four-reader-comparison"></a>[Run the four-reader comparison](retry-timing.md#run-the-four-reader-comparison) · <a id="repairs-at-5-and-20-seconds"></a>[Repairs at 5 and 20 seconds](retry-timing.md#repairs-at-5-and-20-seconds) · <a id="time-to-the-full-page"></a>[Time to the full page](retry-timing.md#time-to-the-full-page) · <a id="repeat-downloads"></a>[Repeat downloads](retry-timing.md#repeat-downloads) · <a id="verify-the-repair-independently"></a>[Verify the repair independently](retry-timing.md#verify-the-repair-independently)
