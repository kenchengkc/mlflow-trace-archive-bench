# Archive read failures

MLflow returned **HTTP 200 and zero spans** for both a deleted S3 object and an object whose checksum failed. When the object passed its checksum but contained invalid protobuf, the tracking server returned **HTTP 500** for the trace and for a batch that also contained a healthy trace.

The original archival review asked how to tell a missing file from other download failures across storage backends. We tested that question on MLflow 3.18.0 and upstream commit `2a94f49`, using the default S3 reader. [Upstream review discussion](https://github.com/mlflow/mlflow/pull/23136#discussion_r3229547353) · [Maintainer’s explanation](https://github.com/mlflow/mlflow/pull/23136#discussion_r3230034895)

## What callers see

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

The shared archive reader catches exceptions from the download and returns an empty span list. Both deletion and checksum failure produced the same warning saying the payload was missing. Protobuf parsing happens after that exception handler, so a parse error reaches the caller. [Upstream archive reader](https://github.com/mlflow/mlflow/blob/2a94f49e46455690835c46a54779416431b32024/mlflow/store/artifact/artifact_repo.py#L531-L552)

A small patch keeps the metadata fallback and reports the download exception class at warning level. In the checksum case the warning names `FlexibleChecksumError`. In the deletion case it names `ClientError`, a general SDK error whose HTTP status was independently verified as 404. The patch adds no raw exception message to the normal warning. All 50 read outcomes matched stock upstream after applying it. [Proposed patch and regression test](../../upstream/archive-download-warning.patch) · [Patched observations](with-warning-patch.json)

## Reproduce

From the repository root, install rclone on your path (the published run used 1.73.5) and run the commands below. The probe starts a temporary SQLite database, a disk-backed S3-compatible service and MLflow’s HTTP handlers on loopback. It checks five object states through two Python client connections and four REST operations. HTTP client retries are disabled for this probe so the first server failure is visible. [Study runner](../../archive_read_outcomes.py) · [Object checks](../../archive_read_states.py) · [rclone downloads](https://rclone.org/downloads/)

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-s3.txt
.venv/bin/python archive_read_outcomes.py --output archive-read-outcomes.json
```

To repeat the upstream and patched runs, fetch the tested revision into a temporary checkout. Both commands below use the same installed dependencies.

```sh
src=$(mktemp -d)
git -C "$src" init -q
git -C "$src" fetch -q --depth=1 https://github.com/mlflow/mlflow.git 2a94f49e46455690835c46a54779416431b32024
git -C "$src" checkout -q --detach FETCH_HEAD
PYTHONPATH="$src" .venv/bin/python archive_read_outcomes.py --output "$src/stock.json"
git -C "$src" apply "$PWD/upstream/archive-download-warning.patch"
PYTHONPATH="$src" .venv/bin/python archive_read_outcomes.py --output "$src/patched.json"
```
