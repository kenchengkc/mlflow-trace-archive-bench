# SDK retries

**One malformed archive made MLflow’s Python client download a page of ten traces eight times and return none of them.** That took 80 S3 downloads. A prototype that reports the failed trace separately made 17 and delivered the nine healthy traces in its first response. [Archive read failures](README.md)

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

**Reproduce.** From the repository root, follow the [local setup](README.md#reproduce). Each trace contains one span with 64 KiB of extra text. The first command sets the retry delays to zero and compares the request counts at both retry budgets. The second measures one failing search with MLflow’s default delays and jitter. Each command uses stock clients and handlers, SQLite, and a loopback S3-compatible service.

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

Follow the [local setup](README.md#reproduce). The first command alternates which reader runs first over five paired rounds with retry delays set to zero. The second runs both readers with the default delays. Each trial checks the requested IDs, actual S3 HEAD/GET pairs, every returned span and header, order, and the IDs still in error.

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
