# PostgreSQL and S3 reads

**On Linux, a small trace took a median 3.13 ms to read from PostgreSQL and 7.03 ms from an S3 archive.** The archive path adds one HTTP `HEAD` and one `GET`. Skipping the `HEAD` saved about 23 ms per read when each request had 20 ms of added delay, but a single GET then needs its own recovery from interrupted downloads. Every run used an S3-compatible server on the same machine. [All ingestion studies](README.md)

## Reading traces from PostgreSQL and S3

On Linux, MLflow’s median `get_trace` latency rose from **3.13 to 7.03 ms** when a small span came from the archive. Adding 64 KiB of text moved the medians to **3.53 and 8.07 ms**. Both runners used stock MLflow 3.18.0, PostgreSQL 16.16 over a Unix socket, and a disk-backed rclone 1.73.5 S3-compatible endpoint over local HTTP. These are warm tracking-store calls with one reader on the same host as both services. WAN latency, TLS, and the MLflow REST server are outside this measurement.

![Linux median and 95th-percentile trace read latency for PostgreSQL and S3-compatible archive storage.](archive-reads.png)

Each cell gives **median / 95th percentile** in milliseconds. Each distribution contains 768 timed reads. The 95th percentile uses the nearest rank.

| Runner | Span | PostgreSQL (ms) | S3 archive (ms) |
| --- | --- | ---: | ---: |
| Linux x86-64 | Small | 3.13 / 3.50 | 7.03 / 7.53 |
| Linux x86-64 | +64 KiB | 3.53 / 3.85 | 8.07 / 8.72 |
| macOS arm64 | Small | 0.86 / 0.99 | 2.22 / 2.52 |
| macOS arm64 | +64 KiB | 1.02 / 1.18 | 2.40 / 2.76 |

A separate diagnostic read showed where the paths diverged. PostgreSQL served the complete trace in five SQL statements. The archive path used four SQL statements for metadata, then one HTTP `HEAD` and one `GET` for the span object. Both sizes and both hosts showed the same request counts. PostgreSQL stored 399 or 65,964 bytes of span JSON per trace. The corresponding S3 objects held 143 or 65,713 bytes of protobuf. [Linux samples and request counts](../archive-reads/linux.json.gz) · [macOS samples and request counts](../archive-reads/macos.json.gz) · [Linux benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46368593897/job/141679956628)

For each size, the runner wrote 128 completed single-span traces, cloned the database, then archived every trace in one copy. It warmed each route once per ID. In each of six timed rounds it shuffled the IDs and read the same ID from both copies back to back. Each route went first three times per ID. Only the `get_trace` call was timed. All **6,144 timed reads** matched the original span fields and trace headers, with the two archival routing tags checked against the expected location. The fixture also verified the exact S3 object keys and cleared database payloads. [Benchmark runner](../../bench/reads/archive_read_study.py) · [Readback and missing-object test](../../tests/reads/test_s3_read_fixture.py)

### Reproduce the read comparison

Run from the repository root with PostgreSQL’s `initdb`, `pg_ctl`, and `psql`, plus `rclone`, on your `PATH`. The runner creates a temporary PostgreSQL cluster and S3 endpoint with generated local credentials. [PostgreSQL setup](../../CONTRIBUTING.md#install-postgresql) · [rclone 1.73.5 downloads](https://downloads.rclone.org/v1.73.5/) · [rclone S3 server](https://rclone.org/commands/rclone_serve_s3/)

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-s3.txt
```

Run the PostgreSQL and S3 read comparison.

```sh
.venv/bin/python -m bench.reads.archive_read_study --traces 128 --rounds 6 --output archive-reads.json.gz
```

Optionally plot the saved results with Matplotlib.

```sh
.venv/bin/python results/ingestion/plot_archive_reads.py --input archive-reads.json.gz --output archive-reads.png
```

## Reading an archived trace with one S3 GET

**One S3 GET returned the same spans and saved about 23 ms per read on Linux with 20 ms of added delay per request.** For small spans, median read latency fell from 48.75 to 25.82 ms. With 64 KiB of extra text per span, it fell from 49.57 to 26.64 ms.

![Median MLflow read latency for stock and single-GET archive downloads at 0, 5 and 20 ms of added delay per S3 request.](single-get.png)

The table and chart show Linux x86-64 results. Each latency cell gives **median / 95th percentile** in milliseconds across 384 reads. Paired saving is the median of the stock time minus the single-GET time for the same trace in the same round.

| Extra text | Added delay | Stock (ms) | One GET (ms) | Paired saving |
| --- | ---: | ---: | ---: | ---: |
| Small | 0 ms | 6.18 / 15.67 | 4.26 / 18.01 | 1.90 ms |
| Small | 5 ms | 17.56 / 44.44 | 10.24 / 38.67 | 7.21 ms |
| Small | 20 ms | 48.75 / 93.41 | 25.82 / 64.11 | 22.84 ms |
| +64 KiB | 0 ms | 7.18 / 15.77 | 5.17 / 11.86 | 1.96 ms |
| +64 KiB | 5 ms | 18.61 / 31.87 | 11.24 / 25.55 | 7.33 ms |
| +64 KiB | 20 ms | 49.57 / 70.91 | 26.64 / 51.93 | 22.88 ms |

At zero added delay on Linux, the small-span median fell from 6.18 to 4.26 ms while the 95th percentile rose from 15.67 to 18.01 ms. On macOS arm64 the median paired saving at the 20 ms setting was 27.31 ms for small spans and 27.44 ms for larger spans. The median actual wait per request was 20.07 ms on Linux and 24.02–24.12 ms on macOS. [Linux samples and wire checks](../single-get/linux.json.gz) · [macOS samples and wire checks](../single-get/macos.json.gz) · [Linux benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46370118729/job/141684772873)

**Readback and missing objects.** All 9,216 timed reads matched the original trace headers, routing tags and span fields. We counted HTTP requests on every timed call. Stock issued one `HEAD` and one `GET`. The candidate issued one `GET`. We then deleted one known archive object per size on each host, leaving its database header in place. Stock received a 404 on `HEAD` and the candidate received a 404 on `GET`. Both returned the original header and zero spans. Restoring the exact bytes made both readers return the original span again. [Readback and HTTP checks](../../bench/reads/s3_read_fixture.py) · [Deletion and restoration](../../bench/reads/single_get_study.py)

**What changed.** Stock MLflow 3.18.0 downloads the archived protobuf through boto3’s managed transfer. The candidate streams one `GetObject` response into the same temporary file and uses MLflow’s existing parser. A malformed protobuf still raises MLflow’s corruption error. The measured objects were 143 and 65,713 bytes. For larger archives or unreliable connections, the stock downloader offers multipart transfers and retries after a response stream is interrupted. The candidate closes an interrupted response and passes the error to MLflow’s existing handler. [Candidate](../../bench/reads/single_get.py) · [Stream and parser tests](../../tests/reads/test_single_get.py) · [Boto3 transfer settings](https://boto3.amazonaws.com/v1/documentation/api/latest/reference/customizations/s3.html#boto3.s3.transfer.TransferConfig)

**Method.** Both readers used the same 64 archived trace IDs per size, a single reader, PostgreSQL 16.16 and a disk-backed rclone 1.73.5 endpoint on loopback. Each reader warmed every ID once. Across six shuffled rounds, each route went first three times per ID and the delay order rotated. The benchmark adds one fixed wait before each actual S3 HTTP attempt and records the elapsed wait. Timing covers the complete `get_trace` call. Verification runs afterward. The delay models request latency on a local link at its native bandwidth.

Run with the [same dependencies and rclone setup](#reproduce-the-read-comparison).

```sh
.venv/bin/python -m bench.reads.single_get_study --traces 64 --rounds 6 --delays-ms 0 5 20 --output single-get.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_single_get.py --input single-get.json.gz --output single-get.png
```

## Interrupted reads across the S3 multipart threshold

**Stock MLflow returned the complete span on all 192 interrupted reads across Linux and macOS. The single-GET reader returned the correct header and zero spans on all 192 first calls.** Every archive object was still present. A second `get_trace` call recovered the original span in every case. A single-GET replacement needs to recover from an interrupted response before MLflow handles the download error as missing data. [MLflow archive reader](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/artifact/artifact_repo.py#L531-L552)

![Linux median time to a complete span with clean downloads and after one interruption. The single-GET recovery includes the caller’s second read.](multipart-reads.png)

Linux median `get_trace` time in milliseconds, with 32 observations per cell. For the last column we sum the two calls for each trace before taking the median. The benchmark knows each trace has one span and retries an empty result immediately, with no backoff.

| Archive size | Stock clean | One GET clean | Stock after cut, full span | One GET after cut, empty | One GET with caller retry, full span |
| --- | ---: | ---: | ---: | ---: | ---: |
| 8 MiB − 1 byte | 92.34 | 90.03 | 100.48 | 11.06 | 100.90 |
| 8 MiB + 1 byte | 93.62 | 90.28 | 101.67 | 10.74 | 101.08 |
| 12 MiB | 131.25 | 132.98 | 142.03 | 11.14 | 144.45 |

Within one byte of the threshold, median recovery times differed by less than 0.6 ms on both hosts. At 12 MiB, stock returned the full span in 142.03 ms on Linux and 41.76 ms on macOS. The two single-GET calls took 144.45 and 47.71 ms respectively. The raw reports include per-call timings, 95th percentiles, request ranges and delivered bytes. [Linux samples](../multipart-reads/linux.json.gz) · [macOS samples](../multipart-reads/macos.json.gz) · [Linux benchmark run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46376052249/job/141703712287)

**What retried.** Below 8 MiB, stock sent a `HEAD` and a full `GET`, then repeated the full `GET` after interruption. For each of the two larger objects, stock sent a `HEAD` and two range GETs. It repeated only the interrupted first range. At 12 MiB the intact second range held 4 MiB and was fetched once. The single-GET reader made no automatic retry at any size. Its caller’s second request downloaded the whole object. Both paths delivered the object size plus 4 MiB when recovering from this cut. [Pinned transfer implementation](https://github.com/boto/s3transfer/blob/0.19.3/s3transfer/download.py)

**How we tested.** A local HTTP proxy forwarded a disk-backed rclone response, kept the original content length, and closed the connection after exactly 4 MiB of the first GET covering byte zero. Clean reads used the same proxy. We checked each response’s byte range and delivered length. There was no added delay. Each reader warmed four archived trace IDs per size, then read them across eight paired rounds with alternating reader and condition order. We timed only the tracking-store calls and checked the original header, routing tags and every span field afterward. These timings include the local proxy and protobuf parsing. [Benchmark](../../bench/reads/multipart_read_study.py) · [HTTP proxy](../../bench/reads/multipart_fault.py) · [Retry test](../../tests/reads/test_multipart_fault.py)

Run with the [read-comparison setup](#reproduce-the-read-comparison).

```sh
.venv/bin/python -m bench.reads.multipart_read_study --traces 4 --rounds 8 --output multipart-reads.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_multipart_reads.py --input multipart-reads.json.gz --output multipart-reads.png
```

## Recovering a single GET with checksum validation

**With 20 ms added per S3 request, the prototype read a clean 64 KiB archive in 26.72 ms on Linux, down from 49.68 ms for default MLflow (medians).** When the stream broke, the prototype returned the full span in the original call. The prototype streams the first GET with boto3’s default response checksum policy. If the response body ends early, it closes the stream and asks MLflow’s existing managed downloader to fetch the whole object into the same temporary file. The caller makes one `get_trace` call. [Prototype](../../bench/reads/single_get.py)

![Linux median latency for default MLflow, SDK GET-first and GET with managed fallback for clean and interrupted reads with 20 ms added per S3 request.](sdk-reads.png)

Linux medians in milliseconds. Each cell covers 24 complete reads. “SDK GET-first” is unmodified MLflow with `AWS_RESPONSE_CHECKSUM_VALIDATION=when_required`. On the pinned s3transfer 0.19.3 classic transfer path, that setting starts with an 8 MiB range GET and schedules any remaining ranges after the first completes. Default MLflow uses `when_supported`. [SDK implementation](https://github.com/boto/s3transfer/blob/0.19.3/s3transfer/download.py) · [AWS checksum settings](https://docs.aws.amazon.com/sdkref/latest/guide/feature-dataintegrity.html)

| Archive | Added delay per request | Download | Default MLflow | SDK GET-first | GET + fallback |
| --- | ---: | --- | ---: | ---: | ---: |
| 64 KiB | 0 ms | Clean | 7.67 | 6.10 | 5.28 |
| 64 KiB | 0 ms | Interrupted | 9.84 | 8.51 | 10.13 |
| 64 KiB | 20 ms | Clean | 49.68 | 27.70 | 26.72 |
| 64 KiB | 20 ms | Interrupted | 72.79 | 50.90 | 73.28 |
| 12 MiB | 0 ms | Clean | 153.53 | 151.37 | 147.78 |
| 12 MiB | 0 ms | Interrupted | 163.46 | 166.57 | 166.59 |
| 12 MiB | 20 ms | Clean | 190.76 | 192.99 | 168.54 |
| 12 MiB | 20 ms | Interrupted | 221.67 | 229.71 | 235.59 |

After a cut 4 MiB into a 12 MiB archive with 20 ms added per request, the fallback took 235.59 ms on Linux against 221.67 ms for default MLflow. The fallback had to restart the download, while default MLflow retried only the interrupted range. On macOS, clean 64 KiB medians at the same delay were 57.17 ms for default MLflow and 29.84 ms for the fallback. With no added delay on Linux, the fallback’s 64 KiB clean-read median fell to 5.28 ms but its 95th percentile reached 37.46 ms, versus 9.46 ms for default MLflow. [Linux samples](../sdk-reads/linux.json.gz) · [macOS samples](../sdk-reads/macos.json.gz) · [Linux benchmark](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/46607471864/job/142503845425)

**Can the reader detect a changed span?** In a separate untimed test we changed one byte of a 143-byte archived protobuf on rclone’s disk, keeping its stored CRC32 checksum. The changed name, `Ingestion-root`, still parsed. Default MLflow and the fallback prototype rejected that payload and returned the original header with zero spans. SDK GET-first returned the changed name. Restoring the byte restored the original span on all three paths. Deleting the object produced one HTTP 404 and zero spans for each reader. The corruption check covered a single-part object with a CRC32 checksum. [Integrity test](../../bench/reads/sdk_integrity.py)

**Reproduce the comparison.** Each runner used four trace IDs per size, six rounds and all six reader orders for each ID. A loopback proxy cut one response after 32 KiB or 4 MiB. The two hosts used a local disk-backed S3 service. The 20 ms condition added a wait to every actual S3 request, including retries. We timed the tracking-store call, then verified the original header, every span field, request ranges and byte counts. All 1,152 timed reads completed in one call, including 576 interrupted downloads. [Setup](#reproduce-the-read-comparison) · [Runner](../../bench/reads/sdk_read_study.py)

```sh
.venv/bin/python -m bench.reads.sdk_read_study --traces 4 --rounds 6 --output sdk-reads.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_sdk_reads.py --input sdk-reads.json.gz --output sdk-reads.png
```

The [archive read failures study](../archive-read-outcomes/README.md) follows these errors through the Python client, the tracking server and a batch containing a healthy trace.
