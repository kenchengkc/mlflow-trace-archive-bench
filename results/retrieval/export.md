# Export retrieval evidence from a live MLflow server

A better average can hide a query that lost its only useful document.
Export two finished runs against the same query roster, then compare
their ranked document revisions. The reader checks every expected
query before publishing either run's file. It works with both active
storage and archived spans.

To start with a running application, [trace a real retrieval pipeline](live.md)
on a local server. The example uses public questions and checks the
retrieved documents against the original application responses.

## Read an existing run

Use Python 3.11+ in a trusted environment. This path needs read access
to your HTTP(S) tracking server. The exporter calls the public Python
client and makes no changes to your run. Tested on open-source MLflow
3.18.0 with PostgreSQL.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-driver.txt
```

Provide the roster independently of the traces. Keep the original
query IDs and application cutoffs used by your evaluation. Existing
[Revision Index queries](https://github.com/kenchengkc/temporal-correctness/blob/main/docs/retrieval.md#input-contract)
work directly. The exporter reads just these fields from each JSONL row.

```json
{"id":"q1","cutoff":1700000000123456789}
```

Set `MLFLOW_TRACKING_URI` to your server URL, using your usual SDK
authentication outside the URL. Set `EXPERIMENT_ID`, `BASELINE_RUN_ID`
and `CHALLENGER_RUN_ID` for your two completed evaluation runs. Use new
paths in a private directory. Omit `--candidate-span search` if only
the final retriever was recorded.

```sh
work=$(mktemp -d)
python -m bench.reads.export_retrieval queries.jsonl \
  --experiment-id "$EXPERIMENT_ID" --run-id "$BASELINE_RUN_ID" \
  --retriever retrieve --candidate-span search --batch \
  --out "$work/baseline.jsonl"
python -m bench.reads.export_retrieval queries.jsonl \
  --experiment-id "$EXPERIMENT_ID" --run-id "$CHALLENGER_RUN_ID" \
  --retriever retrieve --candidate-span search --batch \
  --out "$work/challenger.jsonl"
```

The command prints counts to stdout. A failed read exits 2 and leaves no
partial file. Each invocation publishes its own file independently.
Retry the failed run after correcting the source. Use a filesystem that
supports hard links. The reader rejects existing output paths.

### What gets checked

- Each run must be `FINISHED` and its end time must stay unchanged.
  Wait for asynchronous logging to drain. Several paged reads cannot
  freeze a run that is still changing.
- Every trace must belong to that experiment and source run, have state
  `OK` and contain the selected successful `RETRIEVER` span. A linked
  trace with a different source run is an error. Use a dedicated run
  without unrelated traces.
- Each query ID occurs once per selected stage with the same signed
  64-bit cutoff. Multiple distinct queries can share one trace. A
  missing archive object can produce a successful header with no spans.
  That fails the export. An explicit `[]` output counts as an empty search.
- Results are ordered documents with `id` and integer `metadata.revision`.
  Use revisions from 0 through 2⁶³−1 for MLflow's signed wire format.
  Duplicate revisions of the same document fail. If candidates are
  requested, they must be in the same trace and include every returned pair.

### What leaves the server

The SDK can fetch full raw traces into the reader, including prompts
and passages. Run it only where those data are allowed. The new file
contains selected span names and times, experiment, trace and span IDs,
request time, query ID, cutoff, document IDs and revisions. It drops
previews, passages, arbitrary metadata, events and parent links. It is
a projection for retrieval evaluation. Keep the originals in MLflow.

The output is owner-only on Unix. Use opaque IDs and span names. A
customer name embedded in an ID will remain in the file and report.
Inspect the output before sharing it.

## Instrument a two-stage retriever

This optional example **writes one trace** to the configured server.
Use a development experiment. Replace the fixed candidate list with
your search results, keeping the document IDs and revision numbers.
The retriever takes an opaque query ID and the historical cutoff. The
wall time of the span measures the later evaluation call.

```python
import mlflow
from mlflow.entities import Document, SpanType

@mlflow.trace(span_type=SpanType.RETRIEVER)
def search(query_id, cutoff):
    return [
        Document(id="a", page_content="first", metadata={"revision": 1}),
        Document(id="b", page_content="second", metadata={"revision": 4}),
    ]

@mlflow.trace(span_type=SpanType.RETRIEVER)
def retrieve(query_id, cutoff):
    return search(query_id, cutoff)[1:]

mlflow.set_experiment("retrieval")
with mlflow.start_run() as run:
    with mlflow.start_span("answer") as root:
        root.set_outputs(retrieve("q1", 1700000000123456789))
    mlflow.flush_trace_async_logging()
print(run.info.experiment_id, run.info.run_id)
```

The [live SDK test](../../tests/reads/test_export_candidates.py)
logs this pattern through the stock tracing endpoint. It checks both
read modes before and after archival, including a reversed stage test
that must fail.

## Compare two runs

Install [Revision Index](https://github.com/kenchengkc/temporal-correctness)
from a sibling checkout. Building it needs Rust 1.89+.

```sh
python -m pip install ../temporal-correctness
```

Use your document history, full query vectors and readiness schedule
for both systems. Omit the two readiness options if you don't track
when embeddings became searchable.

```sh
revision-compare documents.jsonl queries.jsonl -k 5 \
  --baseline "$work/baseline.jsonl" --challenger "$work/challenger.jsonl" \
  --retriever retrieve --candidate-span search \
  --readiness ready.jsonl --max-searchable-drop 0 \
  --by-snapshot "$work/releases.jsonl" --max-snapshot-drop 0 \
  --jsonl "$work/changes.jsonl" --html "$work/review.html" --html-limit 100
```

An exit of 1 keeps the reports for investigation. Find a lost revision
and inspect whether the candidate stage missed it or the final stage
dropped it. Search the HTML for the corresponding trace ID. The
[comparison guide](https://github.com/kenchengkc/temporal-correctness/blob/main/docs/compare.md)
covers target losses, ranks, and what counts as a valid match.

## Choose a read mode

The default reads metadata in pages and downloads one full trace at a
time. `--batch` fetches one full page at a time. It checks the trace
IDs against an independent metadata search and restores their order.
This catches skipped, duplicate or substituted traces even when a full
search silently fills a gap. A larger page can hold more sensitive
data in memory. Reduce `--page-size` from 100 for large spans.

For 2,100 traces the tracking server received **4,244 requests** per
single-trace export and **296** per verified batch export. Both modes
still made 2,100 HEAD requests and 2,100 GET requests to the S3-compatible
archive. Use batching to reduce tracking API traffic. Budget for the
same number of object downloads.

For 21 full pages, both paths check the run twice. The default path
does two requests per metadata page (run lookup and search), then two
per trace (header and payload). That gives 2 + 42 + 4,200 = 4,244.
The batch path repeats the page lookup and search to fetch spans, then
the SDK groups payload requests in tens. That gives 2 + 84 + 210 = 296.
These counts are for one storage route per page with no retries.
On a mixed page, the client can issue separate requests by route.

At [100,800 traces per run](scale.md), batching reduced tracking
requests from 203,618 to 14,114. One database export still took longer
in batch mode. Both modes preserved every ranked result after archival.

### Matched measurements

Each row shows the median and range of six fresh CLI processes, two
retrievers in each of three independent trials. The request counts
include SDK lookups, paging and run status checks. For each run all four
exports matched byte for byte, including the original query order
returned by the metadata search.

| Traces per run | Storage | Tracking requests, single → batch | Single, seconds | Batch, seconds |
| ---: | --- | ---: | ---: | ---: |
| 210 | PostgreSQL | 428 → 35 | 1.65 (1.57–1.76) | 0.88 (0.85–1.01) |
| 210 | S3 compatible | 428 → 35 | 2.13 (2.05–2.38) | 1.26 (1.23–1.30) |
| 2,100 | PostgreSQL | 4,244 → 296 | 10.17 (9.83–11.25) | 2.76 (2.69–3.05) |
| 2,100 | S3 compatible | 4,244 → 296 | 15.37 (15.19–17.62) | 6.87 (6.28–7.29) |

[Raw trials](verified-reads.json) used MLflow 3.18.0, Python 3.11.5,
PostgreSQL 14.19 and rclone 1.73.5 on an Apple M5. A local loopback
server handled one request at a time. Other benchmark work shared the
machine. The S3-compatible endpoint served local disk and the SDK used
100 traces per page. No cloud account or artificial network delay was
involved. File size, backend and network latency will affect elapsed time.

## Reproduce the archive study

This separate tool uses **only a disposable PostgreSQL cluster and a
loopback server**. Install [PostgreSQL](../../CONTRIBUTING.md#install-postgresql)
locally, with `initdb` and `pg_ctl` on PATH. Start with the two small
example logs, from this repository's root.

```sh
d=../temporal-correctness/examples/retrieval
work=$(mktemp -d)
python -m bench.reads.export_study "$d/queries.jsonl" \
  "$d/served.jsonl" "$d/challenger.jsonl" --out "$work/pair"
revision-compare "$d/documents.jsonl" "$d/queries.jsonl" -k 2 \
  --baseline "$work/pair/baseline.jsonl" --challenger "$work/pair/challenger.jsonl" \
  --retriever retrieve --readiness "$d/ready.jsonl" \
  --max-recall-drop 0 --max-target-losses 0 --html "$work/demo.html"
```

Expect the last command to exit 1. The logs tie on published recall
while the challenger loses the labeled note on `q2`.

For the full study, [record the two Faiss runs](https://github.com/kenchengkc/temporal-correctness/blob/main/examples/sklearn_history/ROLLOUT.md#reproduce-the-comparison).
Use one copy to retain the original IDs for comparison.

```sh
d=../temporal-correctness/sklearn-run
python -m bench.reads.export_study "$d/queries.jsonl" \
  "$d/ivf4.jsonl" "$d/hnsw10.jsonl" --out "$work/faiss"
revision-compare "$d/documents.jsonl" "$d/queries.jsonl" \
  --readiness "$d/repair/ready.jsonl" --retriever retrieve \
  --baseline "$work/faiss/baseline.jsonl" --challenger "$work/faiss/challenger.jsonl" \
  --max-recall-drop 0 --max-searchable-drop 0 --max-target-losses 0 \
  --by-snapshot "$work/releases.jsonl" --max-snapshot-drop 0 --html "$work/faiss.html"
```

Add `--copies 10` to the **study** for a load test with 2,100 traces
per run. This prefixes IDs with the copy number. Those files no longer
match the original query roster.

### Count object requests

Install rclone 1.73.5 on PATH and add the pinned S3 dependencies.

```sh
python -m pip install -r requirements-s3.txt
```

With the same Faiss inputs, repeat the six trials above. Each uses
an isolated temporary bucket on loopback. The reader receives no
storage credentials. Only the tracking server accesses the objects.

```sh
for copies in 1 10; do
  for trial in 1 2 3; do
    path="$work/s3-$copies-$trial"
    python -m bench.reads.export_study "$d/queries.jsonl" \
      "$d/ivf4.jsonl" "$d/hnsw10.jsonl" --copies "$copies" --s3 \
      --out "$path" > "$path.json"
  done
done
```

The [study](../../bench/reads/export_study.py) seeds two runs in one
experiment. Each trace uses a synthetic ID and 1 ms span with 512 bytes
of dummy text per hit. The tool verifies the PostgreSQL storage route,
checks the ordered results independently, and requires byte equality
across read modes and storage routes. It times fresh CLI processes
including startup, paging and file output. The trials reverse read order
between the two runs. Without `--s3`, archived objects are local files.
The [mixed storage test](../../tests/reads/test_export_study.py) reads
one page containing both a PostgreSQL trace and an archived trace.
Removing the latter's object makes the entire export fail.
