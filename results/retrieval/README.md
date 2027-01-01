# Can we evaluate a retriever from archived traces?

[Explore all 210 calls in your browser](https://kenchengkc.github.io/mlflow-trace-archive-bench/retrieval/).
Select release **1.7.2** and switch from **Published** to **Searchable**
to inspect a missed result.

If your team already logs retrieval spans, [export two finished runs](export.md)
and check which queries got worse. The read-only exporter also works before archival.
If requests are missing, [check whether those gaps could change the winner](coverage.md).

Yes, if we check that every retrieval survived. In three runs, MLflow
returned all **210 calls and 1,050 ranked hits** after moving their spans
out of PostgreSQL. The JSONL exports were byte-for-byte identical.

We also deleted one archive file in a [two-trace test](../../tests/reads/test_retrieval_roundtrip.py).
MLflow 3.18.0 returned the original successful header with no spans.
A successful retriever that returned no documents still has a span with
an empty output list. The [exporter](../../bench/reads/retrieval_roundtrip.py)
accepts the empty list and stops on a missing span. A failure on the last
read leaves no partial output.

## Replay the saved data

The [Faiss study](https://github.com/kenchengkc/temporal-correctness/blob/main/examples/sklearn_history/FAISS.md)
asked the same 30 questions across seven scikit-learn releases. Each
result records the document ID and revision. We replayed those rankings
through MLflow with synthetic trace IDs, one-millisecond spans and a fixed
retention clock. Each span input carries the original query ID and
historical cutoff. The span times say nothing about Faiss latency.

Use sibling checkouts of this repository and
[Revision Index](https://github.com/kenchengkc/temporal-correctness).
Start in this repository with Python 3.11+ and Rust 1.89+ on your path.
This path needs no PostgreSQL, model download or tracking server.

```sh
work=$(mktemp -d)
gzip -dc results/retrieval/archived.jsonl.gz > "$work/traces.jsonl"
(
  cd ../temporal-correctness
  python3 -m venv "$work/eval"
  "$work/eval/bin/python" -m pip install '.[polars]'
)
```

Verify the exported queries and build a local report in the same shell.

```sh
(
  cd ../temporal-correctness
  "$work/eval/bin/python" -m examples.sklearn_history.alignment \
    --mlflow "$work/traces.jsonl" --retriever retrieve --html "$work/replay.html"
)
echo "$work/replay.html"
```

Before linking traces to the saved rankings the command verifies **every
query ID, cutoff and ranked list**. Open the report and select release
1.7.2. The retriever recovered 150/150 searchable hits but only 115/150
published hits. All 35 misses were waiting for embeddings. The table
printed by the command also tests what happens when identical prompts
from different dates are treated as interchangeable.

The site serves the [self-contained report](replay.html.gz) generated
by [Revision Index at e551852](https://github.com/kenchengkc/temporal-correctness/tree/e551852af88d44b11527702891b2159b07f6d461).
To verify the rendered page byte for byte at that revision, run
`gzip -dc results/retrieval/replay.html.gz | cmp - "$work/replay.html"`.
The site checks every linked trace ID, span ID, cutoff and ranked list
against the archive on each build.

## Run the storage experiment

Keep the same shell. [Install PostgreSQL](../../CONTRIBUTING.md#install-postgresql)
and run as a non-root user. The command starts a disposable cluster and uses
a temporary file archive on the same host. It does not contact a running
tracking store.

```sh
python3 -m venv "$work/store"
"$work/store/bin/python" -m pip install -r requirements-driver.txt
export MLFLOW_ENABLE_TELEMETRY=false MLFLOW_DISABLE_AGENT_HINT=1
eval_py="$work/eval/bin/python"
store_py="$work/store/bin/python"
```

Now log the fixture, move its spans to a local archive and check the readback.

```sh
(cd ../temporal-correctness && "$eval_py" -m examples.sklearn_history.alignment \
  --queries "$work/queries.jsonl")
"$store_py" -m bench.reads.retrieval_roundtrip "$work/queries.jsonl" \
  ../temporal-correctness/examples/sklearn_history/delayed.jsonl \
  --out "$work/fresh.jsonl"
(cd ../temporal-correctness && "$eval_py" -m examples.sklearn_history.alignment \
  --mlflow "$work/fresh.jsonl" --retriever retrieve)
"$store_py" -m unittest -v tests.reads.test_retrieval_roundtrip
```

The input join requires a unique, identical set of query IDs on both
sides. Order is arbitrary. The exporter keeps only query ID, signed
64-bit cutoff and ordered document references. Revisions must fit
0 through 2⁶³−1 because the archive encodes integers as signed 64-bit
values. Use non-sensitive IDs. The export retains those IDs and previews.
Always choose a new output path on a filesystem that supports hard links.

## What the benchmark checks

For each query the driver writes a real MLflow retriever span and reads it
back. After one archival pass it checks the storage tags, the archive
directory and all 210 cleared SQL payloads. It reads each trace again,
compares the header and every span field against the original, removes
temporary location tags and writes one `Trace.to_json()` per line.

| Operation across 210 traces | Median | Range |
| --- | ---: | ---: |
| Log spans | 552.9 ms | 504.9–602.4 ms |
| Read before archival | 233.0 ms | 209.9–280.9 ms |
| Archive | 618.5 ms | 582.9–652.8 ms |
| Read after archival | 250.1 ms | 230.3–259.7 ms |

[Three independent trials](measurements.json) used Python 3.11.5, MLflow
3.18.0 and PostgreSQL 14.19 on an Apple M5 with macOS 26.4. Timings sum
serial store calls and exclude fixture setup, assertions and JSONL
serialization. Reads always ran in the same order. These are local checks,
with no estimate of S3 latency or a causal effect of archiving.

The 226,928 bytes of SQL span content became 163,508 bytes of archive
payloads. The [export](archived.jsonl.gz) is 430,546 bytes before gzip
and includes headers. These sizes exclude indexes and filesystem overhead.
