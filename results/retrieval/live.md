# Measure a retrieval pipeline through MLflow

This benchmark runs a **real retrieval command** twice per question, once
for each retriever. A local MLflow server writes the spans to PostgreSQL.
The study reads both runs through the public API, moves their span payloads
to a local file archive, then reads them again. It compares both ordered
candidate lists and final results with the values returned by the program.

[Inspect the Quora comparison](https://kenchengkc.github.io/temporal-correctness/quora.html)
or [export an existing production run](export.md). The benchmark below
creates a temporary server and traces. It requires no production credentials.

## What changed the result?

Across ten trials, **200,000 traces and 600,000 spans** survived
archival. Each pair searched 522,931 public questions for the same
10,000 test queries. Each trial started fresh. Repeating the workload
measures variation in the pipeline and gives no additional relevance labels.

- **Skip the passage text.** The two runs together occupied 165,737,432
  bytes of archived objects in A and 103,453,711 in B. Omitting text
  saved 37.6%. IDs, revisions, cutoffs, candidate order and returned
  rankings stayed intact. Choose this only if the text is unnecessary
  for other investigations.
- **Measure queue waits separately.** Moving from 100 requests per flush
  in B to 200 in C took total flush time from 299–312 seconds to
  168–176 seconds. Each flush waits for logging to finish before new
  evaluations can start. The larger interval leaves more work in flight.
  Retain the final flush and check completeness before accepting a run.
- **Isolate the encoder.** In D the model ran in a separate CPU process
  from the SDK. Challenger retrieval p95 fell in both orders compared
  with C. The extra process costs memory and startup time. The total
  worker time in D1 still exceeded C1.
- **Reduce the search depth.** None of A through D met the example
  10 ms budget at 256 partitions. We then tried 128 in E. Both trials
  passed for the retriever, though neither met 10 ms for the full client
  request. The [follow-up comparison](https://kenchengkc.github.io/temporal-correctness/budget.html)
  shows the cost. The challenger lost all labeled hits for 31 queries,
  up from 22 at 256 partitions.

### Matched trials

The baseline scores every vector. The challenger searches partitions
and reranks the 50 candidates. Each row includes 10,000 requests on
each side. Retrieval and request columns give p95 in milliseconds.
Flush and command times cover both runs in seconds.

| Trial | Baseline retrieval | Challenger retrieval | Challenger request | Flush | Command |
| --- | ---: | ---: | ---: | ---: | ---: |
| A1 | 23.239 | 12.221 | 14.863 | 303 | 615 |
| B1 | 21.980 | 11.294 | 13.855 | 299 | 599 |
| C1 | 100.324 | 15.192 | 20.017 | 168 | 597 |
| D1 | 39.162 | 13.342 | 19.576 | 203 | 679 |
| D2 | 22.566 | 10.087 | 13.436 | 172 | 488 |
| C2 | 22.357 | 12.644 | 15.650 | 176 | 497 |
| B2 | 26.083 | 14.137 | 16.999 | 312 | 651 |
| A2 | 23.245 | 13.960 | 17.061 | 299 | 629 |
| E1 | 19.032 | 8.219 | 11.666 | 173 | 468 |
| E2 | 19.099 | 9.325 | 13.165 | 175 | 451 |

[Raw trials](live.json) include p50 and p99, the client and server
versions, phase timings, request counts and complete storage inventories
by size and count. Each configuration ran in both orders. Even the
unchanged baseline varied substantially, especially in C1. Keep the
ranges when sizing a deployment. These measurements used one shared
Apple M5, Python 3.13.7 for the retriever, Python 3.11.5 for the driver,
MLflow 3.18.0 on loopback, PostgreSQL 14.19 and local files.

The signatures cover all ordered rankings. For each raw JSONL row in
roster order, serialize `[id, cutoff, candidates, hits]` with Python
`json.dumps(..., sort_keys=True, separators=(",", ":"))` and one LF.
Compute SHA-256 over the concatenated UTF-8 bytes. All A–D trials
matched on both sides. The E trials matched each other and retained
the same baseline.

## Reproduce on BEIR Quora

Follow the [preparation steps](https://github.com/kenchengkc/temporal-correctness/tree/main/examples/quora#reproduce)
in a sibling checkout of Revision Index. They download checksummed public
data, build the vector indexes and create an independent query roster.
Install [PostgreSQL](../../CONTRIBUTING.md#install-postgresql) and run as a
normal user. Start from the root of this repository.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-driver.txt
ri="$(cd ../temporal-correctness && pwd)"
d="$ri/quora-run"
work=$(mktemp -d)
export MLFLOW_ENABLE_TELEMETRY=false
head -n 12 "$d/dev.jsonl" > "$work/pilot.jsonl"
```

The first two arguments below are the roster and an unused output directory.
Only invoke a trusted local program. The study runs it with your OS permissions.

```sh
run_quora_pair() {
  roster="$1"
  destination="$2"
  shift 2
  .venv/bin/python -m bench.reads.live_study "$roster" --out "$destination" -- \
    env PYTHONPATH="$ri" OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 \
    MKL_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 HF_HUB_OFFLINE=1 \
    "$ri/.venv-quora/bin/python" -m examples.quora.live "$d" "$roster" \
    --cache "$ri/.replay-cache" --probes "$probes" --weight 0.1 "$@"
}
probes=256
run_quora_pair "$work/pilot.jsonl" "$work/pilot" --flush-every 200
```

Look for 24 traces and 72 cleared span rows in `$work/pilot/study.json`.
The [worker](https://github.com/kenchengkc/temporal-correctness/blob/main/examples/quora/live.py)
embeds each query, searches for 50 candidates and serves 10 results. Each
system gets 25 warm-up requests or the size of the roster if smaller.

For the full comparison, allow several hours. These four configurations
change one setting at a time. Repeat in reverse order and swap which
retriever goes first. All trials use the same 10,000 test IDs.

```sh
roster="$d/test.jsonl"
run_quora_pair "$roster" "$work/a1" --record-text --inline-encoder --flush-every 100
run_quora_pair "$roster" "$work/b1" --inline-encoder --flush-every 100 --challenger-first
run_quora_pair "$roster" "$work/c1" --inline-encoder --flush-every 200
run_quora_pair "$roster" "$work/d1" --flush-every 200 --challenger-first
run_quora_pair "$roster" "$work/d2" --flush-every 200
run_quora_pair "$roster" "$work/c2" --inline-encoder --flush-every 200 --challenger-first
run_quora_pair "$roster" "$work/b2" --inline-encoder --flush-every 100
run_quora_pair "$roster" "$work/a2" --record-text --inline-encoder --flush-every 100 --challenger-first
probes=128
run_quora_pair "$roster" "$work/e1" --flush-every 200 --challenger-first
run_quora_pair "$roster" "$work/e2" --flush-every 200
```

To score the archived results from any trial, set `trial="$work/d1"`
and follow the [comparison instructions](https://github.com/kenchengkc/temporal-correctness/tree/main/examples/quora#reproduce).

## What the clocks include

| Measurement | Start and stop |
| --- | --- |
| Request | Client monotonic clock, from opening the root span through closing it |
| Retrieve | MLflow span covering encoding, candidate search, reranking and final document recording |
| Search | Nested MLflow span covering the index round trip and recording candidates |
| Flush | Time waiting for the SDK export queue to drain, outside the request |
| Command | Child startup, model and index setup, both runs, warm-up, recording and flushes |
| Export | A separate CLI process reading a finished run through HTTP and writing JSONL |

The three request measurements overlap. Each percentile uses the sorted
nanosecond value at rank ⌈p × N / 100⌉. The logged spans include SDK
work. The raw per-stage timers measure the encoder, index call and selection
separately. A faster p95 can coexist with a slower overall command if
background work accumulates. The end-to-end benchmark covers retrieval
through the final list. There is no language model generating an answer.

## Bring your own retrieval command

Give the [driver](../../bench/reads/live_study.py) a query roster with
a unique `id` and integer `cutoff` on each JSONL line. Pass the command
and its arguments after `--`. The current directory and PATH are retained.
The child gets a temporary HOME, a loopback `MLFLOW_TRACKING_URI`,
asynchronous trace logging and a private `RETRIEVAL_OUTPUT` directory.
It receives no inherited tracking credentials. It can still read local
files, so review the program before running it.

1. Use the [SDK instrumentation pattern](export.md#instrument-a-two-stage-retriever)
   to create two finished runs in one experiment. Issue one synchronous
   `answer` → `retrieve` → `search` trace per query per run. The latter two
   spans are retrievers. They take the same `query_id` and `cutoff`.
   Keep the actual timestamps. Flush before ending each run.
2. Write `runs.json` under `RETRIEVAL_OUTPUT`. Use the IDs returned by
   the SDK. Additional fields can record your configuration.

```json
{"experiment_id":"1","runs":{"baseline":"first-run-id","challenger":"second-run-id"}}
```

3. Write `baseline.jsonl` and `challenger.jsonl` there from the actual
   application return values, independently of the trace reader. Include
   the ordered candidate pool, ordered final hits and elapsed nanoseconds.
   Extra fields on the row are retained. Empty lists are valid.

```json
{"id":"q1","cutoff":0,"elapsed_ns":3810456,"candidates":[{"id":"a","revision":1},{"id":"b","revision":1}],"hits":[{"id":"b","revision":1}]}
```

The driver checks span nesting and timing in PostgreSQL, then verifies
each exported duration against the original span. The local fixture
advances the store's retention check by two days during archival.
It leaves the recorded times unchanged. One missing or extra query, wrong
cutoff, reordered document, invalid storage route or byte mismatch stops
publication. Both runs must pass before the directory appears.

Keep the output private. The two top-level JSONL files are
[limited projections](export.md#what-leaves-the-server) suitable for
offline evaluation. **`raw/` contains everything the command wrote**
and has no redaction. Only share reviewed summaries.
