# Measure a retrieval pipeline through MLflow

This benchmark runs a **real retrieval command** twice per question, once
for each retriever. A local MLflow server writes the spans to PostgreSQL.
The study reads both runs through the public API, moves their span payloads
to a local file archive, then reads them again. It compares both ordered
candidate lists and final results with the values returned by the program.

[Inspect the Quora comparison](https://kenchengkc.github.io/temporal-correctness/quora.html),
[verify a reranker](#verify-a-reranker) or
[export an existing production run](export.md). The benchmark below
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

## Verify a reranker

When both systems see the same ordered candidate list, a relevant
document disappearing from the first ten is a selection error. We
replayed the original word overlap rule against two alternatives.
The guarded rule discounts generic matches and makes a new entrant
clear a score margin. Reorder only keeps the original ten and changes
their order. Both alternatives use the same scoring features.

- On [Quora](https://kenchengkc.github.io/temporal-correctness/rerank.html)
  the guarded rule recovered 89 of 105 dropped duplicates, introduced
  20 new drops and improved Recall@10 from 0.95086 to 0.95316.
  Reorder only recovered all 105 but blocked 124 useful promotions.
- On [CQADupStack](https://kenchengkc.github.io/temporal-correctness/forums.html)
  the guarded rule improved Recall@10 from 0.43163 to 0.43705.
  Each of twelve forums had its own exact index. We used all 13,145
  test queries and searched question titles only.

Across **22 complete trials** we verified **490,320 traces and 1,470,960
spans** before and after archival. Repeated trials had identical
candidate and baseline signatures within each dataset. Each new rule
also reproduced its own final rankings. The two links show Q11 and
S5 from the batched trials below.

### Trials with the default exporter

Each row below is a new experiment on the same shared M5 as the first
study. Q denotes 10,000 Quora questions and S denotes CQADupStack.
Each trial serves both systems. J means Jaccard went first, G means
guarded went first and R means reorder only went first. The first two
timings are retriever p95s in ms. The third includes the caller's
outer MLflow span. Only the new retriever must finish **strictly
below 10 ms** at p95. The limit applies to each trial separately.

| Trial | Rule | First | Jaccard | New | Request | Check |
| --- | --- | --- | ---: | ---: | ---: | --- |
| Q1 | Guarded | J | 8.615 | 8.412 | 12.023 | Pass |
| Q2 | Guarded | G | 7.263 | 8.883 | 12.609 | Pass |
| Q3 | Reorder | R | 8.063 | 10.271 | 14.118 | Fail |
| Q4 | Reorder | J | 7.854 | 8.723 | 11.869 | Pass |
| Q5 | Guarded | J | 11.142 | 11.095 | 15.830 | Fail |
| Q6 | Guarded | G | 9.631 | 24.545 | 32.515 | Fail |
| Q7 | Reorder | R | 9.422 | 12.930 | 16.835 | Fail |
| Q8 | Reorder | J | 8.548 | 21.687 | 27.390 | Fail |
| Q9 | Guarded | J | 8.415 | 8.647 | 11.737 | Pass |
| Q10 | Guarded | G | 9.179 | 9.829 | 12.965 | Pass |
| S1 | Guarded | J | 7.439 | 8.824 | 11.806 | Pass |
| S2 | Guarded | G | 13.774 | 9.954 | 13.352 | Pass |
| S3 | Reorder | R | 9.674 | 8.130 | 11.355 | Pass |
| S4 | Reorder | J | 7.834 | 7.754 | 10.529 | Pass |

Q1–Q4 computed similarity to the other candidates in the application
process. Q1 and Q2 predate recording the score coefficients in the
manifest. Their full ranking signatures agree with the later guarded
trials. After Q4 we moved that computation into the Faiss worker to
separate it from the SDK's background logging threads. The search
span now includes it. Both implementations timed it inside retrieval.

Q5 had 41 gaps over ten seconds between consecutive retrievals, and
one retrieval lasted over 15 minutes. Q6 had no such gaps. Both its
encoder and search had slow tails. On Q8 the encoder alone reached
13.484 ms at p95 while selection took 0.250 ms. The measurements do
not isolate the cause. Q9 and Q10 repeated the same configuration as Q5 and Q6.
Those repeats and S1 and S2 met the budget in both orders, with just
0.046 ms to spare in S2. **The combined check fails.** The full
[trial log](rerank.json) retains every complete trial summary, including the
interrupted trial. Use these numbers to plan a test on your hardware.

### Separate retrieval from trace export

We kept the flush interval at 200 requests and changed how spans reach
the exporter. With three spans per request we set the batch limit to
600. A batch can also drain on a timer or an explicit flush. This
leaves more traces waiting in memory until the next drain. The
application still creates the same spans, records the same documents
and waits for every flush before serving more requests.

**On MLflow 3.18.0, increasing the batch limit alone lost spans.**
Both orders passed on 600 development queries with ten export workers.
On the full Quora test set, MLflow warned that it would discard spans
for 180 traces in one batch and 172 in another after ten retries. The driver
rejected the incomplete trace tree, so there is no valid latency result
for that attempt. In MLflow 3.18.0 concurrent span and trace writes can
both try to create the same trace metadata. An insert conflict rolls
back the transaction for the batch. We used a single export worker
to serialize the two writes within this client. The
[merged fix](#reproduce-the-missing-spans) stored every span in a
full run with ten workers.

To repeat the one-worker trials below, pass both settings to the
child after `-- env`. The driver gives the child a fresh environment.

```sh
MLFLOW_ASYNC_TRACE_LOGGING_MAX_SPAN_BATCH_SIZE=600 \
MLFLOW_ASYNC_TRACE_LOGGING_MAX_WORKERS=1
```

All eight new trials preserved every trace and ranking. The same
latency check passed seven times. Flush and command columns show
seconds for both systems combined. The other timings remain p95s in ms.

| Trial | Rule | First | Jaccard | New | Request | Check | Flush | Command |
| --- | --- | --- | ---: | ---: | ---: | --- | ---: | ---: |
| Q11 | Guarded | J | 5.382 | 5.674 | 6.875 | Pass | 315 | 443 |
| Q12 | Guarded | G | 11.538 | 13.147 | 15.677 | Fail | 345 | 514 |
| Q13 | Reorder | R | 5.776 | 7.199 | 8.289 | Pass | 290 | 414 |
| Q14 | Reorder | J | 6.528 | 7.060 | 8.245 | Pass | 307 | 441 |
| S5 | Guarded | G | 6.646 | 6.813 | 8.234 | Pass | 408 | 622 |
| S6 | Guarded | J | 6.020 | 6.483 | 7.728 | Pass | 392 | 597 |
| S7 | Reorder | J | 13.427 | 6.192 | 7.342 | Pass | 403 | 652 |
| S8 | Reorder | R | 4.799 | 6.799 | 8.244 | Pass | 387 | 590 |

**Reorder only** met the retrieval budget in both orders on both
datasets. The guarded rule missed in Q12. The encoder reached 7.83 ms
at p95 there, up from 2.86 ms in Q11. The control also slowed down.
These trials cannot identify why the host slowed down. The 10 ms
budget concerns p95 only. For example, S8 reached 16.609 ms at p99.

The batched Quora commands spent 290–345 seconds waiting for exports,
compared with 182–200 seconds under the default settings. The full
command took longer in Q11 than in Q9 despite faster retrieval.
Batching can shift work into flushes. Measure throughput, queue
capacity and crash exposure before adopting it for online traffic.

### Reproduce the missing spans

[Compare the merged fix with MLflow 3.19.0](coverage.md) on Quora and
CQADupStack. The SDK returned every trace in both cases, but the
database counts differed.

After MLflow merged [#29716](https://github.com/mlflow/mlflow/pull/29716),
we reran the failed Quora workload once against
[`8b1ca083`](https://github.com/mlflow/mlflow/commit/8b1ca0831550aaed3c3223fbedee4f3c496efe8d).
**PostgreSQL stored all 60,000 spans across 20,000 traces.** The
3.18.0 client used ten export workers, a 600-span limit and a flush
every 200 requests. Jaccard ran first, then guarded, with the same
10,000 test queries each.

We checked each trace ID, span ID and parent link against the
application's records. This rerun skipped archival. PostgreSQL and the SDK
returned complete `answer` → `retrieve` → `search` traces for every
request. The ordered candidates and final rankings matched Q11.
[See the counts, settings and ranking signatures](mlflow-29716.json).

In a separate test, the parent commit acknowledged all eleven spans
in one OpenTelemetry (OTLP) request. PostgreSQL stored ten. **The
missing span belonged to the only trace with no competing writer.**
The merged commit stored all eleven under the same ten conflicts.

We first saw this during live retrieval. A smaller run using the
3.18.0 SDK, ten export workers and up to 600 spans per batch wrote
2,400 trace headers. Only 2,227 traces had spans in PostgreSQL.
The server warned about 173 traces, matching the 519 missing spans
at three per request. A repeat stored all 7,200. Timing matters.

We also ran the **released 3.19.0 client and server** on loopback
with one server worker. For the smallest client workload we set
`MLFLOW_ASYNC_TRACE_LOGGING_MAX_SPAN_BATCH_SIZE=200` and kept ten
export workers. No event hooks or simulated conflicts were involved.

```python
import mlflow

mlflow.set_experiment("batched-spans")
with mlflow.start_run():
    for i in range(200):
        with mlflow.start_span("retrieve") as span:
            span.set_inputs({"query": i})
            span.set_outputs({"hits": 10})
    mlflow.flush_trace_async_logging()
```

All six stock runs created 200 trace headers each, but stored just
78–112 of the 200 spans. With the candidate patch applied to the
3.19.0 server, the same released client stored all 200. Two runs
with 2,400 three-span traces and a 600-span batch limit stored
3,240 and 3,357 of 7,200 spans on stock 3.19.0. Both patched
replays stored all 7,200. The number of missing spans depends on
the timing of the writes.

Database loss can be easy to miss. In a controlled SDK run the
database held 30 of 33 spans, but the client could read all 33.
The missing trace had a local `traces.json` artifact. A direct OTLP
sender has no such SDK fallback. Check the committed rows when
evaluating a workload that depends on server-side span data.

#### Eleven traces and two writers

The [reproduction](../../bench/ingestion/trace_creation_race.py)
sends one root span per trace over loopback to MLflow's OTLP router.
It gives the router a disposable PostgreSQL store. A SQLAlchemy
event hook schedules real `start_trace` commits on a second connection
just before `log_spans` inserts each of the last ten trace headers.
The database supplies every uniqueness conflict. SQL rollups are off.

1. The first header insert succeeds. The next insert conflicts.
2. Rolling back undoes the first insert too. A fresh lookup sees the
   other writer's committed header. The first ID still needs inserting.
3. After ten such conflicts the [store](https://github.com/mlflow/mlflow/blob/318fafe3f5eea3180962a4cb203e83dfdc06adca/mlflow/store/tracing/sqlalchemy_store.py#L2596-L2669)
   discards spans whose headers are missing and returns the original
   input list. The client receives HTTP 200 with no partial success.

With nine conflicts the tenth attempt can finish. With ten conflicts
there is no final attempt. The [candidate patch and regression tests](../../upstream/log-spans-trace-conflicts.patch)
retry only if the conflicting header becomes visible and the number of
missing headers falls. Each retry therefore resolves at least one ID.
If that check fails the transaction raises an error before writing any
spans. A busy batch can take more attempts than before.

| PostgreSQL 14.19 · ten conflicts | Accepted | Stored |
| --- | ---: | ---: |
| MLflow 3.18.0 | 11 | 10 |
| MLflow 3.19.0 | 11 | 10 |
| Upstream `318fafe3` | 11 | 10 |
| Same commit with the patch | 11 | 11 |
| Merged fix `8b1ca083` | 11 | 11 |

Run from the benchmark root as a non-root user with
[`initdb`, `pg_ctl` and `psql` on PATH](../../CONTRIBUTING.md#install-postgresql).
This reproduction needs no model or dataset.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-driver.txt
export MLFLOW_ENABLE_TELEMETRY=false
```

Send a single batch and compare each accepted ID with the database.

```sh
.venv/bin/python -m bench.ingestion.trace_creation_race
```

Exit 1 means the accepted and stored IDs differ. To test upstream in
a temporary checkout, run the following from the benchmark root.
For the merged fix, use `8b1ca0831550aaed3c3223fbedee4f3c496efe8d`
in the fetch command and skip the `git apply` line.

```sh
src=$(mktemp -d)
git -C "$src" init -q
git -C "$src" fetch --depth=1 https://github.com/mlflow/mlflow.git \
  318fafe3f5eea3180962a4cb203e83dfdc06adca
git -C "$src" checkout --detach FETCH_HEAD
git -C "$src" apply "$PWD/upstream/log-spans-trace-conflicts.patch"
PYTHONPATH="$src" .venv/bin/python -m bench.ingestion.trace_creation_race
```

Expect exit 0, eleven stored spans and empty `missing` and `unexpected` lists.

### Check a new pair

Follow the [two-dataset recipe](https://github.com/kenchengkc/temporal-correctness/blob/main/examples/quora/RERANK.md#reproduce-the-paired-trials)
to create fresh `live_study` directories. Then run this from the
benchmark root with `work` pointing to their parent directory.

```sh
python3 -m bench.reads.paired_rerank \
  --pair "$work/qa" "$work/qb" --pair "$work/sa" "$work/sb" \
  --max-p95-ms 10 > "$work/paired.json"
```

The [verifier](../../bench/reads/paired_rerank.py) checks the application
returns against the exported IDs, revisions, cutoffs, span clocks and
trace counts. It recomputes percentiles from all queries. Within a
pair, the driver and worker settings must match, serving order must
reverse, and the IDs of runs and traces must be fresh. All four
candidate lists must match for every query. Each system must repeat
its final ranking exactly. For `jaccard-vs-reorder` the challenger must
keep precisely the first k candidate revisions, including unlabeled ones.

For this study the verifier hashes each ranking stage separately. Sort
by query ID and hash one canonical JSON line per
`[id, cutoff, ordered document revisions]` using the SHA-256 procedure
above. The result includes signatures, counts, selected configuration
fields and timings. Review configuration values before sharing.
Exit 0 means every trial passed. Exit 1 writes the report with the
failed checks. Exit 2 means the evidence or arguments were invalid.
Scoring relevance requires the original labels and a separate
comparison in the two-dataset recipe.

## What the clocks include

| Measurement | Start and stop |
| --- | --- |
| Request | Client monotonic clock, from opening the root span through closing it |
| Retrieve | MLflow span covering encoding, candidate search, reranking and final document recording |
| Search | Nested span covering the index round trip, any candidate similarity calculation in the worker and recording candidates |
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
