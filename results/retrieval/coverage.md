# Which requests made it into PostgreSQL?

A retrieval evaluation logged **92,580 requests** to MLflow 3.19.0 with
ten export workers and a 600-span batch limit. The SDK read every trace.
PostgreSQL had every trace header, but only **39,205 complete traces**.
The other 53,375 came back through local artifacts.

The gaps clustered near the end of each group of 200 requests. An engineer
evaluating only the database rows would see a different set of questions.
In a small Quora trial that changed which ranker won.

## Why the sample mattered

For each question we compared a Jaccard reranker with a
[ranker that reorders the first ten candidates](https://github.com/kenchengkc/temporal-correctness/blob/main/examples/quora/RERANK.md).
Both searched the same index and received the same ordered candidate pool.
A positive change in nDCG@10 means the new ranker put relevant documents
earlier on average.

| Dataset | First run | Complete SQL pairs | Change on those pairs | Change on all pairs |
| --- | --- | ---: | ---: | ---: |
| Quora pilot | Jaccard | 87 / 200 | −0.00153 | +0.00366 |
| Quora | Jaccard | 3,727 / 10,000 | +0.00838 | +0.00857 |
| Quora | New ranker | 3,824 / 10,000 | +0.00962 | +0.00857 |
| CQADupStack | Jaccard | 5,219 / 13,145 | +0.00291 | +0.00302 |
| CQADupStack | New ranker | 5,152 / 13,145 | +0.00335 | +0.00302 |

Only the pilot reversed the winner. It used the first 200 Quora test
questions and is excluded from the full-run totals. In that pilot,
PostgreSQL had traces for 94 baseline calls and 87 challenger calls.
Accounting for the seven one-sided observations and 106 missing pairs,
the SQL evidence alone allowed a change from **−0.55535 to +0.53965**.
The observed challenger p95 was 8.251 ms. With 113 missing durations,
those clocks alone could not establish a 10 ms upper limit. The SDK
read all the original responses and measured 8.002 ms.

Across the four full runs, 17,922 of 46,290 pairs were complete in SQL.
The SDK rankings and durations matched the application's records on all
46,290. Here is where those SQL gaps occurred, counting both rankers.
The last CQADupStack group had just 145 requests per ranker.

| Position between flushes | Complete SQL traces | Requests |
| --- | ---: | ---: |
| 1–50 | 23,196 | 23,200 |
| 51–100 | 15,557 | 23,200 |
| 101–150 | 395 | 23,180 |
| 151–200 | 57 | 23,000 |

This is the pattern on one machine under this export schedule. It makes
the complete pairs a poor substitute for a random sample. It does not
establish that later requests always lose their spans.

## Which settings preserved the traces?

Each row covers the same four full trials. We used the released 3.19.0
client throughout. The table gives the range of **challenger retrieval
p95** across trials and total time the application spent waiting for
explicit flushes. Each request emitted three spans.

| Server | Export workers | Span limit | SQL traces out of 92,580 | Retrieval p95 (ms) | Flush time (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3.19.0 | 10 | 600 | 39,205 | 6.632–8.362 | 1,003 |
| 3.19.0 | 10 | 30 | 92,580 | 12.827–31.223 | 557 |
| 3.19.0 | 1 | 600 | 92,580 | 6.850–13.648 | 1,622 |
| 3.19.0 with local patch | 10 | 600 | 92,580 | 6.657–17.848 | 1,166 |
| Merged fix `8b1ca083` | 10 | 600 | 92,580 | 7.440–20.619 | 1,049 |

**The merged fix stored all 277,740 spans.** Only one of its four
challenger runs met the 10 ms p95 budget. On Quora we measured 20.619 ms
with Jaccard first and 7.440 ms in the reverse order. On CQADupStack we
measured 14.758 ms and 18.464 ms respectively. No setting in the table
met both the SQL completeness and latency targets in every trial.
A [follow-up with the index locked in RAM](#keeping-retrieval-under-10-ms) met both.

The [upstream fix](https://github.com/mlflow/mlflow/pull/29716)
and [local patch](../../upstream/log-spans-trace-conflicts.patch) are
different implementations. In 3.19.0, ten insert conflicts could exhaust
the retry limit for a whole batch. Each rollback also undid unrelated
inserts. The merged implementation retries when it can see the competing
writer's new row. It fails the batch after ten consecutive unresolved
conflicts. [Reproduce the race with eleven traces](live.md#reproduce-the-missing-spans).

**For an existing run**, check the independent request roster first.
If the artifact store is still available, retrieve the original traces
through the SDK. Validate their IDs and contents before scoring. An
OTLP-only sender may have no second copy. For a database-backed dashboard,
check the SQL rows separately even if the SDK reads succeed.

**For a new run**, test the merged server change with your own load.
On 3.19.0, one export worker preserved the rows here but spent the longest
time flushing. Smaller batches reduced explicit waits while every trial
missed the retrieval budget. Neither configuration proves that a different
deployment is safe. These were sequential trials on a shared laptop.
Machine load varied, and the timings do not isolate a causal latency cost.

[Per-trial measurements](coverage.json) include nearest-rank p95 for both
retrievers, application command time, SQL and SDK inventories, and the
quality and latency limits for each source. The
[compressed request table](coverage.csv.gz) covers the five incomplete
cases above. Each row has a one-based position in the roster, both scores
and retrieval durations in nanoseconds, and four presence flags.
`forward` means Jaccard ran first. `reverse` means the new ranker ran first.
`pilot1` identifies the pilot. Verify the published counts and scores
without a running MLflow server.

```sh
python3 -m unittest tests.reads.test_trace_coverage.PublishedCoverageTest
```

## Keeping retrieval under 10 ms

With the merged server and the Faiss index locked in RAM, **all 24
retrieval p95s were below 5.8 ms**. We ran each dataset three times in
both serving orders, timing Jaccard and the new ranker separately.
PostgreSQL and the SDK each returned the same **833,220 spans** for
277,740 requests. Every ordered list of 50 candidates and every final ten
matched the previous results for that ranker.

| Dataset | Ranker | Unlocked p95 range (ms) | Locked p95 range (ms) | Worst locked p99 (ms) |
| --- | --- | ---: | ---: | ---: |
| Quora | Jaccard | 5.442–19.513 | 4.617–5.687 | 9.926 |
| Quora | Reorder | 5.249–19.025 | 4.708–5.480 | 9.822 |
| CQADupStack | Jaccard | 5.269–6.295 | 4.963–5.721 | 10.104 |
| CQADupStack | Reorder | 4.784–6.562 | 4.933–5.790 | 10.166 |

Each range covers six separate runs. We computed nearest-rank p95
per run, including the first query after every flush. **2,539 locked
requests took at least 10 ms** in retrieval. The worst outer request
p95 was 6.951 ms. Explicit flushes between batches still took 2,730 s
of the 4,571 s spent running the locked applications. A service that
waits for durable export before responding has a different latency budget.

### Where the time went

On the earlier Quora runs, the new ranker's search p95 ranged from
3.238 to 13.913 ms. The reranker read 50 scattered rows of a second
memory-mapped corpus to compute how similar each candidate was to its
neighbors. Reading those vectors back from the uncompressed Faiss index
removed that second lookup. On identical candidates, lookup and scoring
p95 fell from 2.053 to 0.027 ms on a first pass over Quora. On a warm
file it fell from 0.044 to 0.027 ms.

Both columns in the table use this change. In the third unlocked Quora
trial with the new ranker first, **both sides still missed**. Search p95
alone was 11.672 ms for Jaccard and 11.688 ms for reorder. The machine
was paging heavily. The Jaccard path never reads the second matrix.

We added `--lock-index` to the search worker. A separate
[cold-index experiment](https://github.com/kenchengkc/temporal-correctness/blob/main/examples/quora/RESIDENCY.md)
showed how much missing pages can cost. After 25 warmup queries, a
file-backed index took about 24.69 ms at search p95. Locking its buffers
at startup brought that below 0.98 ms. The live worker uses an in-memory
index. Host load changed between runs and we did not record per-query
faults on the slow run. We cannot assign every spike to paging or
assume the same result on a saturated machine.

### What we verified

We used the same ten export workers, 600-span batches, 200-request
flush interval, MiniLM model, search depths and reranking policy. The
third round of each configuration started each trial from fresh APFS
clones of the index inputs. The trial order in the
[results file](latency.json) groups each round by dataset and first
ranker. One additional unlocked CQADupStack attempt failed receipt
validation. We repeated the full trial. A system clock adjustment
occurred during that attempt, but the offending receipt was unavailable.
All complete trials are included, including both 19 ms misses.

The application verified every live embedding against its saved vector.
For each dataset we also reran `revision-compare` on one locked trial
through both read paths. The reports matched exactly. Reorder retained
its original nDCG@10 of 0.88556 on Quora and 0.32229 on CQADupStack.
The [original recall tradeoffs](https://github.com/kenchengkc/temporal-correctness/blob/main/examples/quora/RERANK.md)
are unchanged.

## What ran

The original 20 full trials covered **462,900 requests** across 23,145 distinct
test questions. Each trial used a new database. We replayed the same
10,000 BEIR Quora questions or the same 13,145 CQADupStack questions,
searching titles within each forum. The pipeline used MiniLM and Faiss
on Apple Silicon. It searched 128 of 2,048 partitions on Quora and
used exact per-forum search on CQADupStack. Each ranker received 50
candidates and returned ten. All ten trials on each dataset preserved
the same candidates and final rankings for each ranker. We repeated
trials interrupted by laptop sleep. No trial was excluded for high latency.

The server ran Python 3.11.5, PostgreSQL 14.19, SQLAlchemy 2.0.58
and psycopg2-binary 2.9.13. The application used Python 3.13.7, Torch
2.8.0, Transformers 4.57.6, NumPy 2.5.5 and Faiss CPU 1.16.1. The merged
server identified itself as 3.19.1.dev0. We tested the commit directly.

## How we checked each request

1. Start with the dataset's test roster. For each query the application
   records the cutoff, ordered candidates and hits, the trace ID, three
   span IDs and the retrieval duration. It writes the record after the
   request timer stops, independently of whether the export succeeds.
2. After the final flush, read the span rows directly from PostgreSQL.
   Count headers with no spans separately from missing headers. Read
   both runs again with the public `MlflowClient.search_traces` API in
   pages of 100. This second read has access to the local artifact directory.
3. [Match each source](../../bench/reads/trace_coverage.py) to the application
   by trace and span ID. Verify the parent links, nested times, successful
   status, retriever inputs, document order and retrieval duration. Reject
   unexpected or repeated IDs and conflicting values. Write one projection
   per source and run, keeping only complete `answer → retrieve → search`
   chains. A successful retrieval with zero hits stays in the file.
4. Score each pair of projections against the original roster with
   [Revision Index](https://github.com/kenchengkc/temporal-correctness/blob/main/docs/coverage.md).
   We also computed nDCG directly from application rankings and the BEIR
   judgments, then checked the scores and latency bounds. The application
   results never fill gaps in either projection.

**What the limits mean.** Keep every known nDCG score. A missing side
could have scored anywhere from 0 to 1. Give missing baseline calls a
1 and missing challenger calls a 0 for the lower limit on the mean
difference. Reverse the assignments for the upper limit. Use all judged
queries in both denominators. These are limits for this particular test set,
even if missingness depends on the result.

For latency, the nearest-rank p95 is the value at position
`ceil(0.95 × planned requests)` after sorting. Put the missing durations
first and last to bound that value. When too few clocks remain, the upper
limit is unknown. Use the retrieval span for this comparison. It includes
encoding, vector search, worker communication, reranking and nested tracing.
The outer request also includes opening and closing the root span.
Neither timer includes the explicit flush between batches. Command time
includes model and index startup, warmup, serving both runs and draining
their queues. It excludes the later SQL and SDK reads.

## Reproduce a pair

Use adjacent checkouts of this repository and
[Revision Index](https://github.com/kenchengkc/temporal-correctness).
[Install PostgreSQL](../../CONTRIBUTING.md#install-postgresql).
In Revision Index, follow the [Quora setup](https://github.com/kenchengkc/temporal-correctness/blob/main/examples/quora/README.md#reproduce)
through `examples.quora.prepare`. Use a separate client environment with
`mlflow-skinny==3.19.0` in place of 3.18.0. The optional
[forum preparation](https://github.com/kenchengkc/temporal-correctness/blob/main/examples/quora/RERANK.md)
uses the same encoder.

From the benchmark root, create a separate server environment. The original
[archival study](live.md) still pins 3.18.0.

```sh
bench="$PWD"
ri="$(cd ../temporal-correctness && pwd)"
work=$(mktemp -d)
python3.11 -m venv "$work/server"
server="$work/server/bin/python"
"$server" -m pip install mlflow==3.19.0 SQLAlchemy==2.0.58 psycopg2-binary==2.9.13
client="$ri/.venv-quora/bin/python"
data="$ri/quora-run"
head -n 200 "$data/test.jsonl" > "$work/pilot.jsonl"
roster="$work/pilot.jsonl"
trial="$work/pilot"
workers=10
batch=600
```

Run a trusted command. The driver starts a fresh, socket-only PostgreSQL
cluster and serves MLflow on loopback. The working directory contains
private application records under `raw/`. The projections under `sql/`
and `sdk/` omit passage text but still contain IDs. Keep all three local
for sensitive workloads.

```sh
MLFLOW_ENABLE_TELEMETRY=false "$server" -m bench.reads.trace_coverage \
  "$roster" --out "$trial" -- env PYTHONPATH="$ri" \
  MLFLOW_ASYNC_TRACE_LOGGING_MAX_WORKERS="$workers" \
  MLFLOW_ASYNC_TRACE_LOGGING_MAX_SPAN_BATCH_SIZE="$batch" \
  OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 \
  VECLIB_MAXIMUM_THREADS=1 HF_HUB_OFFLINE=1 \
  "$client" -m examples.quora.live "$data" "$roster" \
  --cache "$ri/.replay-cache" --weight 0.1 --paired-rerank \
  --preserve-top-k --flush-every 200 --probes 128

for source in sql sdk; do
  "$client" -m revision_index.coverage "$data/docs.ri" "$roster" \
    --archive --verify --batch-size 512 -k 10 \
    --baseline "$trial/$source/baseline.jsonl" \
    --challenger "$trial/$source/challenger.jsonl" \
    --retriever retrieve --candidate-span search \
    --missing-jsonl "$trial/$source-missing.jsonl"
done
```

A successful diagnostic reports what survived. For a rollout, recover
the original responses and use [the strict comparison](https://github.com/kenchengkc/temporal-correctness/blob/main/docs/compare.md).
The [archival driver](../../bench/reads/live_study.py) still stops on
incomplete PostgreSQL evidence.

For a full trial, set `roster="$data/test.jsonl"` and choose a fresh
`trial` directory each time. Add `--challenger-first` for the reverse
order. For CQADupStack set `data="$ri/stack-run"` before assigning
`roster`, and replace `--probes 128` with `--dataset cqadupstack`.
Set `workers=1` or `batch=30` for the two configuration changes, keeping
the other setting at its original value.

For the patch trial, keep ten workers and 600 spans. Apply the
[candidate change](../../upstream/log-spans-trace-conflicts.patch) to
a clean MLflow 3.19.0 checkout and prepend `PYTHONPATH="$work/mlflow"`
to the driver invocation only. The child command sets its own Python
path and uses the released SDK.

```sh
git clone --depth 1 --branch v3.19.0 https://github.com/mlflow/mlflow.git "$work/mlflow"
git -C "$work/mlflow" apply "$bench/upstream/log-spans-trace-conflicts.patch"
PYTHONPATH="$work/mlflow" "$server" -c 'import mlflow; print(mlflow.__file__)'
```

For the merged implementation use a fresh checkout of
[`8b1ca083`](https://github.com/mlflow/mlflow/commit/8b1ca0831550aaed3c3223fbedee4f3c496efe8d)
without applying the local patch. The server and the SDK reader run in
the same Python process. The instrumented application runs separately
with the released client.

### Check both orders against the published rankings

For the locked trials add `--lock-index` to the application command
above. Use the merged server checkout and the released client. The
worker needs enough lockable RAM for roughly 780 MiB on Quora or 670 MiB
on CQADupStack, plus alignment. Insufficient allowance stops warmup.
For the unlocked comparison omit the flag. To reproduce the original
second-file lookup, use Revision Index commit `b12ce83`.

Save each full `trace_coverage` output under a fresh directory, named
here by dataset and which ranker served first. Run the offline check
from this repository.

```sh
python3 -m bench.reads.retrieval_budget \
  --reference results/retrieval/coverage.json --max-p95-ms 10 \
  --pair "$work/quora-jaccard" "$work/quora-reorder" \
  --pair "$work/stack-jaccard" "$work/stack-reorder"
```

Repeat `--pair` for additional trials of the same configuration. Exit 0
requires both rankers to stay strictly below the limit in every trial.
Exit 1 reports a latency miss. Exit 2 rejects incomplete, incompatible
or changed evidence. The check compares SQL and SDK projections with
the receipts and recomputes the timing percentiles. It verifies the
published SHA-256 fingerprints of query IDs, cutoffs, candidates and
hits in roster order. The reference freezes a particular workload.
Use a fresh quality evaluation when deliberately changing the rankings.
Check the server Git commit separately. Two builds can report the same
version.
