# Does archival change a rollout decision?

The decision held across **201,600 MLflow traces**. The challenger
improved overall overlap with published documents, yet it lost matches
among documents that were searchable at the time. The rollout failed.

We replayed the [Faiss comparison](https://kenchengkc.github.io/temporal-correctness/rollout.html)
through two finished runs in one experiment. Each run contained 480
copies of 210 queries from seven scikit-learn releases. Each copy had
distinct query and trace IDs. Repetition tests the export and comparison
at scale. The evidence about retrieval quality still comes from 30
questions across seven releases.

## What survived the round trip

- The database held 734,752,680 bytes of span data before archival.
  After the move to local files, all 201,600 database span rows had
  their payloads cleared. The exporter read the archived data through
  the MLflow tracking API.
- For each run, single and batched exports matched byte for byte before
  and after archival. The study checked the query IDs, cutoffs and
  ordered document revisions against the input logs on every read.
  Together the two archived exports contained 1,008,000 ranked hits.
- All 100,800 paired results matched the original comparison after
  accounting for the new query and trace IDs. Every count in the
  [summary and seven release reports](scale.json) scaled by 480.
  Only the first 100 priority examples went into the HTML report.

| Measure | IVF | HNSW |
| --- | ---: | ---: |
| Published top-five matches | 470,880 / 504,000 | 471,840 / 504,000 |
| Searchable top-five matches | 487,200 / 504,000 | 486,240 / 504,000 |
| Queries with a labeled hit | 67,200 / 75,360 | 66,720 / 75,360 |

Two releases lost published matches, 1.1.3 and 1.7.2. All 1,440 losses
of a labeled hit came from **one question** about local anomalies.
IVF ranked `LocalOutlierFactor` first and HNSW missed it on 1.1.3,
1.5.2 and 1.6.1. On the latter two releases the total published match
count stayed flat. A per-release average alone would miss those losses.

## What batching changed

Each export traversed 1,008 pages of 100 traces. Tracking requests fell
from **203,618 to 14,114** per export on both storage paths. Wall time
varied. On the PostgreSQL baseline the batch read took 682 seconds
versus 585 seconds for single reads. Use the request counts to plan API
traffic and measure latency on your own server.

This was one local correctness trial on a shared Apple M5 with MLflow
3.18.0 and PostgreSQL 14.19. The study used a single-threaded loopback
server, synthetic 1 ms spans and 512 bytes of dummy text per hit.
See the [separate S3 trials](export.md#matched-measurements) for object
request counts.

## Reproduce

Install the [MLflow driver](export.md#read-an-existing-run),
[Revision Index](export.md#compare-two-runs) and
[PostgreSQL](../../CONTRIBUTING.md#install-postgresql). Then
[record the Faiss logs](https://github.com/kenchengkc/temporal-correctness/blob/main/examples/sklearn_history/ROLLOUT.md#reproduce-the-comparison)
in a sibling checkout. From this repository's root, start with two
copies. Use 480 for the full study, allowing several hours and several
GB of scratch space. For multiple copies, prefix each query ID exactly
as the study does. Keep the original vector, cutoff, labels and release.

```sh
d=../temporal-correctness/sklearn-run
work=$(mktemp -d)
copies=2
python -m bench.reads.export_study "$d/queries.jsonl" \
  "$d/ivf4.jsonl" "$d/hnsw10.jsonl" --copies "$copies" --page-size 100 \
  --out "$work/pair" > "$work/study.json"

python - "$d/queries.jsonl" "$copies" > "$work/queries.jsonl" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    queries = list(map(json.loads, source))
for copy in range(int(sys.argv[2])):
    for query in queries:
        print(json.dumps({**query, "id": f"{copy}/{query['id']}"}))
PY

revision-archive build "$d/documents.jsonl" "$work/docs.ri" --dimension 384
revision-compare "$work/docs.ri" "$work/queries.jsonl" --archive --verify \
  --readiness "$d/repair/ready.jsonl" --retriever retrieve \
  --baseline "$work/pair/baseline.jsonl" --challenger "$work/pair/challenger.jsonl" \
  --max-recall-drop 0 --max-searchable-drop 0 --max-target-losses 0 \
  --by-snapshot "$work/releases.jsonl" --max-snapshot-drop 0 \
  --jsonl "$work/changes.jsonl" --html "$work/review.html" --html-limit 100 \
  > "$work/summary.json"
```

Expect the final command to exit 1. With the recorded rankings and two
copies, `summary.json` reports 420 pairs and six target losses. The
searchable, labeled target and per-release checks fail. Review
`changes.jsonl` for all queries, including any beyond the HTML limit.
Faiss builds and ties can change the original rankings. Compare against
[one copy](export.md#reproduce-the-archive-study) on your machine.
