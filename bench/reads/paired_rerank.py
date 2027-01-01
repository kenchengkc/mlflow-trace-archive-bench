"""Verify two live_study trials with the same candidates and reversed serving order."""

import argparse
import hashlib
import json
import math
from base64 import b64decode, b64encode
from decimal import Decimal, InvalidOperation
from pathlib import Path

from bench.reads.live_study import _SIDES, _percentiles, _rankings
from bench.reads.retrieval_roundtrip import _index, _unique

_DRIVER = ("mlflow", "python", "postgres", "page_size")
# Compare every setting, but don't copy arbitrary fields from a private application manifest.
_SETTINGS = (
    "dataset",
    "dataset_sha256",
    "encoder",
    "revision",
    "python",
    "mlflow",
    "packages",
    "k",
    "candidates",
    "lists",
    "probes",
    "weight",
    "policy",
    "guarded",
    "density_worker",
    "density_source",
    "lock_index",
    "span_batch_size",
    "export_workers",
    "record_text",
    "inline_encoder",
    "flush_every",
)


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _signature(rows, stage):
    """Hash ordered document revisions and their query clocks, independent of file order."""
    digest = hashlib.sha256()
    for key in sorted(rows):
        cutoff, rankings, _ = rows[key]
        digest.update((_canonical([key, cutoff, rankings[stage]]) + "\n").encode())
    return digest.hexdigest()


def _projection(trace, rows, experiment, seen):
    info = trace["info"]
    trace_id = info["trace_id"]
    # trace_coverage checks the experiment at capture time and omits the location.
    if (
        experiment is not None
        and info["trace_location"]["mlflow_experiment"]["experiment_id"] != experiment
    ):
        raise ValueError("wrong experiment")
    if info["state"] != "OK" or trace_id in seen:
        raise ValueError("unsuccessful or repeated trace")
    seen.add(trace_id)
    binary = bytes.fromhex(trace_id.removeprefix("tr-"))
    if len(binary) != 16 or not any(binary) or trace_id != "tr-" + binary.hex():
        raise ValueError("invalid trace ID")
    spans = trace["data"]["spans"]
    by_name = {s["name"]: s for s in spans}
    if len(spans) != 2 or by_name.keys() != {"retrieve", "search"}:
        raise ValueError("expected one retrieve and one search span")
    attrs = by_name["retrieve"]["attributes"]
    key = json.loads(attrs["mlflow.spanInputs"], object_pairs_hook=_unique)["query_id"]
    if key not in rows:
        raise ValueError("unexpected or repeated query in projection")
    cutoff, rankings, elapsed = rows.pop(key)
    clocks = {}
    ids = set()
    for stage, span in by_name.items():
        span_id = b64decode(span["span_id"], validate=True)
        if len(span_id) != 8 or not any(span_id) or span_id in ids:
            raise ValueError("invalid or repeated span ID")
        ids.add(span_id)
        start, end = span["start_time_unix_nano"], span["end_time_unix_nano"]
        if type(start) is not int or type(end) is not int or not 0 <= start < end < 2**63:
            raise ValueError("invalid span timestamps")
        clocks[stage] = (start, end)
        # The exporter emits exactly these four attributes in its limited projection.
        docs = [{"id": d["id"], "metadata": {"revision": d["revision"]}} for d in rankings[stage]]
        expected = {
            "mlflow.traceRequestId": trace_id,
            "mlflow.spanType": "RETRIEVER",
            "mlflow.spanInputs": {"query_id": key, "cutoff": cutoff},
            "mlflow.spanOutputs": docs,
        }
        actual = {
            k: json.loads(v, object_pairs_hook=_unique) for k, v in span["attributes"].items()
        }
        if (
            span["trace_id"] != b64encode(binary).decode()
            or span["status"]["code"] != "STATUS_CODE_OK"
            or _canonical(expected) != _canonical(actual)
        ):
            raise ValueError(f"{stage} projection disagrees with the application")
    start, end = clocks["retrieve"]
    first, last = clocks["search"]
    if not start <= first < last <= end:
        raise ValueError("search outside retrieval span")
    return start, end, last - first, elapsed


def _evidence(root, side, config, experiment, study, seen):
    path = root / f"{side}.jsonl"
    rows = _index(root / "raw" / path.name, _rankings)
    if not rows:
        raise ValueError("expected a nonempty query roster")
    k, depth = config["k"], config["candidates"]
    reorder_only = side == "challenger" and config.get("policy") == "jaccard-vs-reorder"
    hits = {}
    for key, (_, rankings, _) in rows.items():
        chosen = tuple((d["id"], d["revision"]) for d in rankings["retrieve"])
        pool = [(d["id"], d["revision"]) for d in rankings["search"]]
        if len(chosen) != k or len(pool) != depth or not set(pool).issuperset(chosen):
            raise ValueError("wrong result depth or hit outside candidate pool")
        if reorder_only and set(chosen) != set(pool[:k]):
            raise ValueError("reorder-only challenger changed top-k membership")
        hits[key] = chosen
    expected = dict(
        queries=len(rows),
        traces=len(rows),
        hits=k * len(rows),
        candidate_hits=depth * len(rows),
        empty_results=0,
        jsonl_bytes=path.stat().st_size,
    )
    for phase in ("database", "archive"):
        stats = study[phase][side]
        if any(type(stats[key]) is not int or stats[key] != n for key, n in expected.items()):
            raise ValueError(f"{phase} inventory differs from {side} evidence")
    candidates, ranking = _signature(rows, "search"), _signature(rows, "retrieve")
    times = {"search": [], "retrieve": [], "request": []}
    intervals = []
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            trace = json.loads(line, object_pairs_hook=_unique)
            start, end, search, elapsed = _projection(trace, rows, experiment, seen)
            intervals.append((start, end))
            times["search"].append(search)
            times["retrieve"].append(end - start)
            times["request"].append(elapsed)
    if rows:
        raise ValueError("projection missing queries")
    latency = {stage: _percentiles(samples) for stage, samples in times.items()}
    if _canonical(latency) != _canonical(study["latency_ns"][side]):
        raise ValueError("recomputed percentiles disagree with study.json")
    intervals.sort()
    latest = intervals[0][1]
    gaps = []
    for start, end in intervals[1:]:
        if start > latest:
            gaps.append(start - latest)
        latest = max(latest, end)
    clocks = dict(
        max_retrieve_ns=max(times["retrieve"]),
        max_gap_ns=max(gaps, default=0),
        gaps_over_10s=sum(gap > 10_000_000_000 for gap in gaps),
    )
    return intervals[0][0], latest, hits, candidates, ranking, clocks


def _trials(first, second, *, driver=_DRIVER):
    records = []
    for root in (first, second):
        path = root / "raw" / "runs.json"
        manifest = json.loads(path.read_bytes(), object_pairs_hook=_unique)
        config = manifest["configuration"]
        order = config.pop("order")
        if order not in (list(_SIDES), list(reversed(_SIDES))):
            raise ValueError("expected both baseline and challenger in serving order")
        if manifest["runs"].keys() != set(_SIDES):
            raise ValueError("expected two runs")
        if not isinstance(manifest["experiment_id"], str) or not manifest["experiment_id"]:
            raise ValueError("missing experiment ID")
        for field in ("k", "candidates"):
            if type(config[field]) is not int or config[field] <= 0:
                raise ValueError("expected positive result and candidate counts")
        study = json.loads((root / "study.json").read_bytes(), object_pairs_hook=_unique)
        records.append((root, manifest, order, study))

    (_, a, order_a, study_a), (_, b, order_b, study_b) = records
    if any(study_a[key] != study_b[key] for key in driver):
        raise ValueError("expected matching driver settings")
    if order_a == order_b or _canonical(a["configuration"]) != _canonical(b["configuration"]):
        raise ValueError("expected matching configurations with opposite orders")
    return records


def _summary(study, manifest, order, count, limit):
    traces = 2 * count
    spans = 3 * traces
    if type(study["archive_bytes"]) is not int or study["archive_bytes"] <= 0:
        raise ValueError("expected a nonempty archive")
    for phase in ("database", "archive"):
        stats = study[phase]
        payload = stats["database_span_bytes"]
        archived = phase == "archive"
        expected = dict(traces=traces, span_rows=spans, cleared_span_rows=spans if archived else 0)
        if (
            type(payload) is not int
            or (payload != 0 if archived else payload <= 0)
            or any(type(stats[key]) is not int or stats[key] != n for key, n in expected.items())
        ):
            raise ValueError(f"inconsistent {phase} trace inventory")
    latency = {side: study["latency_ns"][side] for side in _SIDES}
    p95_ms = Decimal(latency["challenger"]["retrieve"]["p95"]).scaleb(-6)
    result = dict(
        order=order,
        latency_ns=latency,
        traces=traces,
        span_rows=spans,
        archive_bytes=study["archive_bytes"],
        passed=p95_ms < limit,
    )
    return result | _worker_times(study, manifest)


def _worker_times(study, manifest):
    seconds = study["command_seconds"]
    if type(seconds) not in (float, int) or seconds <= 0 or not math.isfinite(seconds):
        raise ValueError("invalid worker time")
    result = {"command_seconds": seconds}
    if "flushes" in manifest:
        waits = [manifest["flushes"][side]["total_ns"] for side in _SIDES]
        if any(type(n) is not int or n < 0 for n in waits) or sum(waits) > seconds * 1e9:
            raise ValueError("invalid SDK flush times")
        result["flush_ns"] = sum(waits)
    return result


def _pair(first, second, limit, seen):
    trials = []
    signatures = {}
    for root, manifest, order, study in _trials(first, second):
        config = manifest["configuration"]
        hits = {}
        clocks = {}
        last = 0
        for side in order:
            run_id = manifest["runs"][side]
            if not isinstance(run_id, str) or not run_id or run_id in seen:
                raise ValueError("missing or reused run ID")
            seen.add(run_id)
            start, end, hits[side], pool, ranking, clocks[side] = _evidence(
                root, side, config, manifest["experiment_id"], study, seen
            )
            if start < last:
                raise ValueError("span timestamps contradict serving order")
            last = end
            if signatures.setdefault("candidates", pool) != pool:
                raise ValueError("roster, cutoffs or ordered candidates differ between runs")
            if signatures.setdefault(side, ranking) != ranking:
                raise ValueError(f"{side} rankings differ between trials")
        count = len(hits["baseline"])
        trials.append(_summary(study, manifest, order, count, limit) | {"clocks": clocks})
    before, after = hits["baseline"], hits["challenger"]
    return dict(
        configuration={key: config[key] for key in _SETTINGS if key in config},
        driver={key: study[key] for key in _DRIVER},
        queries=count,
        candidates_per_query=config["candidates"],
        hits_per_query=config["k"],
        changed_rankings=sum(before[q] != after[q] for q in before),
        changed_membership=sum(set(before[q]) != set(after[q]) for q in before),
        signatures=signatures,
        trials=trials,
    )


def _limit(max_p95_ms):
    try:
        limit = Decimal(max_p95_ms)
    except InvalidOperation as exc:
        raise ValueError("expected a decimal p95 limit") from exc
    if not limit.is_finite() or limit <= 0:
        raise ValueError("expected a finite positive p95 limit")
    return limit


def run(pairs, *, max_p95_ms="10"):
    limit = _limit(max_p95_ms)
    seen = set()
    try:
        reports = [_pair(first, second, limit, seen) for first, second in pairs]
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError("invalid live_study evidence") from exc
    if not reports:
        raise ValueError("expected at least one pair")
    passed = all(t["passed"] for pair in reports for t in pair["trials"])
    return dict(max_p95_ms=str(limit), passed=passed, pairs=reports)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "--pair",
        type=Path,
        nargs=2,
        required=True,
        action="append",
        metavar=("FIRST", "SECOND"),
        help="two live_study output directories",
    )
    parser.add_argument(
        "--max-p95-ms",
        default="10",
        help="each challenger retrieval p95 must be strictly below this limit",
    )
    args = parser.parse_args()
    try:
        report = run(args.pair, max_p95_ms=args.max_p95_ms)
        print(json.dumps(report, sort_keys=True, allow_nan=False))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    return int(not report["passed"])


if __name__ == "__main__":
    raise SystemExit(main())
