"""Gate trace_coverage pairs on complete spans, frozen rankings and retrieval p95."""

import argparse
import hashlib
import json
from base64 import b64decode
from decimal import Decimal
from pathlib import Path

from bench.reads.live_study import _SIDES, _percentiles, _rankings
from bench.reads.paired_rerank import (
    _SETTINGS,
    _canonical,
    _limit,
    _projection,
    _trials,
    _worker_times,
)
from bench.reads.retrieval_roundtrip import _index, _unique
from bench.reads.trace_coverage import _receipt

_DRIVER = ("mlflow", "postgres")
_PER_DATASET = ("dataset", "dataset_sha256", "lists", "probes")


def _references(records):
    """The merged-server trials in coverage.json fix both rankings in roster order."""
    expected = {}
    for row in records:
        if row["setting"] != "merged":
            continue
        key = row["dataset"], row["first"]
        if key in expected or row["first"] not in _SIDES:
            raise ValueError("invalid reference orders")
        expected[key] = row["queries"], {s: row[s]["sha256"] for s in _SIDES}
    if not expected or any(
        expected.get((dataset, side)) != value
        for (dataset, _), value in expected.items()
        for side in _SIDES
    ):
        raise ValueError("expected matching reference rankings in both orders")
    return expected


def _check_read(path, rows):
    """Match each stored trace to its exact receipt, even when read out of order."""
    pending = {r["trace_id"]: r for r in rows.values()}
    clocks = {}
    seen = set()
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            trace = json.loads(line, object_pairs_hook=_unique)
            trace_id = trace["info"]["trace_id"]
            row = pending.pop(trace_id, None)
            if row is None:
                raise ValueError("unexpected or repeated trace")
            expected = {row["id"]: _rankings(row)}
            start, end, _, _ = _projection(trace, expected, None, seen)
            if end - start != row["retrieve_ns"]:
                raise ValueError("retrieval duration differs from receipt")
            for span in trace["data"]["spans"]:
                label = span["name"]
                if b64decode(span["span_id"]).hex() != row["span_ids"][label]:
                    raise ValueError("span ID differs from receipt")
                clocks[trace_id, label] = span["start_time_unix_nano"], span["end_time_unix_nano"]
    if pending:
        raise ValueError(f"missing {path.parent.name} traces")
    return clocks


def _side(root, side, study, config, digest, seen, limit):
    stats = study[side]
    n = study["queries"]
    inventory = dict(traces=n, complete=n, spans=3 * n, partial=0, empty=0, absent=0)
    for route in ("sql", "sdk"):
        values = stats[route]
        if any(type(values[k]) is not int or values[k] != v for k, v in inventory.items()):
            raise ValueError(f"incomplete {route} span inventory for {side}")
    if stats["sql_only"] or stats["sdk_only"] or stats["sdk_only_via_artifacts"]:
        raise ValueError("inconsistent read inventories")

    name = f"{side}.jsonl"
    rows = _index(root / "raw" / name, _receipt)
    if not rows or len(rows) != n:
        raise ValueError("wrong number of receipts")
    signature = hashlib.sha256()
    for row in rows.values():
        if row["trace_id"] in seen:
            raise ValueError("reused trace ID")
        seen.add(row["trace_id"])
        if len(row["candidates"]) != config["candidates"] or len(row["hits"]) != config["k"]:
            raise ValueError("unexpected ranking depth")
        values = [row[k] for k in ("id", "cutoff", "candidates", "hits")]
        signature.update((_canonical(values) + "\n").encode())
    if signature.hexdigest() != digest:
        raise ValueError(f"{side} roster, candidates or hits differ from the reference")

    clocks = _check_read(root / "sql" / name, rows)
    if clocks != _check_read(root / "sdk" / name, rows):
        raise ValueError("SQL and SDK clocks disagree")
    timing = {
        field: _percentiles([r[field] for r in rows.values()])
        for field in ("elapsed_ns", "retrieve_ns")
    }
    if _canonical(timing) != _canonical(stats["latency_ns"]):
        raise ValueError("receipt percentiles disagree with study.json")
    for field in ("encode_ns", "search_ns", "select_ns"):
        samples = [r[field] for r in rows.values()]
        if any(type(t) is not int or t < 0 for t in samples):
            raise ValueError(f"invalid {field}")
        timing[field] = _percentiles(samples)
    passed = Decimal(timing["retrieve_ns"]["p95"]).scaleb(-6) < limit
    intervals = [clocks[r["trace_id"], "retrieve"] for r in rows.values()]
    breaches = sum(Decimal(r["retrieve_ns"]).scaleb(-6) >= limit for r in rows.values())
    result = dict(sha256=digest, latency_ns=timing, at_or_over_limit=breaches, passed=passed)
    return min(a for a, _ in intervals), max(b for _, b in intervals), result


def run(pairs, reference, *, max_p95_ms="10"):
    limit = _limit(max_p95_ms)
    trials = []
    seen = set()
    shared = None
    datasets = {}
    try:
        expected = _references(reference)
        for first, second in pairs:
            for root, manifest, order, study in _trials(first, second, driver=_DRIVER):
                config = manifest["configuration"]
                key = config["dataset"], order[0]
                if key not in expected or study["queries"] != expected[key][0]:
                    raise ValueError("no matching reference for this roster")
                driver = {field: study[field] for field in _DRIVER}
                common = {k: v for k, v in config.items() if k not in _PER_DATASET}
                settings = _canonical([driver, common])
                if shared is not None and settings != shared:
                    raise ValueError("inconsistent driver or client settings across pairs")
                shared = settings
                local = {k: config[k] for k in _PER_DATASET if k in config and k != "dataset"}
                if _canonical(datasets.setdefault(key[0], local)) != _canonical(local):
                    raise ValueError("inconsistent search settings for the same dataset")
                n, digests = expected[key]
                trial = dict(dataset=key[0], first=key[1], queries=n, spans=6 * n)
                trial.update(_worker_times(study, manifest))
                last = 0
                for side in order:
                    run_id = manifest["runs"][side]
                    if not isinstance(run_id, str) or not run_id or run_id in seen:
                        raise ValueError("missing or reused run ID")
                    seen.add(run_id)
                    start, end, trial[side] = _side(
                        root, side, study, config, digests[side], seen, limit
                    )
                    if start < last:
                        raise ValueError("span timestamps contradict serving order")
                    last = end
                trials.append(trial)
        # _trials already checked that each pair covers both serving orders.
        if datasets.keys() != {dataset for dataset, _ in expected}:
            raise ValueError("expected both orders of every reference dataset")
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError("invalid trace_coverage evidence or reference") from exc
    passed = all(t[side]["passed"] for t in trials for side in _SIDES)
    return dict(
        max_p95_ms=str(limit),
        passed=passed,
        driver=driver,
        client={k: common[k] for k in _SETTINGS if k in common},
        datasets=datasets,
        trials=trials,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "--reference", type=Path, required=True, help="coverage.json from the merged-server study"
    )
    parser.add_argument(
        "--pair",
        type=Path,
        nargs=2,
        required=True,
        action="append",
        metavar=("FIRST", "SECOND"),
        help="two trace_coverage directories in opposite serving orders",
    )
    parser.add_argument(
        "--max-p95-ms", default="10", help="strict upper limit per ranker and trial"
    )
    args = parser.parse_args()
    try:
        reference = json.loads(args.reference.read_bytes(), object_pairs_hook=_unique)
        report = run(args.pair, reference, max_p95_ms=args.max_p95_ms)
        print(json.dumps(report, sort_keys=True, allow_nan=False))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    return int(not report["passed"])


if __name__ == "__main__":
    raise SystemExit(main())
