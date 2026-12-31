"""Run a trusted retriever against disposable MLflow and verify both runs after archival."""

import argparse
import filecmp
import json
import os
import platform
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter, time_ns
from unittest.mock import patch

from bench.reads.archive_read_api import tracking_server
from bench.reads.export_study import local_client_env, measure_export
from bench.reads.retrieval_roundtrip import _cutoff, _hits, _index, _unique
from bench.reads.s3_read_fixture import archive_read_fixture, verify_storage_routes
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store

_SIDES = ("baseline", "challenger")

# The study times synchronous calls. MLflow can also represent asynchronous
# children whose work falls outside the parent latency.
_NESTED_TRACES = """
    SELECT a.trace_id, r.duration_ns AS retrieve, s.duration_ns AS search FROM spans a
    JOIN spans r ON r.trace_id = a.trace_id AND r.parent_span_id = a.span_id
    JOIN spans s ON s.trace_id = r.trace_id AND s.parent_span_id = r.span_id
    WHERE a.name = 'answer' AND a.parent_span_id IS NULL
      AND r.name = 'retrieve' AND s.name = 'search'
      AND a.start_time_unix_nano <= r.start_time_unix_nano
      AND r.start_time_unix_nano <= s.start_time_unix_nano
      AND s.end_time_unix_nano <= r.end_time_unix_nano
      AND r.end_time_unix_nano <= a.end_time_unix_nano
"""


def _invoke(command, url, raw, home):
    env = local_client_env(url, home)
    env.update(
        PATH=os.environ.get("PATH", os.defpath),
        MLFLOW_ENABLE_ASYNC_TRACE_LOGGING="true",
        RETRIEVAL_OUTPUT=str(raw),
    )
    start = perf_counter()
    # Reserve stdout for the study report. Never include command arguments in errors.
    child = subprocess.run(command, env=env, stdout=sys.stderr)
    elapsed = round(perf_counter() - start, 6)
    if child.returncode:
        raise RuntimeError(f"retriever exited with status {child.returncode}")
    manifest = json.loads((raw / "runs.json").read_bytes(), object_pairs_hook=_unique)
    if not isinstance(manifest, dict) or not isinstance(manifest.get("experiment_id"), str):
        raise ValueError("expected an experiment ID in runs.json")
    runs = manifest.get("runs")
    if (
        not isinstance(runs, dict)
        or runs.keys() != set(_SIDES)
        or not all(isinstance(run, str) and run for run in runs.values())
        or runs["baseline"] == runs["challenger"]
    ):
        raise ValueError("expected two distinct run IDs in runs.json")
    return manifest["experiment_id"], runs, elapsed


def _rankings(row):
    elapsed = row.get("elapsed_ns")
    if type(elapsed) is not int or elapsed < 0:
        raise ValueError("expected nonnegative integer elapsed_ns")
    rankings = {}
    for name, field in (("retrieve", "hits"), ("search", "candidates")):
        rankings[name] = _hits({"id": row["id"], "hits": row.get(field)})
    return _cutoff(row), rankings, elapsed


def _percentiles(times):
    ordered = sorted(times)
    return {f"p{p}": ordered[(p * len(ordered) - 1) // 100] for p in (50, 95, 99)}


def _verify(raw, projected, durations):
    """Check the two ordered rankings independently of the SDK's search order."""
    expected = _index(raw, _rankings)
    trace_ids = set()
    times = {"request": [], "retrieve": [], "search": []}
    with projected.open(encoding="utf-8") as stream:
        for line in stream:
            trace = json.loads(line)
            trace_id = trace["info"]["trace_id"]
            trace_ids.add(trace_id)
            spans = trace["data"]["spans"]
            if len(spans) != 2 or {s["name"] for s in spans} != {"retrieve", "search"}:
                raise ValueError("expected one retrieval per trace")
            for span in spans:
                name = span["name"]
                elapsed = span["end_time_unix_nano"] - span["start_time_unix_nano"]
                if durations.get(trace_id, {}).get(name) != elapsed:
                    raise ValueError(f"{name} duration differs from PostgreSQL")
                times[name].append(elapsed)
            attrs = {s["name"]: s["attributes"] for s in spans}
            inputs = json.loads(attrs["retrieve"]["mlflow.spanInputs"])
            key = inputs["query_id"]
            if key not in expected:
                raise ValueError("unexpected query in projection")
            cutoff, rankings, request = expected.pop(key)
            times["request"].append(request)
            for name, hits in rankings.items():
                docs = [{"id": d["id"], "metadata": {"revision": d["revision"]}} for d in hits]
                if (
                    json.loads(attrs[name]["mlflow.spanInputs"])
                    != {"query_id": key, "cutoff": cutoff}
                    or json.loads(attrs[name]["mlflow.spanOutputs"]) != docs
                ):
                    raise ValueError(f"{name} projection differs from the original retrieval")
    if expected:
        raise ValueError("missing queries in projection")
    return trace_ids, {name: _percentiles(values) for name, values in times.items()}


def _archive(store, archive, count):
    from mlflow.tracing.otel.otel_archival import TRACE_ARCHIVAL_FILENAME

    # Advance only the store's retention check. Preserve actual SDK timestamps.
    future = time_ns() // 1_000_000 + 2 * 86_400_000
    start = perf_counter()
    with patch.object(store, "_get_archive_traces_now_millis", return_value=future):
        for offset in range(0, count, 1000):
            archive_read_fixture(store, archive.as_uri(), min(1000, count - offset))
    elapsed = round(perf_counter() - start, 6)
    sizes = [path.stat().st_size for path in archive.rglob(TRACE_ARCHIVAL_FILENAME)]
    if len(sizes) != count or not all(sizes):
        raise RuntimeError("expected one nonempty archive object per trace")
    return elapsed, sum(sizes)


def _measure(sql, store, url, command, staging, pair, page_size, count):
    raw = pair / "raw"
    raw.mkdir(mode=0o700)
    home = staging / "home"
    home.mkdir()
    experiment, runs, elapsed = _invoke(command, url, raw, home)
    report = {
        "mlflow": MLFLOW_VERSION,
        "python": platform.python_version(),
        "postgres": sql("SHOW server_version;").strip(),
        "command_seconds": elapsed,
        "page_size": page_size,
    }
    # Projections omit parent links. Check the original nesting before moving payloads.
    rows = sql(f"SELECT coalesce(json_agg(t), '[]'::json) FROM ({_NESTED_TRACES}) AS t")
    durations = {row["trace_id"]: row for row in json.loads(rows)}
    if len(durations) != len(runs) * count:
        raise RuntimeError("expected one answer → retrieve → search trace per query and run")

    report["latency_ns"] = {}
    archive = staging / "archive"
    archive.mkdir()
    trace_ids = set()
    for phase in ("database", "archive"):
        archived = phase == "archive"
        if archived:
            report["archive_seconds"], report["archive_bytes"] = _archive(
                store, archive, len(trace_ids)
            )
        stats = {}
        for side in _SIDES:
            before = staging / f"{side}.before"
            path = pair / f"{side}.jsonl" if archived else before
            stats[side] = measure_export(
                url,
                experiment,
                staging / "queries.jsonl",
                path,
                runs[side],
                page_size,
                batch=True,
                candidate_span="search",
            )
            if archived:
                if not filecmp.cmp(before, path, shallow=False):
                    raise RuntimeError(f"archival changed the {side} projection")
            else:
                ids, timings = _verify(raw / f"{side}.jsonl", path, durations)
                trace_ids.update(ids)
                report["latency_ns"][side] = timings
        routes = verify_storage_routes(
            sql, trace_ids, experiment, archive.as_uri() if archived else None, spans_per_trace=3
        )
        report[phase] = {**routes, "span_rows": 3 * len(trace_ids), **stats}
    return report


def run(queries, out, command, *, page_size=100):
    if os.path.lexists(out):
        raise FileExistsError(f"Output already exists: {out}")
    if not command or type(page_size) is not int or not 1 <= page_size <= 50000:
        raise ValueError("expected a command and page size between 1 and 50000")
    roster = _index(queries, _cutoff)
    if not roster:
        raise ValueError("empty query roster")
    with TemporaryDirectory(dir=out.parent) as tmp:
        staging = Path(tmp).resolve()
        pair = staging / "pair"
        pair.mkdir(mode=0o700)
        # Freeze the independent roster before the retriever starts.
        with (staging / "queries.jsonl").open("x", encoding="utf-8") as stream:
            for key, cutoff in roster.items():
                print(json.dumps({"id": key, "cutoff": cutoff}), file=stream)
        with (
            patch.dict(os.environ, MLFLOW_ENABLE_TELEMETRY="false"),
            local_database() as (sql, uri),
            open_store(uri) as store,
            tracking_server(store) as url,
        ):
            report = _measure(sql, store, url, command, staging, pair, page_size, len(roster))
        (pair / "study.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        if os.path.lexists(out):
            raise FileExistsError(f"Output already exists: {out}")
        pair.rename(out)
    return report


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        usage="%(prog)s queries --out DIR [--page-size N] -- COMMAND [ARGS ...]",
        allow_abbrev=False,
    )
    parser.add_argument("queries", type=Path, help="independent roster with id and cutoff in JSONL")
    parser.add_argument("--out", type=Path, required=True, help="new directory for the study")
    parser.add_argument("--page-size", default=100, type=int)
    argv = sys.argv[1:]
    split = argv.index("--") if "--" in argv else len(argv)
    args = parser.parse_args(argv[:split])
    try:
        report = run(**vars(args), command=argv[split + 1 :])
    except (OSError, RuntimeError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
