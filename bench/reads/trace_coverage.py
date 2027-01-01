"""Compare application receipts, PostgreSQL spans and SDK reads for a live retrieval pair."""

import argparse
import json
import os
import re
import sys
from contextlib import ExitStack
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch

from bench.reads.archive_read_api import tracking_server
from bench.reads.export_retrieval import _check_info, _finished_at, _project_span
from bench.reads.export_study import local_client_env
from bench.reads.live_study import _SIDES, _invoke, _percentiles, _rankings
from bench.reads.retrieval_roundtrip import _cutoff, _index, _unique
from bench.shared.local_postgres import local_database

_PARENTS = {"answer": None, "retrieve": "answer", "search": "retrieve"}


def _receipt(row):
    _, rankings, _ = _rankings(row)
    ids = row.get("span_ids")
    trace_id = row.get("trace_id")
    if (
        not isinstance(trace_id, str)
        or not re.fullmatch(r"tr-[0-9a-f]{32}", trace_id)
        or not int(trace_id[3:], 16)
        or not isinstance(ids, dict)
        or ids.keys() != _PARENTS.keys()
        or any(
            not isinstance(v, str) or not re.fullmatch(r"[0-9a-f]{16}", v) or not int(v, 16)
            for v in ids.values()
        )
        or len(set(ids.values())) != len(ids)
    ):
        raise ValueError("invalid trace receipt IDs")
    if type(row.get("retrieve_ns")) is not int or row["retrieve_ns"] < 0:
        raise ValueError("invalid retrieval duration in trace receipt")
    pool = {(d["id"], d["revision"]) for d in rankings["search"]}
    if any((d["id"], d["revision"]) not in pool for d in rankings["retrieve"]):
        raise ValueError("result outside candidate pool")
    return row


def _receipts(path, roster, seen):
    rows = _index(path, _receipt)
    if {key: row["cutoff"] for key, row in rows.items()} != roster:
        raise ValueError("application disagrees with the independent roster")
    traces = {row["trace_id"]: row for row in rows.values()}
    if len(traces) != len(rows) or seen.intersection(traces):
        raise ValueError("duplicate application trace ID")
    seen.update(traces)
    return traces


def _projection(row, spans):
    """Check even partially stored spans. Only complete chains enter a comparison."""
    observed = {}
    ids = row["span_ids"]
    selected = []
    for span in spans:
        name = span.name
        if (
            name in observed
            or name not in ids
            or span.trace_id != row["trace_id"]
            or span.span_id != ids[name]
            or span.parent_id != ids.get(_PARENTS[name])
        ):
            raise ValueError("span disagrees with application trace")
        start, end = span.start_time_ns, span.end_time_ns
        if type(start) is not int or type(end) is not int or not 0 <= start <= end < 2**63:
            raise ValueError("invalid span interval")
        observed[name] = (start, end)
        if name == "answer":
            if span.to_dict()["status"]["code"] != "STATUS_CODE_OK":
                raise ValueError("unsuccessful root span")
            continue
        clean, key, cutoff, _ = _project_span(span, row["trace_id"])
        docs = json.loads(clean["attributes"]["mlflow.spanOutputs"])
        field = "hits" if name == "retrieve" else "candidates"
        hits = [{"id": d["id"], "revision": d["metadata"]["revision"]} for d in docs]
        if (key, cutoff, hits) != (row["id"], row["cutoff"], row[field]):
            raise ValueError("retriever inputs or ranking differ from application")
        if name == "retrieve" and span.end_time_ns - span.start_time_ns != row["retrieve_ns"]:
            raise ValueError("retrieval duration differs from application")
        selected.append(clean)
    for name, parent in _PARENTS.items():
        if name in observed and parent in observed:
            a, b = observed[parent]
            start, end = observed[name]
            if not a <= start <= end <= b:
                raise ValueError("span outside parent interval")
    if observed.keys() == ids.keys():
        return {
            "info": {"trace_id": row["trace_id"], "state": "OK"},
            "data": {"spans": selected},
        }


def _database(engine, experiment, run):
    from mlflow.entities import Span
    from sqlalchemy import text

    query = text("""
        SELECT t.request_id, t.experiment_id, t.status, s.span_id, s.parent_span_id,
               s.name, s.duration_ns, s.content
        FROM trace_info t
        JOIN trace_request_metadata m ON m.request_id = t.request_id
        LEFT JOIN spans s ON s.trace_id = t.request_id
        WHERE m.key = 'mlflow.sourceRun' AND m.value = :run
        ORDER BY t.request_id
    """)
    with engine.connect().execution_options(yield_per=300) as conn:
        rows = conn.execute(query, {"run": run})
        for trace_id, group in groupby(rows, key=lambda row: row.request_id):
            spans = []
            for row in group:
                if str(row.experiment_id) != experiment or row.status != "OK":
                    raise ValueError("wrong experiment or unsuccessful trace")
                if row.span_id is None:
                    continue
                span = Span.from_dict(json.loads(row.content, object_pairs_hook=_unique))
                if (span.span_id, span.parent_id, span.name) != (
                    row.span_id,
                    row.parent_span_id,
                    row.name,
                ) or span.end_time_ns - span.start_time_ns != row.duration_ns:
                    raise ValueError("span content and PostgreSQL columns disagree")
                spans.append(span)
            yield trace_id, spans


def _search(client, experiment, run, artifacts):
    _finished_at(client, experiment, run)
    token = None
    seen = set()
    while True:
        page = client.search_traces(
            locations=[experiment],
            run_id=run,
            include_spans=True,
            max_results=100,
            page_token=token,
        )
        for trace in page:
            trace_id = _check_info(trace.info, experiment, run)
            # In MLflow 3.19, absent location tags also select the artifact reader.
            location = trace.info.tags.get("mlflow.trace.spansLocation")
            if location in (None, "ARTIFACT_REPO"):
                artifacts.add(trace_id)
            elif location != "TRACKING_STORE":
                raise ValueError("unexpected span location in a fresh store")
            yield trace_id, trace.data.spans
        token = page.token
        if not token:
            return
        if token in seen:
            raise ValueError("repeated page token")
        seen.add(token)


def _collect(path, receipts, records):
    seen = set()
    complete = set()
    partial = spans_seen = 0
    start = perf_counter()
    with path.open("x", encoding="utf-8") as stream:
        for trace_id, spans in records:
            if trace_id not in receipts or trace_id in seen:
                raise ValueError("duplicate or unexpected trace")
            seen.add(trace_id)
            spans_seen += len(spans)
            trace = _projection(receipts[trace_id], spans)
            if trace is not None:
                complete.add(trace_id)
                print(json.dumps(trace, separators=(",", ":")), file=stream)
            elif spans:
                partial += 1
    return complete, {
        "traces": len(seen),
        "spans": spans_seen,
        "complete": len(complete),
        "partial": partial,
        "empty": len(seen) - len(complete) - partial,
        "absent": len(receipts) - len(seen),
        "seconds": round(perf_counter() - start, 6),
    }


def _measure(root, roster, command, home, sql, store, url):
    import mlflow

    for directory in ("raw", "sql", "sdk"):
        (root / directory).mkdir()
    experiment, runs, elapsed = _invoke(command, url, root / "raw", home)
    client = mlflow.MlflowClient(tracking_uri=url)
    report = {
        "mlflow": mlflow.__version__,
        "postgres": sql("SHOW server_version;"),
        "queries": len(roster),
        "command_seconds": elapsed,
    }
    seen = set()
    for side in _SIDES:
        name = f"{side}.jsonl"
        receipts = _receipts(root / "raw" / name, roster, seen)
        stored, database = _collect(
            root / "sql" / name, receipts, _database(store.engine, experiment, runs[side])
        )
        artifacts = set()
        read, sdk = _collect(
            root / "sdk" / name, receipts, _search(client, experiment, runs[side], artifacts)
        )
        report[side] = {
            "sql": database,
            "sdk": sdk,
            "sdk_only": len(read - stored),
            "sdk_only_via_artifacts": len((read - stored) & artifacts),
            "sql_only": len(stored - read),
            "latency_ns": {
                field: _percentiles([row[field] for row in receipts.values()])
                for field in ("elapsed_ns", "retrieve_ns")
            },
        }
    # A source-run join must not silently hide unassigned headers or stray spans.
    counts = sql("SELECT (SELECT count(*) FROM trace_info), count(*) FROM spans;")
    headers, spans = (sum(report[s]["sql"][k] for s in _SIDES) for k in ("traces", "spans"))
    if counts != f"{headers}|{spans}":
        raise ValueError("unaccounted PostgreSQL headers or spans")
    return report


def run(queries, out, command):
    from mlflow.store.tracking.sqlalchemy_store import SqlAlchemyStore

    if os.path.lexists(out):
        raise FileExistsError(f"Output already exists: {out}")
    roster = _index(queries, _cutoff)
    if not roster or not command:
        raise ValueError("expected a nonempty roster and a retriever command")
    with TemporaryDirectory(dir=out.parent) as tmp:
        home = Path(tmp).resolve()
        root = home / "pair"
        root.mkdir(mode=0o700)
        with ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ, MLFLOW_ENABLE_TELEMETRY="false"))
            sql, uri = stack.enter_context(local_database())
            store = SqlAlchemyStore(uri, (home / "artifacts").as_uri())
            stack.callback(store.engine.dispose)
            url = stack.enter_context(tracking_server(store))
            env = local_client_env(url, home)
            env["PATH"] = os.environ.get("PATH", os.defpath)
            with patch.dict(os.environ, env, clear=True):
                report = _measure(root, roster, command, home, sql, store, url)
        (root / "study.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        if os.path.lexists(out):
            raise FileExistsError(f"Output already exists: {out}")
        root.rename(out)
    return report


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, usage="%(prog)s queries --out DIR -- COMMAND [ARGS ...]"
    )
    parser.add_argument("queries", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    argv = sys.argv[1:]
    split = argv.index("--") if "--" in argv else len(argv)
    args = parser.parse_args(argv[:split])
    try:
        report = run(args.queries, args.out, argv[split + 1 :])
    except (OSError, RuntimeError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
