"""Measure the span content MLflow fetches to recompute usage as one trace grows."""
import argparse
from contextlib import ExitStack
import gzip
from importlib.metadata import version
from itertools import count
import json
from pathlib import Path
import platform
from statistics import median
from time import perf_counter_ns
from types import SimpleNamespace
from unittest.mock import patch

from bench.ingestion.agent_trace import build_trace, verify_totals, verify_trace
from bench.ingestion.usage_projection import install_projection, projected_usage
from bench.shared.cli import positive_int
from bench.shared.local_postgres import db_sql, local_database
from bench.shared.mlflow_driver import open_store


MODES = ("single", "eight", "whole")
BATCH_SIZES = {"single": 1, "two": 2, "four": 4, "eight": 8, "sixteen": 16, "whole": None}


def replay_order(modes, index):
    """Rotate batch positions and alternate the leading reader for each batch."""
    for position in range(len(modes)):
        batch = (position + index) % len(modes)
        yield modes[batch], (batch + index) % 2 == 1


def summarize_reads(lengths, batches, observed):
    """Reconcile returned content with the final byte length of every immutable span."""
    prior = set()
    reads = []
    for call, (ids, rows) in enumerate(zip(batches, observed, strict=True), 1):
        current = set(ids)
        if not current or len(ids) != len(current) or current & prior:
            raise ValueError("Each span must be written exactly once")
        if rows:
            if rows.keys() != prior | current or any(lengths.get(i) != n for i, n in rows.items()):
                raise ValueError("Recompute read differs from the committed span IDs or byte lengths")
            reads.append({
                "call": call,
                "historical_rows": len(prior), "historical_bytes": sum(rows[i] for i in prior),
                "current_rows": len(current), "current_bytes": sum(rows[i] for i in current),
            })
        prior.update(current)
    if prior != lengths.keys():
        raise ValueError("Readback does not match the submitted spans")
    totals = {key: sum(r[key] for r in reads)
              for key in ("historical_rows", "historical_bytes", "current_rows", "current_bytes")}
    return {"stored_bytes": sum(lengths.values()), "calls": len(batches),
            "queries": len(reads), "reads": reads, **totals}


def _batches(spans, mode):
    ordered = spans[1:] + spans[:1]  # The enclosing agent span finishes last.
    size = BATCH_SIZES[mode] or len(ordered)
    return [ordered[i:i + size] for i in range(0, len(ordered), size)]


def _check_summaries(session, spans):
    """Check every summary against the two original attributes, including nodes with neither."""
    from mlflow.store.tracking.dbmodels.models import SqlSpan
    from mlflow.tracing.constant import SpanAttributeKey
    from sqlalchemy import column

    rows = dict(session.query(SqlSpan.span_id, column("usage_summary"))
                .filter(SqlSpan.trace_id == spans[0].trace_id).all())
    keys = (SpanAttributeKey.CHAT_USAGE, SpanAttributeKey.LLM_COST)
    for span in spans:
        attrs = span.to_dict()["attributes"]
        expected = {"attributes": {k: attrs.get(k) for k in keys}} if any(k in attrs for k in keys) else {}
        if json.loads(rows[span.span_id]) != expected:
            raise RuntimeError(f"Unexpected summary for span {span.span_id}")
    return {k: len(v.encode("utf-8")) for k, v in rows.items()}


def _diagnose(store, experiment, spans, mode, projected):
    from mlflow.store.tracking.dbmodels.models import SqlSpan
    from sqlalchemy import func

    trace_id = spans[0].trace_id
    batches = _batches(spans, mode)
    original = store._stored_span_rows_query
    observations = []

    def observe(session, trace_ids):
        query = original(session, trace_ids)

        def stream(size):
            if observations[-1] is not None:
                raise RuntimeError("More than one recompute query in this call")
            rows = observations[-1] = {}
            for row in query.yield_per(size):
                tid, ident, _, content = row
                if tid != trace_id or ident in rows:
                    raise RuntimeError("Unexpected trace or duplicate span in stored rows")
                rows[ident] = len(content.encode("utf-8"))
                yield row

        return SimpleNamespace(yield_per=stream)

    steps = 0
    with patch.object(store, "_stored_span_rows_query", new=observe):
        for index, batch in enumerate(batches):
            observations.append(None)
            store.log_spans(experiment, batch)
            models = sum(s.span_type == "LLM" for s in batch)
            if bool(observations[-1]) != (index > 0 and models > 0):
                raise RuntimeError("Unexpected recompute schedule on the pinned store")
            steps += models
            verify_totals(store, trace_id, steps)
    with store.ManagedSessionMaker() as session:
        original_lengths = dict(session.query(SqlSpan.span_id, func.octet_length(SqlSpan.content))
                                .filter(SqlSpan.trace_id == trace_id).all())
        lengths = _check_summaries(session, spans) if projected else original_lengths
    batches = [[s.span_id for s in batch] for batch in batches]
    audit = summarize_reads(lengths, batches, observations)
    if projected:
        audit["summary_bytes"] = audit["stored_bytes"]
        audit["stored_bytes"] = sum(original_lengths.values())
    return {**audit, **verify_trace(store, spans)}


def _time_trace(store, experiment, spans, mode):
    times = []
    for batch in _batches(spans, mode):
        start = perf_counter_ns()
        store.log_spans(experiment, batch)
        times.append(perf_counter_ns() - start)
    verify_trace(store, spans)
    return times


def run(sizes=(32, 64, 128), growth_bytes=8192, rounds=3, *, compare_projection=False, modes=MODES):
    if not sizes or len(set(sizes)) != len(sizes) or min(sizes) < 1 or growth_bytes < 0 or rounds < 1:
        raise ValueError("Use distinct positive step counts, nonnegative growth and positive rounds")
    report = {"packages": {p: version(p) for p in ("mlflow", "SQLAlchemy", "psycopg2-binary")},
              "system": platform.system(), "python": platform.python_version(), "rounds": rounds,
              "growth_bytes": growth_bytes, "cases": []}
    series = count(1)
    with local_database() as (sql, uri), ExitStack() as stack:
        report["postgres"] = sql("SHOW server_version")
        stores = {"stock": stack.enter_context(open_store(uri))}
        if compare_projection:
            from sqlalchemy.engine import make_url

            # Keep trigger overhead out of the stock measurement.
            sql("CREATE DATABASE projected")
            projected_uri = make_url(uri).set(database="projected").render_as_string(hide_password=False)
            stores["projected"] = stack.enter_context(open_store(projected_uri))
            install_projection(db_sql(sql, "projected"))
            stack.enter_context(projected_usage(stores["projected"]))
        experiments = {name: store.create_experiment("agent-reads") for name, store in stores.items()}
        for steps in sizes:
            cases = {}
            for mode in modes:
                trace = build_trace(next(series), steps, growth_bytes)
                for reader, store in stores.items():
                    audit = _diagnose(store, experiments[reader], trace, mode, reader == "projected")
                    cases[mode, reader] = {"steps": steps, "mode": mode, "reader": reader,
                                           **audit, "elapsed_ns": [], "call_ns": []}
            if len({c["stored_bytes"] for c in cases.values()}) != 1:
                raise RuntimeError("Export batching changed the stored trace size")
            for index in range(rounds):
                for mode, projected_first in replay_order(modes, index):
                    trace = build_trace(next(series), steps, growth_bytes)
                    readers = reversed(stores) if projected_first else stores
                    for reader in readers:
                        times = _time_trace(stores[reader], experiments[reader], trace, mode)
                        cases[mode, reader]["call_ns"].append(times)
                        cases[mode, reader]["elapsed_ns"].append(sum(times))
            report["cases"].extend(cases.values())
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", nargs="+", type=positive_int, default=[32, 64, 128])
    parser.add_argument("--growth-bytes", type=positive_int, default=8192)
    parser.add_argument("--rounds", type=positive_int, default=3)
    parser.add_argument("--compare-projection", action="store_true",
                        help="pair each replay with a PostgreSQL usage summary in a second database")
    parser.add_argument("--output", type=Path, help="write JSON or JSON.gz with per-call observations")
    args = parser.parse_args()
    report = run(args.steps, args.growth_bytes, args.rounds, compare_projection=args.compare_projection)
    if args.output:
        opener = gzip.open if args.output.suffix == ".gz" else open
        with opener(args.output, "wt", encoding="utf-8") as stream:
            json.dump(report, stream, separators=(",", ":"))
            stream.write("\n")
    print("| Steps | Batch | Reader | Calls | Recompute SELECTs | Stored MiB | Prior MiB | Current MiB | Write ms |")
    print("| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for c in report["cases"]:
        print(f"| {c['steps']} | {c['mode']} | {c['reader']} | {c['calls']} | {c['queries']} | "
              f"{c['stored_bytes']/2**20:.2f} | {c['historical_bytes']/2**20:.2f} | "
              f"{c['current_bytes']/2**20:.2f} | {median(c['elapsed_ns'])/1e6:.1f} |")


if __name__ == "__main__":
    main()
