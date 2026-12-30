"""Round-trip a Revision Index run through MLflow, PostgreSQL and a local trace archive."""

import argparse
import json
import os
import platform
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns
from unittest.mock import patch

from bench.ingestion.chunk_ingest import build_span
from bench.reads.s3_read_fixture import (
    _header,
    archive_read_fixture,
    verify_storage_routes,
    verify_trace_read,
)
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store


def _unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate JSON key")
    return obj


def _id(row):
    if not isinstance(row, dict) or not isinstance(row.get("id"), str) or not row["id"]:
        raise ValueError("expected a nonempty string id")
    row["id"].encode("utf-8")
    return row["id"]


def _rows(path, decode):
    with path.open(encoding="utf-8") as lines:
        for number, line in enumerate(lines, 1):
            if not line.strip():
                continue
            try:
                row = json.loads(line, object_pairs_hook=_unique)
                yield number, _id(row), decode(row)
            except ValueError as exc:
                raise ValueError(f"{path}:{number}: {exc}") from exc


def _index(path, decode):
    values = {}
    for number, key, value in _rows(path, decode):
        if key in values:
            raise ValueError(f"{path}:{number}: duplicate query id")
        values[key] = value
    return values


def _cutoff(row):
    cutoff = row.get("cutoff")
    if type(cutoff) is not int or not -(2**63) <= cutoff < 2**63:
        raise ValueError("expected a signed 64-bit cutoff")
    return cutoff


def _hits(row):
    if row.keys() != {"id", "hits"} or not isinstance(row["hits"], list):
        raise ValueError("expected id and a hits array")
    seen = set()
    for hit in row["hits"]:
        doc_id = _id(hit)
        revision = hit.get("revision")
        if (
            hit.keys() != {"id", "revision"}
            or type(revision) is not int
            or not 0 <= revision < 2**63
        ):
            raise ValueError(
                "expected a document id and a nonnegative revision within OTLP int64 range"
            )
        if (doc_id, revision) in seen:
            raise ValueError("duplicate document revision")
        seen.add((doc_id, revision))
    return row["hits"]


def read_cases(queries: Path, run: Path) -> list:
    """Join by query ID and retain only the cutoff and ordered document references."""
    cutoffs = _index(queries, _cutoff)
    results = _index(run, _hits)
    if not cutoffs or cutoffs.keys() != results.keys():
        raise ValueError("expected matching, nonempty sets of query IDs")
    return [(key, cutoff, results[key]) for key, cutoff in cutoffs.items()]


def _retrieval_span(index, query_id, cutoff, hits, *, series=1, body=""):
    from mlflow.entities import Document, Span, SpanType
    from mlflow.tracing.constant import SpanAttributeKey

    docs = [
        Document(id=hit["id"], metadata={"revision": hit["revision"]}, page_content=body).to_dict()
        for hit in hits
    ]
    # The fixture clock drives archive retention. The original cutoff stays in application ticks.
    data = build_span(series, index, None).to_dict()
    data["name"] = "retrieve"
    data["attributes"].update(
        {
            SpanAttributeKey.SPAN_TYPE: json.dumps(SpanType.RETRIEVER),
            SpanAttributeKey.INPUTS: json.dumps(
                {"query_id": query_id, "cutoff": cutoff}, ensure_ascii=False
            ),
            SpanAttributeKey.OUTPUTS: json.dumps(docs, ensure_ascii=False),
        }
    )
    return Span.from_dict(data)


def _measure(sql, store, cases, archive, stream):
    from mlflow.entities import TraceState
    from mlflow.tracing.constant import TraceTagKey
    from mlflow.tracing.otel.otel_archival import TRACE_ARCHIVAL_FILENAME

    experiment = store.create_experiment("retrieval")
    expected = {}
    timings = {"log_spans": 0, "get_trace_before": 0, "get_trace_after": 0}
    for index, case in enumerate(cases):
        span = _retrieval_span(index, *case)
        trace_id = span.trace_id
        start = perf_counter_ns()
        store.log_spans(experiment, [span])
        timings["log_spans"] += perf_counter_ns() - start
        start = perf_counter_ns()
        trace = store.get_trace(trace_id)
        timings["get_trace_before"] += perf_counter_ns() - start
        if trace.info.state != TraceState.OK:
            raise RuntimeError(f"Unsuccessful retrieval trace {trace_id}")
        expected[trace_id] = {
            "experiment_id": experiment,
            "header": _header(trace.info),
            "span": span.to_dict(),
        }
        verify_trace_read(trace, trace_id, expected)

    before = verify_storage_routes(sql, expected, experiment)
    uri = archive.as_uri()
    start = perf_counter_ns()
    archive_read_fixture(store, uri, len(cases))
    timings["archive_traces"] = perf_counter_ns() - start
    after = verify_storage_routes(sql, expected, experiment, uri)
    for trace_id in expected:
        start = perf_counter_ns()
        trace = store.get_trace(trace_id)
        timings["get_trace_after"] += perf_counter_ns() - start
        verify_trace_read(trace, trace_id, expected, uri)
        # Keep the verified storage route without exporting temporary local paths.
        route = TraceTagKey.SPANS_LOCATION
        trace.info.tags = {route: trace.info.tags[route]}
        print(trace.to_json(), file=stream)

    return {
        "mlflow": MLFLOW_VERSION,
        "postgres": sql("SHOW server_version"),
        "python": platform.python_version(),
        "traces": len(cases),
        "hits": sum(len(hits) for _, _, hits in cases),
        "empty_results": sum(not hits for _, _, hits in cases),
        "database_span_bytes": before["database_span_bytes"],
        "cleared_span_rows": after["cleared_span_rows"],
        "archive_bytes": sum(
            path.stat().st_size for path in archive.rglob(TRACE_ARCHIVAL_FILENAME)
        ),
        "timings_ns": timings,
    }


def run(queries: Path, results: Path, out: Path) -> dict:
    if os.path.lexists(out):
        raise FileExistsError(f"Output already exists: {out}")
    cases = read_cases(queries, results)
    with TemporaryDirectory(dir=out.parent) as staging:
        export = Path(staging) / "traces.jsonl"
        with (
            patch.dict(os.environ, MLFLOW_ENABLE_TELEMETRY="false"),
            local_database() as (sql, db_uri),
            open_store(db_uri) as store,
            TemporaryDirectory() as archive,
            export.open("x", encoding="utf-8") as stream,
        ):
            report = _measure(sql, store, cases, Path(archive).resolve(), stream)
        report["jsonl_bytes"] = export.stat().st_size
        os.link(export, out)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("queries", type=Path, help="Revision Index query JSONL with id and cutoff")
    parser.add_argument("run", type=Path, help="recorded run JSONL with id and ordered hits")
    parser.add_argument("--out", required=True, type=Path, help="new path for MLflow trace JSONL")
    args = parser.parse_args()
    try:
        report = run(args.queries, args.run, args.out)
    except (OSError, RuntimeError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
