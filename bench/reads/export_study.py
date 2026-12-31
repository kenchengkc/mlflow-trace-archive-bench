"""Measure the public retrieval exporter against two runs before and after local archival."""

import argparse
import filecmp
import json
import logging
import os
import platform
import subprocess
import sys
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch

from bench.reads.archive_read_api import tracking_api
from bench.reads.retrieval_roundtrip import _retrieval_span, read_cases
from bench.reads.s3_read_fixture import (
    archive_read_fixture,
    s3_transport,
    verify_s3_objects,
    verify_storage_routes,
)
from bench.shared.local_postgres import local_database
from bench.shared.local_s3 import local_s3
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store

# Detect accidental retention of either document content or trace metadata.
_CANARY = "private-retrieval-fixture"
_BODY = (_CANARY + " ").ljust(512, "x")


def _cases(cases, copies):
    for copy in range(copies):
        for key, cutoff, hits in cases:
            yield key if copies == 1 else f"{copy}/{key}", cutoff, hits


def _seed(store, experiment, name, series, cases):
    from mlflow.entities import RunStatus

    run = store.create_run(experiment, "test", 1700000000000, [], name)
    run_id = run.info.run_id
    expected = {}
    for i, case in enumerate(cases):
        span = _retrieval_span(i, *case, series=series, body=_BODY)
        store.log_spans(experiment, [span])
        info = store.get_trace_info(span.trace_id)
        info.trace_metadata.update({"mlflow.sourceRun": run_id, "private": _CANARY})
        store.start_trace(info)
        expected[span.trace_id] = case
    store.update_run_info(run_id, RunStatus.FINISHED, 1700000001000, None)
    return run_id, expected


def _verify(path, expected, run_id):
    """Check the on-disk result against the inputs, independently of the export counters."""
    seen = set()
    with path.open(encoding="utf-8") as lines:
        for line in lines:
            if _CANARY in line or run_id in line:
                raise RuntimeError("private fixture fields reached the projection")
            row = json.loads(line)
            trace_id = row["info"]["trace_id"]
            if trace_id in seen or trace_id not in expected:
                raise RuntimeError("unexpected trace ID in projection")
            seen.add(trace_id)
            key, cutoff, hits = expected[trace_id]
            (span,) = row["data"]["spans"]
            attrs = span["attributes"]
            inputs = json.loads(attrs["mlflow.spanInputs"])
            docs = json.loads(attrs["mlflow.spanOutputs"])
            projected = [{"id": d["id"], "metadata": {"revision": d["revision"]}} for d in hits]
            if inputs != {"query_id": key, "cutoff": cutoff} or docs != projected:
                raise RuntimeError("projection changed the query or ordered document references")
    if seen != expected.keys():
        raise RuntimeError("missing trace in projection")


def local_client_env(url, home):
    """Keep local clients isolated from tracking credentials and proxies."""
    return {
        "HOME": str(home),
        "NO_PROXY": "127.0.0.1",
        "no_proxy": "127.0.0.1",
        "MLFLOW_TRACKING_URI": url,
        "MLFLOW_ENABLE_TELEMETRY": "false",
        "MLFLOW_DISABLE_AGENT_HINT": "1",
    }


def measure_export(
    url, experiment, roster, path, run_id, page_size, *, batch, endpoint=None, candidate_span=None
):
    from flask import request_started
    from mlflow.server import app

    # The server receives only this subprocess's requests during a measured export.
    requests = 0

    def count(sender, **kwargs):
        nonlocal requests
        requests += 1

    command = [
        sys.executable,
        "-m",
        "bench.reads.export_retrieval",
        str(roster.absolute()),
        "--out",
        str(path.absolute()),
        "--experiment-id",
        experiment,
        "--run-id",
        run_id,
        "--retriever",
        "retrieve",
        "--page-size",
        str(page_size),
    ]
    if batch:
        command.append("--batch")
    if candidate_span is not None:
        command.extend(["--candidate-span", candidate_span])
    with (
        request_started.connected_to(count, app),
        s3_transport(endpoint.url, 0) if endpoint else nullcontext() as attempts,
    ):
        start = perf_counter()
        result = subprocess.run(
            command,
            cwd=Path(__file__).resolve().parents[2],
            env=local_client_env(url, roster.parent),
            capture_output=True,
            text=True,
        )
        elapsed = perf_counter() - start
    if result.returncode:
        raise RuntimeError(f"export failed: {result.stderr.strip()}")
    report = {**json.loads(result.stdout), "seconds": round(elapsed, 6), "http_requests": requests}
    if attempts is not None:
        report["s3_requests"] = dict(attempts)
    return report


def _measure(sql, uri, store, cases, copies, page_size, staging, archive, endpoint):
    experiment = store.create_experiment("rollout")
    roster = staging / "queries.jsonl"
    with roster.open("x", encoding="utf-8") as stream:
        for key, cutoff, _ in _cases(cases["baseline"], copies):
            print(json.dumps({"id": key, "cutoff": cutoff}), file=stream)
    start = perf_counter()
    runs = {
        name: _seed(store, experiment, name, series, _cases(rows, copies))
        for series, (name, rows) in enumerate(cases.items(), start=2)
    }
    report = {
        "mlflow": MLFLOW_VERSION,
        "python": platform.python_version(),
        "postgres": sql("SHOW server_version;").strip(),
        "copies": copies,
        "document_bytes": len(_BODY),
        "page_size": page_size,
        "seed_seconds": round(perf_counter() - start, 6),
    }
    expected = {key: value for _, records in runs.values() for key, value in records.items()}
    destination = f"s3://{endpoint.bucket}/retrieval" if endpoint else archive.as_uri()
    with tracking_api(uri, archive.as_uri()) as api:
        for phase in ("database", "archive"):
            archived = phase == "archive"
            if archived:
                start = perf_counter()
                for offset in range(0, len(expected), 1000):
                    archive_read_fixture(store, destination, min(1000, len(expected) - offset))
                report["archive_seconds"] = round(perf_counter() - start, 6)
                if endpoint:
                    inventory = verify_s3_objects(
                        endpoint.client, expected, experiment, destination
                    )
                    report["s3"] = {"server": endpoint.version, **inventory}
            report[phase] = verify_storage_routes(
                sql, expected, experiment, destination if archived else None
            )
            for name, (run_id, records) in runs.items():
                path = (
                    staging / "pair" / f"{name}.jsonl" if archived else staging / f"{name}.before"
                )
                other = staging / "batched"
                # Reverse the order on the second run to vary which path reads a warm cohort.
                measurements = {}
                for batch in (False, True) if name == "baseline" else (True, False):
                    exported = other if batch else path
                    measurements["batch" if batch else "single"] = measure_export(
                        api.url,
                        experiment,
                        roster,
                        exported,
                        run_id,
                        page_size,
                        batch=batch,
                        endpoint=endpoint,
                    )
                    _verify(exported, records, run_id)
                report[phase][name] = measurements
                if not filecmp.cmp(other, path, shallow=False):
                    raise RuntimeError("batching changed the exported trace file")
                other.unlink()
                if archived and not filecmp.cmp(staging / f"{name}.before", path, shallow=False):
                    raise RuntimeError("archival changed the exported trace file")
    return report


def run(queries, baseline, challenger, out, *, copies=1, page_size=100, s3=False):
    if os.path.lexists(out):
        raise FileExistsError(f"Output already exists: {out}")
    if copies < 1 or not 1 <= page_size <= 50000:
        raise ValueError("positive copy count and page size between 1 and 50000 required")
    cases = {
        "baseline": read_cases(queries, baseline),
        "challenger": read_cases(queries, challenger),
    }
    with TemporaryDirectory(dir=out.parent) as tmp:
        staging = Path(tmp)
        pair = staging / "pair"
        pair.mkdir(mode=0o700)
        with (
            patch.dict(os.environ, MLFLOW_ENABLE_TELEMETRY="false"),
            local_database() as (sql, uri),
            open_store(uri) as store,
            TemporaryDirectory() as archive,
            local_s3() if s3 else nullcontext() as endpoint,
        ):
            report = _measure(
                sql,
                uri,
                store,
                cases,
                copies,
                page_size,
                staging,
                Path(archive).resolve(),
                endpoint,
            )
        if os.path.lexists(out):
            raise FileExistsError(f"Output already exists: {out}")
        pair.rename(out)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("queries", type=Path)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("challenger", type=Path)
    parser.add_argument(
        "--out", type=Path, required=True, help="new directory for the verified pair"
    )
    parser.add_argument(
        "--copies", type=int, default=1, help="repeat with distinct query IDs for load testing"
    )
    parser.add_argument("--page-size", type=int, default=100)
    parser.add_argument(
        "--s3",
        action="store_true",
        help="archive to a local rclone S3 endpoint and count object requests",
    )
    args = parser.parse_args()
    logging.getLogger("werkzeug").setLevel(logging.WARNING)
    try:
        report = run(**vars(args))
    except (OSError, RuntimeError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
