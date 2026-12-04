"""Measure public MLflow SDK retries when an archive contains malformed protobuf."""
import argparse
from contextlib import closing
import gzip
from hashlib import sha256
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import sqlite3
from tempfile import TemporaryDirectory
from time import perf_counter_ns
from unittest.mock import patch

from bench.reads.archive_read_api import tracking_api
from bench.reads.s3_read_fixture import (
    archive_object_key, archive_read_fixture, s3_transport, seed_read_fixture, verify_trace_read,
)
from bench.shared.local_s3 import local_s3
from bench.shared.mlflow_driver import open_store


def observe(operation, client, experiment, subject, expected, archive_uri, endpoint, path_ids,
            settings, restore=None):
    from flask import g, request, request_finished, request_started
    from mlflow.exceptions import MlflowException
    from mlflow.server import app

    s3 = []
    wire = []
    restored = False

    def started(sender, **kwargs):
        g.sdk_retry_start = perf_counter_ns() - start, len(s3)

    def finished(sender, response, **kwargs):
        nonlocal restored
        begin_ns, begin_s3 = g.sdk_retry_start
        wire.append({
            "method": request.method, "path": request.path, "started_ns": begin_ns,
            "finished_ns": perf_counter_ns() - start, "status": response.status_code,
            "error_code": response.get_json()["error_code"] if response.status_code >= 400 else None,
            "s3_range": (begin_s3, len(s3)),
        })
        if restore and not restored and (response.status_code, wire[-1]["error_code"]) == (500, "INVALID_STATE"):
            restore()
            restored = True

    traces = None
    error = None
    with (patch.dict(os.environ, settings), s3_transport(endpoint.url, 0, record=s3),
          request_started.connected_to(started, app), request_finished.connected_to(finished, app)):
        start = perf_counter_ns()
        try:
            if operation == "get_trace":
                traces = [client.get_trace(subject, display=False)]
            else:
                traces = client.search_traces(locations=[experiment], include_spans=operation == "search_full")
        except MlflowException as exc:
            error = {"exception": type(exc).__name__, "error_code": exc.error_code}
        elapsed = perf_counter_ns() - start

    # Match each response with the HEAD/GET pairs sent during its own Flask request.
    # The transient control's repair PUT takes place after the first failed request's reads.
    reads = 0
    for row in wire:
        first, end = row.pop("s3_range")
        calls = s3[first:end]
        if len(calls) % 2:
            raise RuntimeError(f"Incomplete HEAD/GET pair: {calls}")
        downloads = []
        for head, get in zip(calls[::2], calls[1::2], strict=True):
            if (head["method"], get["method"], head["status"], get["status"]) != ("HEAD", "GET", 200, 200):
                raise RuntimeError(f"Unexpected archive responses: {head}, {get}")
            if head["path"] != get["path"] or get["path"] not in path_ids:
                raise RuntimeError(f"Unexpected archive object: {head}, {get}")
            downloads.append(path_ids[get["path"]])
        row["s3_get_ids"] = downloads
        reads += len(downloads)
    puts = [call for call in s3 if call["method"] == "PUT"]
    if (restored != bool(restore) or len(puts) != int(restored) or len(s3) != 2 * reads + len(puts)
            or any(call["status"] != 200 or path_ids.get(call["path"]) != subject for call in puts)):
        raise RuntimeError(f"Unexpected storage activity outside the tracking reads: {puts}")

    ids = None
    if traces is not None:
        ids = [trace.info.trace_id for trace in traces]
        for trace, ident in zip(traces, ids, strict=True):
            verify_trace_read(trace, ident, expected, archive_uri, missing=operation == "search_metadata")
    return {"elapsed_ns": elapsed, "tracking_requests": len(wire), "s3_heads": reads, "s3_gets": reads,
            "repair_puts": len(puts), "returned_ids": ids, "sdk_error": error, "wire": wire}


def check(case, search_ids, traversal, subject):
    operation = case["operation"]
    state = case["state"]
    budget = case["max_retries"]
    meta = operation == "search_metadata"
    single = operation == "get_trace"
    failed = (state == "persistent" and not meta) or (state == "transient" and budget == 0)
    errors = budget + 1 if state == "persistent" and not meta else int(state == "transient")
    successful_reads = int(not failed and not meta)
    expected_ids = [subject] if single else search_ids
    expected_error = {"exception": "RestException", "error_code": "INVALID_STATE"} if failed else None
    if case["returned_ids"] != (None if failed else expected_ids) or case["sdk_error"] != expected_error:
        raise RuntimeError(f"Unexpected SDK result for {state}/{operation}: {case['sdk_error']}, {case['returned_ids']}")

    base = "/api/3.0/mlflow/traces/"
    metadata_route = ("GET", base + subject) if single else ("POST", base + "search")
    expected_wire = [(*metadata_route, 200, None, [])]
    route = base + ("get" if single else "batchGet")
    gets = [subject] if single else traversal
    expected_wire += [("GET", route, 500, "INVALID_STATE", gets)] * errors
    expected_wire += [("GET", route, 200, None, gets)] * successful_reads
    actual = [(r["method"], r["path"], r["status"], r["error_code"], r["s3_get_ids"]) for r in case["wire"]]
    if actual != expected_wire:
        raise RuntimeError(f"Unexpected request attempts for {state}/{operation}: {actual}")


def run(traces=10, stock_delay=False):
    import mlflow
    from mlflow.environment_variables import (
        _MLFLOW_SEARCH_TRACES_MAX_BATCH_SIZE as batch_size,
        MLFLOW_HTTP_REQUEST_BACKOFF_FACTOR as factor,
        MLFLOW_HTTP_REQUEST_BACKOFF_JITTER as jitter,
        MLFLOW_HTTP_REQUEST_MAX_RETRIES as retries,
    )

    if not 2 <= traces <= batch_size.default or traces > batch_size.get():
        raise ValueError(f"--traces must fit one SDK minibatch (2 through {min(batch_size.get(), batch_size.default)})")
    defaults = {v.name: v.default for v in (retries, factor, jitter)}
    dependencies = {p: version(p) for p in ("SQLAlchemy", "requests", "urllib3", "boto3", "botocore")}
    report = {
        "packages": {"mlflow": mlflow.__version__, **dependencies},
        "sqlite": sqlite3.sqlite_version, "system": platform.system(), "architecture": platform.machine(),
        "traces": traces, "padding_bytes": 65536, "default_retry_settings": defaults,
        "search_minibatch_size": batch_size.get(), "stock_delay": stock_delay, "cases": [],
    }
    with TemporaryDirectory() as tmp, local_s3() as endpoint:
        uri = f"sqlite:///{tmp}/tracking.db"
        archive_uri = f"s3://{endpoint.bucket}/sdk-retries"
        with open_store(uri) as store:
            experiment, expected = seed_read_fixture(store, traces, report["padding_bytes"])
            archive_read_fixture(store, archive_uri, traces)
        keys = {i: archive_object_key(archive_uri, experiment, i) for i in expected}
        paths = {f"/{endpoint.bucket}/{key}": i for i, key in keys.items()}
        search_ids = sorted(expected, key=lambda i: int(expected[i]["span"]["start_time_unix_nano"]), reverse=True)
        report.update(s3_server=endpoint.version, expected_search_order=search_ids)

        with tracking_api(uri, Path(tmp, "artifacts").as_uri()) as api:
            client = mlflow.MlflowClient(tracking_uri=api.url)

            def read(state, operation, budget, subject, restore=None):
                backoff = factor.default if stock_delay else 0
                noise = jitter.default if stock_delay else 0
                settings = {retries.name: str(budget), factor.name: str(backoff), jitter.name: str(noise)}
                receipt = observe(operation, client, experiment, subject, expected, archive_uri, endpoint,
                                  paths, settings, restore)
                return {"state": state, "operation": operation, "max_retries": budget, "backoff_factor": backoff,
                        "backoff_jitter": noise, **receipt}

            clean = read("clean", "search_full", retries.default, None)
            traversal = [i for request in clean["wire"] for i in request["s3_get_ids"]]
            if len(traversal) != traces or set(traversal) != expected.keys():
                raise RuntimeError("Clean search did not read every archived trace exactly once")
            subject = traversal[-1]
            check(clean, search_ids, traversal, subject)
            report.update(clean_search=clean, archive_get_order=traversal, bad_id=subject)
            obj = {"Bucket": endpoint.bucket, "Key": keys[subject]}

            def put(body):
                endpoint.client.put_object(**obj, Body=body, ChecksumAlgorithm="CRC32")

            def original_body():
                with closing(endpoint.client.get_object(**obj, ChecksumMode="ENABLED")["Body"]) as body:
                    return body.read()

            def record(state, operation, budget, restore=None):
                case = read(state, operation, budget, subject, restore)
                check(case, search_ids, traversal, subject)
                report["cases"].append(case)

            original = original_body()
            report["original_sha256"] = sha256(original).hexdigest()
            if not stock_delay:
                record("clean", "get_trace", retries.default)
            try:
                put(b"\xff")
                if stock_delay:
                    record("persistent", "search_full", retries.default)
                else:
                    for budget in (0, retries.default):
                        for operation in ("get_trace", "search_full", "search_metadata"):
                            record("persistent", operation, budget)
                    for budget in (0, retries.default):
                        put(b"\xff")
                        record("transient", "search_full", budget, restore=lambda: put(original))
            finally:
                put(original)
            if original_body() != original:
                raise RuntimeError("Restored archive bytes differ from the clean fixture")
            if not stock_delay:
                record("restored", "get_trace", retries.default)
                record("restored", "search_full", retries.default)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--traces", type=int, default=10, help="trace count within one stock SDK minibatch (default 10)")
    parser.add_argument("--stock-delay", action="store_true",
                        help="time one persistent search with MLflow's default retry delays (several minutes)")
    parser.add_argument("--output", type=Path, help="save observed requests and results as JSON or JSON.gz")
    args = parser.parse_args()
    report = run(args.traces, args.stock_delay)
    if args.output:
        opener = gzip.open if args.output.suffix == ".gz" else open
        with opener(args.output, "wt", encoding="utf-8") as out:
            json.dump(report, out, indent=2)
            out.write("\n")
    print("state  operation  retries  tracking  archive_gets  elapsed_ms  sdk")
    for case in [report["clean_search"], *report["cases"]]:
        print(case["state"], case["operation"], case["max_retries"], case["tracking_requests"], case["s3_gets"],
              f"{case['elapsed_ns'] / 1e6:.2f}", (case["sdk_error"] or {}).get("error_code", "OK"), sep="  ")


if __name__ == "__main__":
    main()
