"""Compare stock trace search with an opt-in batch response that returns per-trace errors."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import gzip
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import sqlite3
from tempfile import TemporaryDirectory
from time import perf_counter_ns, sleep
from unittest.mock import patch

from bench.reads.partial_batch_api import partial_api
from bench.reads.partial_batch_client import iter_partial_batches
from bench.reads.s3_read_fixture import (
    archive_object_key, archive_read_fixture, s3_transport, seed_read_fixture, verify_trace_read,
)
from bench.shared.cli import positive_int
from bench.shared.local_s3 import local_s3
from bench.shared.mlflow_driver import open_store


READERS = ("stock", "partial")
ROUTE = "/api/3.0/mlflow/traces/"


@contextmanager
def tracking_wire(endpoint, path_ids, repaired_id, repair, repair_after, repair_seconds):
    from flask import g, request, request_finished, request_started
    from mlflow.server import app

    storage = []
    wire = []
    repaired = False
    timing = {}

    def timed_repair():
        deadline = start + int(repair_seconds * 1e9)
        while (remaining := deadline - perf_counter_ns()) > 0:
            sleep(remaining / 1e9)
        timing["repair_started_ns"] = perf_counter_ns() - start
        repair()
        timing["repair_finished_ns"] = perf_counter_ns() - start

    def started(sender, **kwargs):
        g.partial_study_start = len(storage)
        if repair_seconds is not None:
            g.started_ns = perf_counter_ns() - start

    def finished(sender, response, **kwargs):
        nonlocal repaired, repair_after
        row = {
            "method": request.method, "path": request.path, "ids": request.args.getlist("trace_ids"),
            "opt_in": request.headers.get("X-MLflow-Bench-Partial-Results") == "1",
            "status": response.status_code, "body_bytes": response.calculate_content_length(),
            "error_code": response.get_json().get("error_code") if response.status_code >= 400 else None,
            "range": (g.partial_study_start, len(storage)),
        }
        wire.append(row)
        if repair_seconds is not None:
            row.update(started_ns=g.started_ns, finished_ns=perf_counter_ns() - start)
        elif repair and not repaired and repaired_id in row["ids"] and request.path == ROUTE + "batchGet":
            repair_after -= 1
            if not repair_after:
                repair()
                repaired = True

    with (s3_transport(endpoint.url, 0, record=storage),
          request_started.connected_to(started, app), request_finished.connected_to(finished, app)):
        if repair_seconds is None:
            yield wire, perf_counter_ns(), timing
        else:
            if not repair or not repaired_id or repair_seconds < 0:
                raise ValueError("Timed repairs require an ID, repair function and nonnegative delay")
            with ThreadPoolExecutor(max_workers=1) as pool:
                start = perf_counter_ns()
                task = pool.submit(timed_repair)
                yield wire, start, timing
                # An early exit still needs a confirmed write before the fixture is reset.
                task.result()
                repaired = True

    read_count = 0
    for row in wire:
        begin, end = row.pop("range")
        calls = [call for call in storage[begin:end] if call["method"] != "PUT"]
        if len(calls) % 2:
            raise RuntimeError("Incomplete archive read")
        downloads = []
        for head, get in zip(calls[::2], calls[1::2], strict=True):
            if ((head["method"], head["status"], get["method"], get["status"]) != ("HEAD", 200, "GET", 200)
                    or get["path"] != head["path"] or get["path"] not in path_ids):
                raise RuntimeError(f"Unexpected archive read: {head}, {get}")
            downloads.append(path_ids[get["path"]])
        row["s3_get_ids"] = downloads
        read_count += len(downloads)
    puts = [r for r in storage if r["method"] == "PUT"]
    if (bool(repair) != repaired or len(puts) != int(repaired)
            or any((r["status"], path_ids.get(r["path"])) != (200, repaired_id) for r in puts)
            or len(storage) != 2 * read_count + len(puts)):
        raise RuntimeError("Storage requests do not match observed batch reads and fixture repairs")


def observe(reader, client, api, experiment, expected, archive_uri, endpoint, path_ids, settings,
            repaired_id, repair, *, progressive=None, repair_after=1, repair_seconds=None):
    from mlflow.exceptions import RestException

    waves = []
    headers = None
    request_error = None
    errors = {}
    first_healthy = None
    budget, backoff, jitter = settings
    env = {"MLFLOW_HTTP_REQUEST_MAX_RETRIES": str(budget if reader == "stock" else 0),
           "MLFLOW_HTTP_REQUEST_BACKOFF_FACTOR": str(backoff), "MLFLOW_HTTP_REQUEST_BACKOFF_JITTER": str(jitter)}
    with (patch.dict(os.environ, env),
          tracking_wire(endpoint, path_ids, repaired_id, repair, repair_after, repair_seconds) as (wire, start, timing)):
        try:
            if reader == "stock":
                results = client.search_traces(locations=[experiment], include_spans=True)
                elapsed = perf_counter_ns() - start
                if results:
                    first_healthy = elapsed
            else:
                headers = client.search_traces(locations=[experiment], include_spans=False)
                ids = [row.info.trace_id for row in headers]
                snapshots = (progressive(ids) if progressive else
                             iter_partial_batches(ids, api.fetch_partial, budget, backoff, jitter))
                for results, errors in snapshots:
                    received = perf_counter_ns() - start
                    if results and first_healthy is None:
                        first_healthy = received
                    waves.append((received, results, errors))
                elapsed = perf_counter_ns() - start
        except RestException as exc:
            elapsed = perf_counter_ns() - start
            request_error = {"type": type(exc).__name__, "code": exc.error_code}
            results = []

    # Each yielded snapshot is available to callers, including before a later repair.
    seen_objects = set()
    for rows in [results, *(rows for _, rows, _ in waves)]:
        for trace in rows:
            if id(trace) not in seen_objects:
                verify_trace_read(trace, trace.info.trace_id, expected, archive_uri)
                seen_objects.add(id(trace))
    if headers is not None:
        for trace in headers:
            verify_trace_read(trace, trace.info.trace_id, expected, archive_uri, missing=True)
    ids = [t.info.trace_id for t in results]
    read_count = sum(len(r["s3_get_ids"]) for r in wire)
    return {**timing, "reader": reader, "max_retries": budget, "backoff_factor": backoff, "backoff_jitter": jitter,
            "http_max_retries": int(env["MLFLOW_HTTP_REQUEST_MAX_RETRIES"]), "first_healthy_ns": first_healthy,
            "elapsed_ns": elapsed, "returned_ids": ids, "trace_errors": errors, "request_error": request_error,
            "metadata_ids": [t.info.trace_id for t in headers] if headers is not None else None,
            "waves": [{"received_ns": t, "ids": [v.info.trace_id for v in rows], "errors": e}
                      for t, rows, e in waves], "wire": wire, "tracking_requests": len(wire),
            "body_bytes": sum(r["body_bytes"] for r in wire), "s3_heads": read_count, "s3_gets": read_count}


def verify(receipt, search_ids, traversal, bad_ids, repaired_id):
    partial = receipt["reader"] == "partial"
    pending = search_ids
    broken = set(bad_ids)
    wire = receipt["wire"]
    metadata = wire[0]
    if (metadata["method"], metadata["path"], metadata["status"], metadata["s3_get_ids"],
            metadata["opt_in"], metadata["ids"]) != ("POST", ROUTE + "search", 200, [], False, []):
        raise RuntimeError("Unexpected metadata search")
    if partial and receipt["metadata_ids"] != search_ids:
        raise RuntimeError("Prototype metadata search changed trace order")
    fresh_ids = set()
    for index, row in enumerate(wire[1:]):
        failed = broken.intersection(pending)
        reads = [i for i in traversal if i in pending]
        if failed and not partial:
            stop = next(i for i, ident in enumerate(reads) if ident in failed)
            reads = reads[:stop + 1]
        expected_status = 200 if partial or not failed else 500
        if (row["method"], row["path"], row["ids"], row["opt_in"], row["status"], row["error_code"],
                row["s3_get_ids"]) != ("GET", ROUTE + "batchGet", pending, partial, expected_status,
                                        "INVALID_STATE" if expected_status == 500 else None, reads):
            raise RuntimeError(f"Unexpected batch request or archive traversal: {row}")
        if partial:
            wave = receipt["waves"][index]
            wanted = [i for i in pending if i not in failed]
            fresh_ids.update(wanted)
            if (wave["ids"] != [i for i in search_ids if i in fresh_ids]
                    or wave["errors"] != dict.fromkeys(failed, "INVALID_STATE")):
                raise RuntimeError("Per-trace results differ from the injected faults")
            pending = [i for i in pending if i in failed]
        elif not failed:
            fresh_ids.update(pending)
        if index == 0:
            broken.discard(repaired_id)
        if not failed or index == receipt["max_retries"]:
            break
    else:
        raise RuntimeError("Retry loop finished before reaching a terminal outcome")
    if len(wire) != index + 2 or (partial and len(receipt["waves"]) != len(wire) - 1):
        raise RuntimeError("Unexpected additional attempt")
    expected_error = {"type": "RestException", "code": "INVALID_STATE"} if failed and not partial else None
    if (receipt["returned_ids"] != [i for i in search_ids if i in fresh_ids]
            or receipt["request_error"] != expected_error
            or receipt["trace_errors"] != (dict.fromkeys(failed, "INVALID_STATE") if partial else {})
            or (receipt["first_healthy_ns"] is not None) != bool(fresh_ids)):
        raise RuntimeError("Final trace order, errors or availability differ from expected results")


def run(traces=10, rounds=5, stock_delay=False, reader=None):
    import mlflow
    from mlflow.environment_variables import (
        _MLFLOW_SEARCH_TRACES_MAX_BATCH_SIZE as batch_size,
        MLFLOW_HTTP_REQUEST_BACKOFF_FACTOR as factor,
        MLFLOW_HTTP_REQUEST_BACKOFF_JITTER as jitter,
        MLFLOW_HTTP_REQUEST_MAX_RETRIES as retries,
    )

    if not 3 <= traces <= min(batch_size.default, batch_size.get()) or rounds < 1:
        raise ValueError("Use at least three traces within one SDK minibatch, and positive rounds")
    rounds = 1 if stock_delay else rounds
    readers = (reader,) if reader else READERS
    backoff = factor.default if stock_delay else 0
    noise = jitter.default if stock_delay else 0
    report = {"packages": {"mlflow": mlflow.__version__, **{p: version(p) for p in
                        ("SQLAlchemy", "requests", "urllib3", "boto3", "botocore")}},
              "system": platform.system(), "architecture": platform.machine(), "sqlite": sqlite3.sqlite_version,
              "traces": traces, "padding_bytes": 65536, "search_minibatch_size": batch_size.get(), "rounds": rounds,
              "stock_delay": stock_delay, "readers": readers, "default_retry_settings":
              {v.name: v.default for v in (retries, factor, jitter)}, "cases": []}
    with TemporaryDirectory() as tmp, local_s3() as endpoint:
        db = f"sqlite:///{tmp}/tracking.db"
        archive_uri = f"s3://{endpoint.bucket}/partial-batches"
        with open_store(db) as store:
            experiment, expected = seed_read_fixture(store, traces, report["padding_bytes"])
            archive_read_fixture(store, archive_uri, traces)
        keys = {i: archive_object_key(archive_uri, experiment, i) for i in expected}
        paths = {f"/{endpoint.bucket}/{key}": i for i, key in keys.items()}
        search_ids = sorted(expected, key=lambda i: int(expected[i]["span"]["start_time_unix_nano"]), reverse=True)
        with partial_api(db, Path(tmp, "artifacts").as_uri()) as api:
            client = mlflow.MlflowClient(tracking_uri=api.url)

            def measure(mode, budget, repaired_id=None, repair=None):
                return observe(mode, client, api, experiment, expected, archive_uri, endpoint, paths,
                               (budget, backoff, noise), repaired_id, repair)

            stock = measure("stock", 0)
            partial = measure("partial", 0)
            traversal = stock["wire"][-1]["s3_get_ids"]
            if len(traversal) != traces or set(traversal) != set(search_ids):
                raise RuntimeError("Clean traversal did not load each trace exactly once")
            verify(stock, search_ids, traversal, [], None)
            verify(partial, search_ids, traversal, [], None)
            last, middle = traversal[-1], traversal[traces // 2]
            report.update(s3_server=endpoint.version, search_ids=search_ids, archive_traversal=traversal)
            originals = {}
            for i in (last, middle):
                with closing(endpoint.client.get_object(Bucket=endpoint.bucket, Key=keys[i],
                                                       ChecksumMode="ENABLED")["Body"]) as body:
                    originals[i] = body.read()

            def put(i, contents):
                endpoint.client.put_object(Bucket=endpoint.bucket, Key=keys[i], Body=contents, ChecksumAlgorithm="CRC32")

            budget = retries.default
            scenarios = [("persistent_last", [last], None, (budget,))]
            if not stock_delay:
                scenarios = [
                    ("clean", [], None, (budget,)),
                    ("persistent_last", [last], None, (0, budget)),
                    ("repair_last", [last], last, (0, budget)),
                    ("two_bad_repair_middle", [middle, last], middle, (0, budget)),
                    ("restored", [], None, (budget,)),
                ]
            for state, bad_ids, repaired_id, budgets in scenarios:
                for allowance in budgets:
                    for n in range(rounds):
                        pair = readers if n % 2 == 0 else readers[::-1]
                        for mode in pair:
                            try:
                                for i in bad_ids:
                                    put(i, b"\xff")
                                repair = (lambda: put(repaired_id, originals[repaired_id])) if repaired_id else None
                                result = measure(mode, allowance, repaired_id, repair)
                            finally:
                                for i in bad_ids:
                                    put(i, originals[i])
                            verify(result, search_ids, traversal, bad_ids, repaired_id)
                            report["cases"].append({"state": state, "round": n + 1, "first_reader": pair[0],
                                                    "malformed_ids": bad_ids, "repaired_id": repaired_id, **result})
            for i, original in originals.items():
                with closing(endpoint.client.get_object(Bucket=endpoint.bucket, Key=keys[i],
                                                       ChecksumMode="ENABLED")["Body"]) as body:
                    if body.read() != original:
                        raise RuntimeError("Restored archive differs from the clean fixture")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--traces", type=positive_int, default=10)
    parser.add_argument("--rounds", type=positive_int, default=5, help="paired trials per case with zero backoff")
    parser.add_argument("--stock-delay", action="store_true", help="one persistent trial with default backoff and jitter")
    parser.add_argument("--reader", choices=READERS, help="run one reader after warming both (default: paired)")
    parser.add_argument("--output", type=Path, help="save each trial and its wire receipts as JSON or JSON.gz")
    args = parser.parse_args()
    report = run(args.traces, args.rounds, args.stock_delay, args.reader)
    if args.output:
        opener = gzip.open if args.output.suffix == ".gz" else open
        with opener(args.output, "wt", encoding="utf-8") as output:
            json.dump(report, output, separators=(",", ":"))
            output.write("\n")
    for row in report["cases"]:
        first = row["first_healthy_ns"]
        print(f"{row['state']} {row['reader']} round={row['round']} retries={row['max_retries']} "
              f"first_ms={first / 1e6 if first is not None else None} total_ms={row['elapsed_ns'] / 1e6:.2f} "
              f"s3_gets={row['s3_gets']} bytes={row['body_bytes']}")


if __name__ == "__main__":
    main()
