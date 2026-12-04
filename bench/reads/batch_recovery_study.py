"""Measure HTTP and archive reads needed to recover a batch with one malformed trace."""
import argparse
from collections import Counter
from contextlib import contextmanager, nullcontext
import gzip
from importlib.metadata import version
import json
from pathlib import Path
import platform
import sqlite3
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns
from urllib.parse import parse_qs, urlsplit

from bench.reads.archive_read_api import tracking_api
from bench.reads.archive_read_study import latency_summary
from bench.reads.batch_recovery import recover
from bench.reads.s3_read_fixture import (
    archive_object_key, archive_read_fixture, s3_transport, seed_read_fixture, verify_trace_read,
)
from bench.shared.cli import positive_int
from bench.shared.local_s3 import local_s3
from bench.shared.mlflow_driver import open_store


STRATEGIES = ("individual", "bisect")


@contextmanager
def malformed_archive(client, bucket, key):
    response = client.get_object(Bucket=bucket, Key=key)
    try:
        original = response["Body"].read()
    finally:
        response["Body"].close()

    def restore():
        client.put_object(Bucket=bucket, Key=key, Body=original, ChecksumAlgorithm="CRC32")

    try:
        client.put_object(Bucket=bucket, Key=key, Body=b"\xff", ChecksumAlgorithm="CRC32")
        yield restore
    finally:
        restore()


def trial(api, endpoint, strategy, ids, expected, archive_uri, path_ids, bad):
    from google.protobuf.json_format import ParseDict
    from mlflow.entities import Trace
    from mlflow.protos.service_pb2 import Trace as ProtoTrace

    s3 = []
    tracking = []

    def observed(response, **kwargs):
        url = urlsplit(response.request.url)
        query = parse_qs(url.query)
        route = url.path.rsplit("/", 1)[-1]
        if response.request.method != "GET" or route not in ("batchGet", "get"):
            raise RuntimeError(f"Unexpected tracking request: {url.path}")
        # The server has finished its S3 reads when its HTTP response headers arrive.
        tracking.append({"route": route, "ids": query["trace_ids" if route == "batchGet" else "trace_id"],
                         "status": response.status_code, "s3_end": len(s3)})

    api.session.hooks["response"].append(observed)
    try:
        with s3_transport(endpoint.url, 0, record=s3):
            start = perf_counter_ns()
            healthy, errors = recover(ids, strategy, api.fetch)
            elapsed = perf_counter_ns() - start
    finally:
        api.session.hooks["response"].remove(observed)
    if not tracking or tracking[-1]["s3_end"] != len(s3) or tracking[0]["ids"] != ids:
        raise RuntimeError("Tracking and S3 observations did not cover the initial batch")
    if list(healthy) != [i for i in ids if i != bad] or errors != ([bad] if bad else []):
        raise RuntimeError("Recovery changed the caller's order or reported the wrong failing ID")
    for i, raw_trace in healthy.items():
        trace = Trace.from_proto(ParseDict(raw_trace, ProtoTrace()))
        verify_trace_read(trace, i, expected, archive_uri)
    if len(s3) % 2:
        raise RuntimeError("Expected a HEAD followed by a GET for each archive read")
    downloads = []
    for h, g in zip(s3[::2], s3[1::2], strict=True):
        if ((h["method"], g["method"]) != ("HEAD", "GET") or (h["status"], g["status"]) != (200, 200)
                or h["path"] != g["path"] or g["path"] not in path_ids):
            raise RuntimeError(f"Unexpected archive requests: {h}, {g}")
        downloads.append(path_ids[g["path"]])
    start = 0
    for request in tracking:
        end = request.pop("s3_end")
        if end % 2:
            raise RuntimeError("Tracking request ended between HEAD and GET")
        fetched = downloads[start:end // 2]
        start = end // 2
        failed = bad is not None and bad in request["ids"]
        if (len(fetched) != len(set(fetched)) or not set(fetched) <= set(request["ids"])
                or request["status"] != (500 if failed else 200)):
            raise RuntimeError(f"Inconsistent tracking response or archive reads: {request}")
        if failed:
            if not fetched or fetched[-1] != bad:
                raise RuntimeError("A failing batch did not stop on the malformed archive")
        elif set(fetched) != set(request["ids"]):
            raise RuntimeError("Successful request omitted an archive read")
        request["downloads"] = fetched
    repeat = sum(n - 1 for i, n in Counter(downloads).items() if i != bad)
    return {"elapsed_ns": elapsed, "tracking_requests": len(tracking), "s3_gets": len(downloads),
            "repeated_healthy_gets": repeat, "healthy_ids": list(healthy), "bad_ids": errors, "wire": tracking}


def run(traces=32, rounds=8):
    if traces < 3 or rounds < 1:
        raise ValueError("Use at least three traces and a positive round count")
    with TemporaryDirectory() as tmp, local_s3() as endpoint:
        uri = f"sqlite:///{tmp}/tracking.db"
        archive_uri = f"s3://{endpoint.bucket}/batch-recovery"
        with open_store(uri) as store:
            experiment, expected = seed_read_fixture(store, traces, 65536)
            archive_read_fixture(store, archive_uri, traces)
        ids = list(expected)
        keys = {i: archive_object_key(archive_uri, experiment, i) for i in ids}
        paths = {f"/{endpoint.bucket}/{key}": i for i, key in keys.items()}
        report = {"packages": {p: version(p) for p in ("mlflow", "SQLAlchemy", "boto3", "botocore")},
                  "sqlite": sqlite3.sqlite_version, "system": platform.system(), "architecture": platform.machine(),
                  "s3_server": endpoint.version, "traces": traces, "rounds": rounds, "padding_bytes": 65536,
                  "cases": []}
        with tracking_api(uri, Path(tmp, "artifacts").as_uri()) as api:
            def read(strategy, order, bad):
                return trial(api, endpoint, strategy, order, expected, archive_uri, paths, bad)

            # Position is measured in the server's observed traversal of the initial page.
            warmup = read("individual", ids, None)
            ids = warmup["wire"][0]["downloads"]
            report["requested_ids"] = ids
            for name, bad in (("clean", None), ("first", ids[0]), ("middle", ids[traces // 2]), ("last", ids[-1])):
                samples = {mode: [] for mode in STRATEGIES}
                with (malformed_archive(endpoint.client, endpoint.bucket, keys[bad]) if bad else nullcontext()):
                    for mode in STRATEGIES:
                        read(mode, ids, bad)
                    for r in range(rounds):
                        order = STRATEGIES if r % 2 == 0 else STRATEGIES[::-1]
                        for mode in order:
                            result = read(mode, ids, bad)
                            first_reads = ids if bad is None else ids[:ids.index(bad) + 1]
                            if result["wire"][0]["downloads"] != first_reads:
                                raise RuntimeError("Initial archive traversal changed from the clean control")
                            samples[mode].append({"round": r + 1, "first": order[0], **result})
                    # Verify both strategies with the requested ID order reversed.
                    reversed_ids = ids[::-1]
                    reversed_reads = {m: read(m, reversed_ids, bad) for m in STRATEGIES}
                summary = {}
                for mode, rows in samples.items():
                    counts = {k: {row[k] for row in rows}
                              for k in ("tracking_requests", "s3_gets", "repeated_healthy_gets")}
                    if any(len(v) != 1 for v in counts.values()):
                        raise RuntimeError("Request counts changed between identical trials")
                    summary[mode] = {**{k: v.pop() for k, v in counts.items()},
                                     "latency_ms": latency_summary(r["elapsed_ns"] for r in rows)}
                paired = median(a["elapsed_ns"] - b["elapsed_ns"] for a, b in
                                zip(samples["individual"], samples["bisect"], strict=True)) / 1e6
                report["cases"].append({"position": name, "bad_id": bad, "summary": summary,
                                        "median_paired_saving_ms": paired, "reverse_order_checks": reversed_reads,
                                        "samples": samples})
            report["restored_control"] = read("bisect", ids, None)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--traces", type=positive_int, default=32, help="page size (at least 3)")
    parser.add_argument("--rounds", type=positive_int, default=8, help="timed pairs per case")
    parser.add_argument("--output", type=Path, help="save per-request observations as JSON or JSON.gz")
    args = parser.parse_args()
    report = run(args.traces, args.rounds)
    if args.output:
        opener = gzip.open if args.output.suffix == ".gz" else open
        with opener(args.output, "wt", encoding="utf-8") as out:
            json.dump(report, out, indent=2)
            out.write("\n")
    print("position  recovery  tracking_requests  s3_gets  repeated_healthy_gets  median_ms")
    for case in report["cases"]:
        for mode, data in case["summary"].items():
            print(case["position"], mode, data["tracking_requests"], data["s3_gets"],
                  data["repeated_healthy_gets"], f"{data['latency_ms']['p50']:.2f}", sep="  ")


if __name__ == "__main__":
    main()
