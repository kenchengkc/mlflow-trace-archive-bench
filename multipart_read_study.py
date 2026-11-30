"""Measure complete MLflow archive reads when an S3 response ends midstream."""
import argparse
from collections import Counter
import gzip
from importlib.metadata import version
import json
from pathlib import Path
from time import perf_counter_ns

from archive_read_study import environment, latency_summary, paired_order
from benchmark import positive_int
from local_postgres import db_sql, local_database
from local_s3 import local_s3
from mlflow_driver import open_store
from multipart_fault import download_proxy
from s3_read_fixture import (
    archive_object_key, archive_read_fixture, boundary_padding_bytes, seed_read_fixture, verify_s3_objects,
    verify_storage_routes, verify_trace_read,
)
from single_get_study import READERS


def verify_transfer(attempts, mode, size, config, cut):
    """Check the exact ranges and delivered byte counts, allowing parallel parts to finish in any order."""
    ranges = {None: (0, size)}
    if mode == "stock" and size >= config.multipart_threshold:
        chunk = config.multipart_chunksize
        ranges = {
            f"bytes={start}-{start + chunk - 1 if start + chunk < size else ''}": (start, min(chunk, size - start))
            for start in range(0, size, chunk)
        }
    first_range = next(iter(ranges))
    expected = Counter(("GET", r) for r in ranges)
    if mode == "stock":
        expected["HEAD", None] += 1
        if cut is not None:
            expected["GET", first_range] += 1
    if Counter((a["method"], a["range"]) for a in attempts) != expected:
        raise RuntimeError(f"Unexpected {mode} transfer attempts: {attempts}")
    for a in attempts:
        head = a["method"] == "HEAD"
        offset, length = (0, size) if head else ranges[a["range"]]
        response_range = f"bytes {offset}-{offset + length - 1}/{size}" if a["range"] else None
        sent = cut if a["interrupted"] else (0 if head else length)
        if (a["status"] not in (200, 206) or a["content_length"] != length or a["body_bytes"] != sent
                or a["content_range"] != response_range
                or (a["interrupted"] and (head or a["range"] != first_range))):
            raise RuntimeError(f"Unexpected {mode} response: {a}")
    if sum(a["interrupted"] for a in attempts) != int(cut is not None):
        raise RuntimeError(f"Incorrect number of interrupted {mode} responses")
    return sum(a["method"] == "GET" for a in attempts) - len(ranges)


def read_to_completion(store, proxy, path, trace_id, expected, archive_uri, mode, size, config, cut):
    calls = []
    returned = []
    with READERS[mode]():
        # The follow-up is a caller retry only when this known one-span trace comes back empty.
        for cut_after in (cut, None):
            with proxy.observe(path, cut_after=cut_after) as attempts:
                start = perf_counter_ns()
                trace = store.get_trace(trace_id)
                elapsed = perf_counter_ns() - start
            returned.append(trace)
            calls.append({"elapsed_ns": elapsed, "spans": len(trace.data.spans), "requests": attempts})
            if trace.data.spans:
                break
    expect_empty_first = cut is not None and mode == "single_get"
    if len(calls) != (2 if expect_empty_first else 1):
        raise RuntimeError(f"Unexpected first-call readback for {trace_id}: {calls}")
    for index, (trace, call) in enumerate(zip(returned, calls, strict=True)):
        call["automatic_get_retries"] = verify_transfer(
            call["requests"], mode, size, config, cut if index == 0 else None
        )
        verify_trace_read(trace, trace_id, expected, archive_uri, missing=expect_empty_first and index == 0)
    return calls


def summarize(samples):
    calls = [row["calls"] for row in samples]
    return {
        "reads": len(calls),
        "full_on_first_call": sum(c[0]["spans"] == 1 for c in calls),
        "full_after_last_call": sum(c[-1]["spans"] == 1 for c in calls),
        "automatic_get_retries": sum(call["automatic_get_retries"] for c in calls for call in c),
        "caller_retries": sum(len(c) - 1 for c in calls),
        "first_call_latency_ms": latency_summary(c[0]["elapsed_ns"] for c in calls),
        "full_read_latency_ms": latency_summary(sum(call["elapsed_ns"] for call in c) for c in calls),
    }


def measure(store, endpoint, archive_uri, experiment, expected, size, config, rounds, seed):
    modes = tuple(READERS)
    ids = list(expected)
    paths = {i: f"/{endpoint.bucket}/{archive_object_key(archive_uri, experiment, i)}" for i in ids}
    cut = config.multipart_chunksize // 2
    cases = {"clean": None, "interrupted": cut}
    samples = {case: {mode: [] for mode in modes} for case in cases}
    with download_proxy(endpoint.url) as proxy:
        def read(trace_id, mode, cut_after):
            return read_to_completion(store, proxy, paths[trace_id], trace_id, expected, archive_uri,
                                    mode, size, config, cut_after)

        for trace_id, order in paired_order(ids, 0, seed, modes):
            for mode in order:
                read(trace_id, mode, None)
        for n in range(rounds):
            for case in (cases if n % 2 == 0 else reversed(cases)):
                for trace_id, order in paired_order(ids, n, seed, modes):
                    for mode in order:
                        calls = read(trace_id, mode, cases[case])
                        samples[case][mode].append({"round": n + 1, "trace_id": trace_id,
                                                    "first": order[0], "calls": calls})
    return {
        "cases": {case: {mode: summarize(rows) for mode, rows in groups.items()}
                  for case, groups in samples.items()},
        "samples": samples,
    }


def run(traces=4, rounds=8, seed=20261130):
    from boto3.s3.transfer import TransferConfig
    from sqlalchemy.engine import make_url

    if min(traces, rounds) < 1:
        raise ValueError("Use positive trace and round counts")
    config = TransferConfig()
    threshold = config.multipart_threshold
    chunk = config.multipart_chunksize
    with local_s3() as endpoint, local_database() as (sql, uri):
        report = {**environment(sql, endpoint), "traces_per_size": traces, "rounds": rounds, "seed": seed,
                  "multipart_threshold": threshold, "multipart_chunksize": chunk, "cut_after": chunk // 2,
                  "num_download_attempts": config.num_download_attempts, "workloads": []}
        report["packages"]["s3transfer"] = version("s3transfer")
        db = "multipart_trial"
        trial_uri = make_url(uri).set(database=db).render_as_string(hide_password=False)
        for size in (threshold - 1, threshold + 1, threshold + chunk // 2):
            sql(f"CREATE DATABASE {db}")
            with open_store(trial_uri) as store:
                padding = boundary_padding_bytes(size)
                experiment, expected = seed_read_fixture(store, traces, padding)
                archive_uri = f"s3://{endpoint.bucket}/multipart-{size}"
                archive_read_fixture(store, archive_uri, traces)
                routes = verify_storage_routes(db_sql(sql, db), expected, experiment, archive_uri)
                objects = verify_s3_objects(endpoint.client, expected, experiment, archive_uri,
                                            expected_size_bytes=size)
                result = measure(store, endpoint, archive_uri, experiment, expected, size, config, rounds, seed)
                report["workloads"].append({"object_bytes": size, "padding_bytes": padding,
                                            "archive_objects": objects, "routes": routes, **result})
            sql(f"DROP DATABASE {db}")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--traces", type=positive_int, default=4, help="distinct one-span traces per size")
    parser.add_argument("--rounds", type=positive_int, default=8, help="timed pairs per trace and condition")
    parser.add_argument("--output", type=Path, help="save per-call timings, outcomes and HTTP requests")
    args = parser.parse_args()
    report = run(args.traces, args.rounds)
    if args.output:
        opener = gzip.open if args.output.suffix == ".gz" else open
        with opener(args.output, "wt", encoding="utf-8") as out:
            json.dump(report, out, indent=2)
            out.write("\n")
    print("object_bytes  condition  reader  first_full/reads  auto/caller_retries  first_ms  full_ms")
    for w in report["workloads"]:
        for case, group in w["cases"].items():
            for mode, s in group.items():
                print(w["object_bytes"], case, mode, f"{s['full_on_first_call']}/{s['reads']}",
                      f"{s['automatic_get_retries']}/{s['caller_retries']}",
                      f"{s['first_call_latency_ms']['p50']:.2f}", f"{s['full_read_latency_ms']['p50']:.2f}",
                      sep="  ")


if __name__ == "__main__":
    main()
