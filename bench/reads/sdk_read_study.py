"""Compare stock S3 checksum policies and a checksum-preserving fallback in MLflow."""
import argparse
from contextlib import contextmanager
import gzip
from importlib.metadata import version
from itertools import permutations
import json
from pathlib import Path
from random import Random
from statistics import median

from bench.reads.archive_read_study import environment
from bench.reads.multipart_fault import download_proxy
from bench.reads.multipart_read_study import archived_workload, observed_read, summarize
from bench.reads.s3_read_fixture import archive_object_key, s3_transport, verify_trace_read
from bench.reads.sdk_read_checks import verify_sdk_transfer
from bench.reads.sdk_read_mode import sdk_read_modes
from bench.reads.single_get import managed_fallback
from bench.shared.cli import positive_int
from bench.shared.local_postgres import local_database
from bench.shared.local_s3 import local_s3


def measure(store, endpoint, archive_uri, experiment, expected, size, config, rounds, seed):
    ids = list(expected)
    paths = {i: f"/{endpoint.bucket}/{archive_object_key(archive_uri, experiment, i)}" for i in ids}
    half = min(size, config.multipart_chunksize) // 2
    conditions = [(delay, case, cut) for delay in (0, 20)
                  for case, cut in (("clean", None), ("interrupted", half))]
    with download_proxy(endpoint.url) as proxy, sdk_read_modes(proxy.url) as stock_modes:
        @contextmanager
        def fallback():
            with stock_modes["when_supported"](), managed_fallback():
                yield

        readers = {**stock_modes, "managed_fallback": fallback}
        orders = tuple(permutations(readers))
        samples = {key: {mode: [] for mode in readers} for key in conditions}
        waits = {key: [] for key in conditions}

        def read(i, mode, cut):
            with readers[mode]():
                trace, call = observed_read(store, proxy, paths[i], i, cut)
            verify_trace_read(trace, i, expected, archive_uri)
            call["automatic_get_retries"] = verify_sdk_transfer(call["requests"], mode, size, config, cut)
            return call

        for i in ids:
            for mode in readers:
                read(i, mode, None)
        for n in range(rounds):
            shuffled = list(range(len(ids)))
            Random(seed + n).shuffle(shuffled)
            offset = n % len(conditions)
            for condition in conditions[offset:] + conditions[:offset]:
                delay, _, cut = condition
                with s3_transport(proxy.url, delay, waits_ns=waits[condition]):
                    for index in shuffled:
                        i = ids[index]
                        order = orders[(index + n) % len(orders)]
                        for mode in order:
                            call = read(i, mode, cut)
                            samples[condition][mode].append({"round": n + 1, "trace_id": i,
                                                             "order": order, "calls": [call]})

    results = []
    for condition, groups in samples.items():
        delay, case, cut = condition
        results.append({"delay_ms": delay, "case": case, "cut_after": cut,
                        "observed_wait_p50_ms": median(waits[condition]) / 1e6 if delay else 0,
                        "cases": {mode: summarize(rows) for mode, rows in groups.items()}, "samples": groups})
    return results


def run(traces=4, rounds=6, seed=20261201):
    from boto3.s3.transfer import TransferConfig
    from bench.reads.sdk_integrity import check_integrity

    if min(traces, rounds) < 1:
        raise ValueError("Use positive trace and round counts")
    config = TransferConfig()
    with local_s3() as endpoint, local_database() as (sql, uri):
        report = {**environment(sql, endpoint), "traces_per_size": traces, "rounds": rounds, "seed": seed,
                  "multipart_threshold": config.multipart_threshold, "multipart_chunksize": config.multipart_chunksize,
                  "num_download_attempts": config.num_download_attempts, "workloads": []}
        report["packages"]["s3transfer"] = version("s3transfer")
        for size in (64 * 1024, config.multipart_threshold + config.multipart_chunksize // 2):
            with archived_workload(sql, uri, endpoint, traces, size) as (store, archive_uri, experiment, expected, facts):
                conditions = measure(store, endpoint, archive_uri, experiment, expected, size, config, rounds, seed)
                report["workloads"].append({**facts, "conditions": conditions})
        report["integrity"] = check_integrity(endpoint)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--traces", type=positive_int, default=4, help="one-span traces per object size")
    parser.add_argument("--rounds", type=positive_int, default=6, help="six rounds cover every reader order per ID")
    parser.add_argument("--output", type=Path, help="write per-call samples and integrity checks as JSON or JSON.gz")
    args = parser.parse_args()
    report = run(args.traces, args.rounds)
    if args.output:
        opener = gzip.open if args.output.suffix == ".gz" else open
        with opener(args.output, "wt", encoding="utf-8") as out:
            json.dump(report, out, indent=2)
            out.write("\n")
    print("bytes  delay_ms  condition  reader  full_first_call/reads  p50_ms  p95_ms")
    for work in report["workloads"]:
        for condition in work["conditions"]:
            for mode, result in condition["cases"].items():
                latency = result["full_read_latency_ms"]
                print(work["object_bytes"], condition["delay_ms"], condition["case"], mode,
                      f"{result['full_on_first_call']}/{result['reads']}", f"{latency['p50']:.2f}",
                      f"{latency['p95']:.2f}", sep="  ")


if __name__ == "__main__":
    main()
