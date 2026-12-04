"""Compare stock and single-GET MLflow archive reads with a fixed delay per S3 request."""
import argparse
from collections import Counter
from contextlib import closing, nullcontext
import gzip
import json
from pathlib import Path
from statistics import median

from bench.reads.archive_read_study import environment, latency_summary, paired_order, read_one
from bench.reads.s3_read_fixture import (
    archive_object_key, archive_read_fixture, audit_archive_read, seed_read_fixture, s3_transport,
    verify_s3_objects, verify_storage_routes,
)
from bench.reads.single_get import single_get
from bench.shared.cli import positive_int
from bench.shared.local_postgres import db_sql, local_database
from bench.shared.local_s3 import local_s3
from bench.shared.mlflow_driver import open_store


READERS = {"stock": nullcontext, "single_get": single_get}


def measure(store, endpoint, archive_uri, expected, delays, rounds, seed):
    ids = list(expected)
    modes = tuple(READERS)
    with s3_transport(endpoint.url, 0):
        for trace_id, order in paired_order(ids, 0, seed, modes):
            for mode in order:
                with READERS[mode]():
                    read_one(store, trace_id, expected, archive_uri)

    samples = {delay: [] for delay in delays}
    wire = {delay: {m: Counter() for m in modes} for delay in delays}
    waits = {delay: [] for delay in delays}
    for number in range(rounds):
        # Rotate which delay runs first. Within a delay, the same IDs are paired back to back.
        offset = number % len(delays)
        for delay in delays[offset:] + delays[:offset]:
            with s3_transport(endpoint.url, delay, waits_ns=waits[delay]) as attempts:
                for trace_id, order in paired_order(ids, number, seed, modes):
                    row = {"round": number + 1, "trace_id": trace_id, "first": order[0]}
                    for mode in order:
                        previous = attempts.copy()
                        with READERS[mode]():
                            row[mode] = read_one(store, trace_id, expected, archive_uri)
                        sent = attempts - previous
                        required = {"HEAD": 1, "GET": 1} if mode == "stock" else {"GET": 1}
                        if sent != required:
                            raise RuntimeError(f"Unexpected {mode} requests for {trace_id}: {sent}")
                        wire[delay][mode].update(sent)
                    samples[delay].append(row)

    cases = []
    for delay, rows in samples.items():
        cases.append({
            "delay_ms": delay, "verified_pairs": len(rows), "http_attempts": wire[delay],
            "observed_wait_p50_ms": median(waits[delay]) / 1e6 if delay else 0,
            "latency_ms": {m: latency_summary(row[m] for row in rows) for m in modes},
            "median_paired_saving_ms": median(row["stock"] - row["single_get"] for row in rows) / 1e6,
            "samples_ns": rows,
        })
    return cases


def check_object(store, endpoint, archive_uri, expected, experiment):
    trace_id = next(iter(expected))
    key = archive_object_key(archive_uri, experiment, trace_id)
    obj = {"Bucket": endpoint.bucket, "Key": key}

    def audit(missing=False):
        result = {}
        for mode, reader in READERS.items():
            with reader():
                observation = audit_archive_read(store, trace_id, expected, endpoint.url, archive_uri, missing=missing)
            actual = [r["method"] for r in observation["requests"]]
            stock_methods = ["HEAD"] if missing else ["HEAD", "GET"]
            if actual != (stock_methods if mode == "stock" else ["GET"]):
                raise RuntimeError(f"Unexpected {mode} wire sequence: {actual}")
            result[mode] = observation
        return result

    present = audit()
    with closing(endpoint.client.get_object(**obj)["Body"]) as body:
        original = body.read()
    endpoint.client.delete_object(**obj)
    try:
        absent = audit(missing=True)
    finally:
        endpoint.client.put_object(**obj, Body=original)
    return {"present": present, "missing": absent, "restored": audit()}


def run(traces=64, rounds=6, delays=(0, 5, 20), seed=20261130):
    from sqlalchemy.engine import make_url

    if min(traces, rounds) < 1 or not delays or min(delays) < 0 or len(set(delays)) != len(delays):
        raise ValueError("Use positive traces and rounds and distinct nonnegative request delays")
    with local_s3() as endpoint, local_database() as (sql, uri):
        report = {**environment(sql, endpoint), "traces": traces, "rounds": rounds, "seed": seed,
                  "delays_ms": list(delays), "workloads": []}
        trial_uri = make_url(uri).set(database="single_get_trial").render_as_string(hide_password=False)
        for padding in (0, 64 * 1024):
            sql("CREATE DATABASE single_get_trial")
            with open_store(trial_uri) as store:
                experiment, expected = seed_read_fixture(store, traces, padding)
                archive_uri = f"s3://{endpoint.bucket}/single-get-{padding}"
                archive_read_fixture(store, archive_uri, traces)
                routes = verify_storage_routes(db_sql(sql, "single_get_trial"), expected, experiment, archive_uri)
                objects = verify_s3_objects(endpoint.client, expected, experiment, archive_uri)
                cases = measure(store, endpoint, archive_uri, expected, delays, rounds, seed)
                audit = check_object(store, endpoint, archive_uri, expected, experiment)
                report["workloads"].append({
                    "padding_bytes": padding, "routes": routes, "archive_objects": objects,
                    "cases": cases, "object_checks": audit,
                })
            sql("DROP DATABASE single_get_trial")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--traces", type=positive_int, default=64, help="distinct trace IDs per payload size")
    parser.add_argument("--rounds", type=positive_int, default=6, help="pairs per ID and delay")
    parser.add_argument("--delays-ms", type=int, nargs="+", default=[0, 5, 20],
                        help="added milliseconds per S3 HTTP attempt")
    parser.add_argument("--seed", type=int, default=20261130)
    parser.add_argument("--output", type=Path, help="save raw pairs and object checks as JSON or JSON.gz")
    args = parser.parse_args()
    report = run(args.traces, args.rounds, args.delays_ms, args.seed)
    if args.output:
        opener = gzip.open if args.output.suffix == ".gz" else open
        with opener(args.output, "wt", encoding="utf-8") as out:
            json.dump(report, out, indent=2)
            out.write("\n")
    print("padding_B  delay_ms  stock_p50_ms  single_get_p50_ms  paired_saving_ms")
    for work in report["workloads"]:
        for case in work["cases"]:
            medians = [case["latency_ms"][m]["p50"] for m in READERS]
            print(work["padding_bytes"], case["delay_ms"], *(f"{v:.2f}" for v in medians),
                  f"{case['median_paired_saving_ms']:.2f}", sep="  ")


if __name__ == "__main__":
    main()
