"""Compare warm MLflow get_trace latency for PostgreSQL and S3-compatible archival."""
import argparse
import gzip
from importlib.metadata import version
import json
from math import ceil
from pathlib import Path
import platform
from random import Random
from statistics import median
from time import perf_counter_ns

from bench.reads.s3_read_fixture import (
    archive_read_fixture, count_read_io, seed_read_fixture, verify_s3_objects,
    verify_storage_routes, verify_trace_read,
)
from bench.shared.cli import positive_int
from bench.shared.local_postgres import db_sql, local_database, postgres_settings
from bench.shared.local_s3 import local_s3
from bench.shared.mlflow_driver import MLFLOW_REVISION, open_store


def paired_order(trace_ids, round_index, seed, modes=("postgres", "s3")):
    """Shuffle IDs in each round, reversing each ID's backend-first order across rounds."""
    indices = list(range(len(trace_ids)))
    Random(seed + round_index).shuffle(indices)
    for i in indices:
        yield trace_ids[i], (modes if (i + round_index) % 2 == 0 else modes[::-1])


def latency_summary(samples_ns):
    ordered = sorted(samples_ns)
    return {"p50": median(ordered) / 1e6, "p95": ordered[ceil(0.95 * len(ordered)) - 1] / 1e6}


def read_one(store, trace_id, expected, archive_uri):
    start = perf_counter_ns()
    trace = store.get_trace(trace_id)
    elapsed = perf_counter_ns() - start
    verify_trace_read(trace, trace_id, expected, archive_uri=archive_uri)
    return elapsed


def measure_workload(stores, expected, archive_uri, endpoint_url, rounds, seed):
    trace_ids = list(expected)
    locations = {"postgres": None, "s3": archive_uri}
    for trace_id, modes in paired_order(trace_ids, 0, seed):
        for mode in modes:
            read_one(stores[mode], trace_id, expected, locations[mode])

    samples = []
    for number in range(rounds):
        for trace_id, modes in paired_order(trace_ids, number, seed):
            sample = {"round": number + 1, "trace_id": trace_id, "first": modes[0]}
            for mode in modes:
                sample[mode] = read_one(stores[mode], trace_id, expected, locations[mode])
            samples.append(sample)

    diagnostics = {mode: count_read_io(store, trace_ids[0], expected, endpoint_url, locations[mode])
                   for mode, store in stores.items()}
    return {
        "verified_warmup_reads_per_backend": len(trace_ids),
        "verified_timed_reads_per_backend": len(samples),
        "latency_ms": {mode: latency_summary(row[mode] for row in samples) for mode in stores},
        "median_paired_difference_ms": median(row["s3"] - row["postgres"] for row in samples) / 1e6,
        "diagnostic": diagnostics, "samples_ns": samples,
    }


def environment(sql, endpoint):
    return {
        "packages": {p: version(p) for p in ("mlflow", "SQLAlchemy", "psycopg2-binary", "boto3", "botocore")},
        "mlflow_revision": MLFLOW_REVISION, "postgres_settings": postgres_settings(sql),
        "s3_server": endpoint.version, "transport": "PostgreSQL Unix socket, S3 HTTP loopback",
        "python": platform.python_version(), "system": platform.system(), "architecture": platform.machine(),
    }


def run(traces=128, rounds=6, seed=20261130):
    from sqlalchemy.engine import make_url

    if min(traces, rounds) < 1:
        raise ValueError("Traces and rounds must be positive")
    with local_database() as (sql, db_uri), local_s3() as endpoint:
        url = make_url(db_uri)
        pg_uri = url.set(database="read_postgres").render_as_string(hide_password=False)
        archive_db_uri = url.set(database="read_archive").render_as_string(hide_password=False)
        report = {**environment(sql, endpoint), "traces": traces, "rounds": rounds, "seed": seed, "workloads": []}
        for padding in (0, 64 * 1024):
            sql("CREATE DATABASE read_postgres")
            with open_store(pg_uri) as seed_store:
                experiment, expected = seed_read_fixture(seed_store, traces, padding)
            sql("CREATE DATABASE read_archive TEMPLATE read_postgres")
            archive_uri = f"s3://{endpoint.bucket}/payload-{padding}"
            with open_store(pg_uri) as pg, open_store(archive_db_uri) as archive:
                archive_read_fixture(archive, archive_uri, traces)
                routes = {
                    "postgres": verify_storage_routes(db_sql(sql, "read_postgres"), expected, experiment),
                    "s3": verify_storage_routes(db_sql(sql, "read_archive"), expected, experiment, archive_uri),
                }
                objects = verify_s3_objects(endpoint.client, expected, experiment, archive_uri)
                observed = measure_workload({"postgres": pg, "s3": archive}, expected, archive_uri,
                                            endpoint.url, rounds, seed)
                report["workloads"].append({"padding_bytes": padding, "routes": routes, "archive_objects": objects, **observed})
            sql("DROP DATABASE read_archive")
            sql("DROP DATABASE read_postgres")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--traces", type=positive_int, default=128, help="distinct single-span traces per size")
    parser.add_argument("--rounds", type=positive_int, default=6, help="timed reads per trace and backend")
    parser.add_argument("--seed", type=int, default=20261130, help="shuffle seed for reproducible read order")
    parser.add_argument("--output", type=Path, help="write per-trace samples as JSON or JSON.gz")
    args = parser.parse_args()
    report = run(args.traces, args.rounds, args.seed)
    if args.output:
        opener = gzip.open if args.output.suffix == ".gz" else open
        with opener(args.output, "wt", encoding="utf8") as stream:
            json.dump(report, stream, indent=2)
            stream.write("\n")
    print("extra_bytes  backend  verified_reads  p50_ms  p95_ms")
    for workload in report["workloads"]:
        for mode, stats in workload["latency_ms"].items():
            print(workload["padding_bytes"], mode, workload["verified_timed_reads_per_backend"],
                  f"{stats['p50']:.3f}", f"{stats['p95']:.3f}", sep="  ")


if __name__ == "__main__":
    main()
