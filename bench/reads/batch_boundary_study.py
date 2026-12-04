"""Compare recovery strategies on either side of MLflow's 10-trace search batch boundary."""
import argparse
from collections import Counter
from contextlib import nullcontext
import gzip
from importlib.metadata import version
from itertools import permutations
import json
from pathlib import Path
import platform
import sqlite3
from tempfile import TemporaryDirectory

from bench.reads.batch_recovery_study import malformed_archive
from bench.reads.boundary_checks import verify_boundary, verify_timed_boundary
from bench.reads.boundary_readers import iter_boundary_batches
from bench.reads.partial_batch_api import partial_api
from bench.reads.partial_batch_study import observe
from bench.reads.s3_read_fixture import archive_object_key, archive_read_fixture, seed_read_fixture
from bench.shared.cli import positive_int
from bench.shared.local_s3 import local_s3
from bench.shared.mlflow_driver import open_store


READERS = ("stock", "client", "partial")


def metrics(receipt, ids, bad):
    hits = Counter(i for row in receipt["wire"] for i in row["s3_get_ids"])
    intact = set(ids) - {bad}
    snapshots = receipt["waves"]
    if receipt["reader"] == "stock":
        snapshots = [{"ids": receipt["returned_ids"], "received_ns": receipt["elapsed_ns"]}]
    return {
        "repeated_gets": sum(n - 1 for n in hits.values()),
        "repeated_healthy_gets": sum(n - 1 for i, n in hits.items() if i in intact),
        "first_count": next((len(w["ids"]) for w in snapshots if w["ids"]), 0),
        "all_intact_ns": next((w["received_ns"] for w in snapshots if intact.issubset(w["ids"])), None),
    }


def run(rounds=None, stock_delay=False, immediate=False, timed_repair=False):
    import mlflow
    from mlflow.environment_variables import (
        _MLFLOW_SEARCH_TRACES_MAX_BATCH_SIZE,
        MLFLOW_HTTP_REQUEST_BACKOFF_FACTOR,
        MLFLOW_HTTP_REQUEST_BACKOFF_JITTER,
        MLFLOW_HTTP_REQUEST_MAX_RETRIES,
    )

    if rounds is None:
        rounds = 4 if timed_repair else 6
    batch_size = _MLFLOW_SEARCH_TRACES_MAX_BATCH_SIZE.get()
    if batch_size != 10 or rounds < 1:
        raise ValueError("Use a search batch size of 10 and a positive number of rounds")
    stock_delay = stock_delay or timed_repair
    settings = (
        MLFLOW_HTTP_REQUEST_MAX_RETRIES.default,
        MLFLOW_HTTP_REQUEST_BACKOFF_FACTOR.default if stock_delay else 0,
        MLFLOW_HTTP_REQUEST_BACKOFF_JITTER.default if stock_delay else 0,
    )
    readers = ("stock", "client", "immediate", "partial") if immediate or timed_repair else READERS
    dependencies = {p: version(p) for p in ("SQLAlchemy", "requests", "urllib3", "boto3", "botocore")}
    report = {
        "packages": {"mlflow": mlflow.__version__, **dependencies}, "system": platform.system(),
        "architecture": platform.machine(), "sqlite": sqlite3.sqlite_version, "traces": 11,
        "padding_bytes": 65536, "batch_size": batch_size, "rounds": rounds,
        "stock_delay": stock_delay, "cases": [],
    }
    with TemporaryDirectory() as tmp, local_s3() as endpoint:
        db = f"sqlite:///{tmp}/tracking.db"
        archive_uri = f"s3://{endpoint.bucket}/boundary"
        with open_store(db) as store:
            experiment, expected = seed_read_fixture(store, report["traces"], report["padding_bytes"])
            archive_read_fixture(store, archive_uri, report["traces"])
        keys = {i: archive_object_key(archive_uri, experiment, i) for i in expected}
        paths = {f"/{endpoint.bucket}/{key}": i for i, key in keys.items()}
        ids = sorted(expected, key=lambda i: int(expected[i]["span"]["start_time_unix_nano"]), reverse=True)
        report.update(s3_server=endpoint.version, search_ids=ids)
        with partial_api(db, Path(tmp, "artifacts").as_uri()) as api:
            client = mlflow.MlflowClient(tracking_uri=api.url)

            def trial(reader, bad, repair_after=0, repair_seconds=None):
                def progressive(requested):
                    return iter_boundary_batches(requested, api, reader, batch_size, *settings)

                fault = malformed_archive(endpoint.client, endpoint.bucket, keys[bad]) if bad else nullcontext()
                repairing = repair_after or repair_seconds is not None
                with fault as restore:
                    result = observe(reader, client, api, experiment, expected, archive_uri, endpoint, paths,
                                     settings, bad if repairing else None, restore if repairing else None,
                                     progressive=progressive, repair_after=repair_after, repair_seconds=repair_seconds)
                    if repair_seconds is None:
                        verify_boundary(result, ids, bad, repair_after)
                    else:
                        result.update(verify_timed_boundary(result, ids, bad, repair_seconds))
                        if result["missed_repair"]:
                            # Check the timer's write before fixture cleanup restores the bytes again.
                            followup = observe("stock", client, api, experiment, expected, archive_uri,
                                               endpoint, paths, (0, 0, 0), None, None)
                            verify_boundary(followup, ids, None, 0)
                            result["followup"] = followup
                result.update(metrics(result, ids, bad))
                return result

            for reader in readers:
                trial(reader, None, 0)
            if timed_repair:
                for index in range(rounds):
                    offset = index % len(readers)
                    for position in (10, 11):
                        bad = ids[position - 1]
                        for seconds in (5, 20):
                            for reader in readers[offset:] + readers[:offset]:
                                result = trial(reader, bad, repair_seconds=seconds)
                                report["cases"].append({
                                    "state": f"repair_{position}_{seconds}s", "round": index + 1,
                                    "bad_id": bad, "repair_seconds": seconds, **result,
                                })
                return report
            persistent_rounds = 1 if stock_delay else rounds
            report["persistent_rounds"] = persistent_rounds
            scenarios = [("clean", None, 0, rounds)]
            for position in (10, 11):
                bad = ids[position - 1]
                scenarios.append((f"persistent_{position}", bad, 0, persistent_rounds))
                scenarios.append((f"repair_{position}", bad, 1, rounds))
                if stock_delay:
                    scenarios.append((f"late_repair_{position}", bad, 3, 1))
            scenarios.append(("restored", None, 0, rounds))
            orders = list(permutations(readers))
            for state, bad, repair_after, trials in scenarios:
                for index in range(trials):
                    for reader in orders[index % len(orders)]:
                        result = trial(reader, bad, repair_after)
                        report["cases"].append({"state": state, "round": index + 1, "bad_id": bad,
                                                "repair_after": repair_after, **result})
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=positive_int,
                        help="default 6, or 4 rotations with --timed-repair. Use 24 for all --immediate orders")
    parser.add_argument("--timed-repair", action="store_true",
                        help="run only 5- and 20-second repairs with all four readers and default delays")
    parser.add_argument("--immediate", action="store_true",
                        help="add a fourth reader that delays only retries of isolated IDs")
    parser.add_argument("--stock-delay", action="store_true",
                        help="use MLflow's default delays and run persistent and late-repair cases once")
    parser.add_argument("--output", type=Path, help="save per-request and client observations as JSON or JSON.gz")
    args = parser.parse_args()
    report = run(args.rounds, args.stock_delay, args.immediate, args.timed_repair)
    if args.output:
        opener = gzip.open if args.output.suffix == ".gz" else open
        with opener(args.output, "wt", encoding="utf-8") as stream:
            json.dump(report, stream, separators=(",", ":"))
            stream.write("\n")
    print("state round reader first_count first_ms all_intact_ms total_ms GETs repeat_GETs healthy_repeats"
          + (" full_ms" if args.timed_repair else ""))
    for c in report["cases"]:
        times = [f"{c[k] / 1e6:.2f}" if c[k] is not None else "-"
                 for k in ("first_healthy_ns", "all_intact_ns", "elapsed_ns")]
        outcome = []
        if args.timed_repair:
            outcome.append("missed" if c["missed_repair"] else f"{c['full_recovery_ns'] / 1e6:.2f}")
        print(c["state"], c["round"], c["reader"], c["first_count"], *times,
              c["s3_gets"], c["repeated_gets"], c["repeated_healthy_gets"], *outcome)


if __name__ == "__main__":
    main()
