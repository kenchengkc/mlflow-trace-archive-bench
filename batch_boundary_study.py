"""Compare three readers on either side of MLflow's 10-trace search batch boundary."""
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

from batch_recovery_study import malformed_archive
from benchmark import positive_int
from boundary_checks import verify_boundary
from boundary_readers import iter_boundary_batches
from local_s3 import local_s3
from mlflow_driver import open_store
from partial_batch_api import partial_api
from partial_batch_study import observe
from s3_read_fixture import archive_object_key, archive_read_fixture, seed_read_fixture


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


def run(rounds=6):
    import mlflow
    from mlflow.environment_variables import _MLFLOW_SEARCH_TRACES_MAX_BATCH_SIZE, MLFLOW_HTTP_REQUEST_MAX_RETRIES

    batch_size = _MLFLOW_SEARCH_TRACES_MAX_BATCH_SIZE.get()
    if batch_size != 10 or rounds < 1:
        raise ValueError("Use a search batch size of 10 and a positive number of rounds")
    budget = MLFLOW_HTTP_REQUEST_MAX_RETRIES.default
    dependencies = {p: version(p) for p in ("SQLAlchemy", "requests", "urllib3", "boto3", "botocore")}
    report = {
        "packages": {"mlflow": mlflow.__version__, **dependencies}, "system": platform.system(),
        "architecture": platform.machine(), "sqlite": sqlite3.sqlite_version, "traces": 11,
        "padding_bytes": 65536, "batch_size": batch_size, "rounds": rounds, "cases": [],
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

            def trial(reader, bad, repair):
                def progressive(requested):
                    return iter_boundary_batches(requested, api, reader, batch_size, budget)

                fault = malformed_archive(endpoint.client, endpoint.bucket, keys[bad]) if bad else nullcontext()
                with fault as restore:
                    result = observe(reader, client, api, experiment, expected, archive_uri, endpoint, paths,
                                     (budget, 0, 0), bad if repair else None, restore if repair else None,
                                     progressive=progressive)
                verify_boundary(result, ids, bad, repair)
                result.update(metrics(result, ids, bad))
                return result

            for reader in READERS:
                trial(reader, None, False)
            scenarios = [("clean", None, False)]
            for position in (10, 11):
                scenarios.extend([(f"persistent_{position}", ids[position - 1], False),
                                  (f"repair_{position}", ids[position - 1], True)])
            scenarios.append(("restored", None, False))
            orders = list(permutations(READERS))
            for state, bad, repair in scenarios:
                for index in range(rounds):
                    for reader in orders[index % len(orders)]:
                        result = trial(reader, bad, repair)
                        report["cases"].append({"state": state, "round": index + 1, "bad_id": bad, **result})
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=positive_int, default=6, help="six rounds cover every reader order")
    parser.add_argument("--output", type=Path, help="save per-request and client observations as JSON or JSON.gz")
    args = parser.parse_args()
    report = run(args.rounds)
    if args.output:
        opener = gzip.open if args.output.suffix == ".gz" else open
        with opener(args.output, "wt", encoding="utf-8") as stream:
            json.dump(report, stream, separators=(",", ":"))
            stream.write("\n")
    print("state round reader first_count first_ms all_intact_ms total_ms GETs repeat_GETs healthy_repeats")
    for c in report["cases"]:
        times = [f"{c[k] / 1e6:.2f}" if c[k] is not None else "-"
                 for k in ("first_healthy_ns", "all_intact_ns", "elapsed_ns")]
        print(c["state"], c["round"], c["reader"], c["first_count"], *times,
              c["s3_gets"], c["repeated_gets"], c["repeated_healthy_gets"])


if __name__ == "__main__":
    main()
