"""Measure PostgreSQL storage before and after two matched batches on stock MLflow."""
import argparse
import gzip
from importlib.metadata import version
import json
from pathlib import Path
import platform
from tempfile import TemporaryDirectory

from benchmark import positive_int, postgres_settings
from local_postgres import db_sql, local_database
from mlflow_driver import MLFLOW_REVISION, open_store
from storage_reuse_fixture import archive_first_batch, ingest_batch, verify_readback
from storage_reuse_measure import control_autovacuum, snapshot, vacuum


def measure_arm(sql, uri, experiment, traces, padding, archival):
    with open_store(uri) as store, TemporaryDirectory(prefix="reuse-", dir="/tmp") as tmp:
        root = Path(tmp)
        phases = {"first_batch": snapshot(sql, root)}
        if archival:
            archive_first_batch(store, root, traces)
        phases["after_archival"] = snapshot(sql, root)
        vacuum(sql)
        phases["after_vacuum"] = snapshot(sql, root)
        ingest_batch(store, experiment, 2, traces, padding)
        phases["second_batch"] = snapshot(sql, root)
        checks = verify_readback(store, sql, experiment, root, traces, padding, archival)
    return {"padding_bytes": padding, "archival": archival, "phases": phases, "readback": checks}


def verify_pair(trials, traces):
    off, on = sorted(trials, key=lambda t: t["archival"])
    if off["phases"]["first_batch"] != on["phases"]["first_batch"]:
        raise ValueError("Cloned arms started with different physical or logical storage")
    if off["readback"]["span_readback_sha256"] != on["readback"]["span_readback_sha256"]:
        raise ValueError("MLflow returned different spans across the two arms")
    for trial in (off, on):
        for phase, data in trial["phases"].items():
            stored_in_archive = traces if trial["archival"] and phase != "first_batch" else 0
            span_count = 2 * traces if phase == "second_batch" else traces
            if (data["span_rows"] != span_count
                    or data["nonempty_span_rows"] != span_count - stored_in_archive
                    or data["artifact_files"] != stored_in_archive):
                raise ValueError(f"Unexpected span or archive population at {phase}")
        before = trial["phases"]["after_archival"]
        after = trial["phases"]["after_vacuum"]
        if before["logical_span_bytes"] != after["logical_span_bytes"]:
            raise ValueError("VACUUM changed live payload bytes")
    live_bytes = off["phases"]["second_batch"]["logical_span_bytes"]
    first_bytes = off["phases"]["first_batch"]["logical_span_bytes"]
    if on["phases"]["second_batch"]["logical_span_bytes"] != live_bytes - first_bytes:
        raise ValueError("Second-batch payload bytes differ between arms")


def run(traces=512, rounds=3):
    from sqlalchemy.engine import make_url

    if min(traces, rounds) < 1:
        raise ValueError("Both traces and rounds must be positive")
    with local_database() as (sql, uri):
        url = make_url(uri)
        seed_uri = url.set(database="reuse_seed").render_as_string(hide_password=False)
        trial_uri = url.set(database="reuse_trial").render_as_string(hide_password=False)
        seed_sql = db_sql(sql, "reuse_seed")
        trial_sql = db_sql(sql, "reuse_trial")
        report = {
            "packages": {p: version(p) for p in ("mlflow", "SQLAlchemy", "psycopg2-binary")},
            "mlflow_revision": MLFLOW_REVISION,
            "postgres_settings": postgres_settings(sql),
            "toast_compression": sql("SHOW default_toast_compression"),
            "python": platform.python_version(), "system": platform.system(),
            "architecture": platform.machine(), "rounds": rounds, "traces_per_batch": traces,
            "vacuum": "ordinary VACUUM, automatic vacuum disabled for public tables and TOAST",
            "trials": [],
        }
        for number in range(1, rounds + 1):
            for padding in (0, 64 * 1024):
                sql("CREATE DATABASE reuse_seed")
                with open_store(seed_uri) as seed:
                    control_autovacuum(seed_sql)
                    experiment = seed.create_experiment("storage-reuse")
                    ingest_batch(seed, experiment, 1, traces, padding)
                pair = []
                for archival in ((False, True) if number % 2 else (True, False)):
                    sql("CREATE DATABASE reuse_trial TEMPLATE reuse_seed")
                    trial = measure_arm(trial_sql, trial_uri, experiment, traces, padding, archival)
                    pair.append({"round": number, **trial})
                    sql("DROP DATABASE reuse_trial")
                verify_pair(pair, traces)
                report["trials"].extend(pair)
                sql("DROP DATABASE reuse_seed")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--traces", type=positive_int, default=512, help="single-span traces per batch")
    parser.add_argument("--rounds", type=positive_int, default=3, help="fresh database pairs per span size")
    parser.add_argument("--output", type=Path, help="save phase snapshots and readback checks as JSON or JSON.gz")
    args = parser.parse_args()
    report = run(args.traces, args.rounds)
    if args.output:
        opener = gzip.open if args.output.suffix == ".gz" else open
        with opener(args.output, "wt", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2)
            stream.write("\n")
    print("round  padding_B  archival  post_vacuum_B  second_growth_B  final_tracking_B  artifact_B  spans_verified")
    for trial in report["trials"]:
        phases = trial["phases"]
        after_vacuum = phases["after_vacuum"]["tracking_bytes"]
        final = phases["second_batch"]
        print(trial["round"], trial["padding_bytes"], "on" if trial["archival"] else "off",
              after_vacuum, final["tracking_bytes"] - after_vacuum, final["tracking_bytes"],
              final["artifact_bytes"], trial["readback"]["spans_read_back"], sep="  ")


if __name__ == "__main__":
    main()
