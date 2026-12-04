"""Measure PostgreSQL storage as stock MLflow archives and ingests matched trace batches."""
import argparse
import gzip
from importlib.metadata import version
import json
from pathlib import Path
import platform
from tempfile import TemporaryDirectory

from bench.ingestion.storage_reuse_fixture import (
    archive_cohort, archive_first_batch, ingest_batch, ingest_interleaved_seed,
    verify_cohort_routes, verify_readback,
)
from bench.ingestion.storage_reuse_measure import control_autovacuum, page_reuse, snapshot, toast_pages, vacuum
from bench.shared.cli import positive_int
from bench.shared.local_postgres import db_sql, local_database, postgres_settings
from bench.shared.mlflow_driver import MLFLOW_REVISION, open_store


def measure_arm(store, sql, root, experiment, traces, padding, archival):
    phases = {"first_batch": snapshot(sql, root)}
    if archival:
        archive_first_batch(store, root, traces)
    phases["after_archival"] = snapshot(sql, root)
    vacuum(sql)
    phases["after_vacuum"] = snapshot(sql, root)
    ingest_batch(store, experiment, 2, traces, padding)
    phases["second_batch"] = snapshot(sql, root)
    checks = verify_readback(store, sql, experiment, root, traces, padding, int(archival))
    return {"phases": phases, "readback": checks}


def measure_window(store, sql, root, experiment, traces, padding, archival, cycles):
    seed = snapshot(sql, root)
    previous_pages = toast_pages(sql)
    steps = []
    archived_batches = 0
    for cycle in range(1, cycles + 1):
        if archival:
            archive_cohort(store, root, cycle, traces)
            archived_batches = cycle
        after_archive = snapshot(sql, root)
        vacuum(sql)
        after_vacuum = snapshot(sql, root)
        vacuum_pages = toast_pages(sql)
        if after_archive["logical_span_bytes"] != after_vacuum["logical_span_bytes"]:
            raise ValueError("VACUUM changed live span content size")
        ingest_batch(store, experiment, cycle + 2, traces, padding)
        final = snapshot(sql, root)
        final_pages = toast_pages(sql)
        verify_cohort_routes(sql, cycle + 2, traces, archived_batches)
        if any(p["artifact_files"] != archived_batches * traces for p in (after_archive, after_vacuum, final)):
            raise ValueError(f"Unexpected archive file count in cycle {cycle}")
        steps.append({
            "cycle": cycle, "after_archival": after_archive, "after_vacuum": after_vacuum,
            "after_ingest": final, "page_reuse": page_reuse(previous_pages, vacuum_pages, final_pages),
        })
        previous_pages = final_pages
    checks = verify_readback(store, sql, experiment, root, traces, padding, archived_batches, batches=cycles + 2)
    return {"seed": seed, "cycles": steps, "readback": checks}


def verify_pair(trials, traces):
    off, on = sorted(trials, key=lambda t: t["archival"])
    if off["readback"]["span_readback_sha256"] != on["readback"]["span_readback_sha256"]:
        raise ValueError("MLflow returned different spans across the two arms")
    if "cycles" in off:
        if off["seed"] != on["seed"]:
            raise ValueError("Cloned arms started with different rolling-window seeds")
        for left, right in zip(off["cycles"], on["cycles"], strict=True):
            off_added = left["after_ingest"]["logical_span_bytes"] - left["after_vacuum"]["logical_span_bytes"]
            on_added = right["after_ingest"]["logical_span_bytes"] - right["after_vacuum"]["logical_span_bytes"]
            if off_added != on_added:
                raise ValueError("Appended cohort size differs between arms")
        return
    if off["phases"]["first_batch"] != on["phases"]["first_batch"]:
        raise ValueError("Cloned arms started with different physical or logical storage")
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


def run(traces=512, rounds=3, *, cycles=None):
    from sqlalchemy.engine import make_url

    if min(traces, rounds) < 1 or (cycles is not None and cycles < 1):
        raise ValueError("Traces, rounds and cycles must be positive")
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
        if cycles is not None:
            report["rolling_cycles"] = cycles
        for number in range(1, rounds + 1):
            for padding in (0, 64 * 1024):
                sql("CREATE DATABASE reuse_seed")
                with open_store(seed_uri) as seed:
                    control_autovacuum(seed_sql)
                    experiment = seed.create_experiment("storage-reuse")
                    if cycles is None:
                        ingest_batch(seed, experiment, 1, traces, padding)
                    else:
                        ingest_interleaved_seed(seed, experiment, traces, padding)
                pair = []
                for archival in ((False, True) if number % 2 else (True, False)):
                    sql("CREATE DATABASE reuse_trial TEMPLATE reuse_seed")
                    with open_store(trial_uri) as store, TemporaryDirectory(prefix="reuse-", dir="/tmp") as tmp:
                        args = (store, trial_sql, Path(tmp), experiment, traces, padding, archival)
                        trial = measure_arm(*args) if cycles is None else measure_window(*args, cycles)
                    pair.append({"round": number, "padding_bytes": padding, "archival": archival, **trial})
                    sql("DROP DATABASE reuse_trial")
                verify_pair(pair, traces)
                report["trials"].extend(pair)
                sql("DROP DATABASE reuse_seed")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--traces", type=positive_int, default=512, help="single-span traces per batch")
    parser.add_argument("--rounds", type=positive_int, default=3, help="fresh database pairs per span size")
    parser.add_argument("--cycles", type=positive_int, help="run a rolling window for this many archive/vacuum/ingest cycles")
    parser.add_argument("--output", type=Path, help="save phase snapshots and readback checks as JSON or JSON.gz")
    args = parser.parse_args()
    report = run(args.traces, args.rounds, cycles=args.cycles)
    if args.output:
        opener = gzip.open if args.output.suffix == ".gz" else open
        with opener(args.output, "wt", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2)
            stream.write("\n")
    if args.cycles is not None:
        print("round  padding_B  archival  cycle  tracking_B  artifact_B  reoccupied_TOAST_pages")
        for trial in report["trials"]:
            for step in trial["cycles"]:
                print(trial["round"], trial["padding_bytes"], "on" if trial["archival"] else "off",
                      step["cycle"], step["after_ingest"]["tracking_bytes"], step["after_ingest"]["artifact_bytes"],
                      step["page_reuse"]["reoccupied_blocks"], sep="  ")
        return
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
