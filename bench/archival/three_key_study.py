"""Compare trace archival finalizers against stock MLflow on matched PostgreSQL queues."""

import argparse
import gzip
import json
import platform
from contextlib import nullcontext
from importlib.metadata import version
from pathlib import Path
from statistics import mean, median
from tempfile import TemporaryDirectory

from bench.archival.drain_fixture import seed_queue, verify_readback
from bench.archival.drain_measure import BATCH_SIZE, RETENTION, measure_drain
from bench.shared.cli import positive_int
from bench.shared.local_postgres import local_database, postgres_settings
from bench.shared.mlflow_driver import MLFLOW_REVISION, open_store

WORKLOADS = {"default": 0, "extra_50": 50}
CROSSOVER_WORKLOADS = {"default": 0, "extra_5": 5, "extra_10": 10, "extra_25": 25, "extra_50": 50}
MODES = ("stock", "three_key")
OUTPUT_FILES = {"baseline": "three-key-study.json.gz", "crossover": "three-key-crossover.json.gz",
                "tag-upsert": "tag-upsert-study.json.gz"}


def case_order(round_number, *, study="baseline", schedule_offset=0):
    index = round_number - 1
    if study not in OUTPUT_FILES or schedule_offset not in (0, 1) or (study == "baseline" and schedule_offset):
        raise ValueError("Unknown study or unsupported schedule offset")
    if study == "crossover":
        # Rotate the workload pairs through every position in five rounds.
        # Reverse each workload's mode order on its next appearance.
        workloads = list(CROSSOVER_WORKLOADS)
        cases = []
        for position in range(len(workloads)):
            workload_index = (index + position) % len(workloads)
            modes = MODES if (index + workload_index) % 2 == 0 else MODES[::-1]
            cases.extend((workloads[workload_index], mode) for mode in modes)
        return cases[::-1] if schedule_offset else cases
    # Across four rounds each case occupies every position. Within each workload
    # the stock and candidate queues are adjacent and alternate which runs first.
    workloads = list(WORKLOADS)
    if index % 4 in (1, 2):
        workloads.reverse()
    modes = ("stock", "tag_upsert") if study == "tag-upsert" else MODES
    if index % 2:
        modes = modes[::-1]
    cases = [(workload, mode) for workload in workloads for mode in modes]
    return cases[::-1] if schedule_offset else cases


def read_tags(connection):
    from mlflow.store.tracking.dbmodels.models import SqlTraceTag
    from sqlalchemy import select

    tags = {}
    rows = connection.execute(select(SqlTraceTag.request_id, SqlTraceTag.key, SqlTraceTag.value))
    for trace_id, key, value in rows:
        tags.setdefault(trace_id, {})[key] = value
    return tags


def prepare_tags(store, expected, extra):
    from mlflow.store.tracking.dbmodels.models import SqlTraceTag
    from mlflow.tracing.constant import SpansLocation, TraceTagKey
    from mlflow.utils.mlflow_tags import MLFLOW_ARTIFACT_LOCATION

    with store.engine.begin() as connection:
        original = read_tags(connection)
        if original.keys() != expected.keys():
            raise RuntimeError("Initial tags do not cover the seeded traces")
        for trace_id, tags in original.items():
            if (set(tags) != {TraceTagKey.SPANS_LOCATION, MLFLOW_ARTIFACT_LOCATION}
                    or tags[TraceTagKey.SPANS_LOCATION] != SpansLocation.TRACKING_STORE.value):
                raise RuntimeError(f"Unexpected default tags on {trace_id}: {tags}")
        if extra:
            rows = []
            for trace_id, tags in original.items():
                for index in range(extra):
                    key = f"user.tag.{index:02d}"
                    value = f"{trace_id}/{index}"
                    tags[key] = value
                    rows.append({"request_id": trace_id, "key": key, "value": value})
            connection.execute(SqlTraceTag.__table__.insert(), rows)
            if read_tags(connection) != original:
                raise RuntimeError("Seeded user tags do not match their input values")
        connection.exec_driver_sql("ANALYZE trace_tags")
    return original


def verify_tags(store, original, expected, archive_root, extra):
    from mlflow.tracing.constant import SpansLocation, TraceTagKey

    with store.engine.connect() as connection:
        archived = read_tags(connection)
    if archived.keys() != original.keys():
        raise RuntimeError("Archived tag rows refer to different traces than the input")
    for trace_id, tags in original.items():
        location = archive_root / expected[trace_id].experiment_id / "traces" / trace_id / "artifacts"
        final = {**tags, TraceTagKey.SPANS_LOCATION: SpansLocation.ARCHIVE_REPO.value,
                 TraceTagKey.ARCHIVE_LOCATION: location.as_uri()}
        if archived[trace_id] != final:
            raise RuntimeError(f"Archived tags differ from the expected keys or values on {trace_id}")
    return {
        "initial_tag_rows": sum(map(len, original.values())),
        "final_tag_rows": sum(map(len, archived.values())),
        "unchanged_input_tags_verified": sum(len(tags) - 1 for tags in original.values()),
        "user_tags_verified": extra * len(original),
    }


def run_queue(traces, workload, mode, *, diagnostics=False, count_tag_writes=False):
    from bench.archival.tag_upsert_finalizer import tag_upsert_finalizer
    from bench.archival.three_key_counts import count_pass_sql
    from bench.archival.three_key_finalizer import three_key_finalizer

    extra = CROSSOVER_WORKLOADS[workload]
    with local_database() as (sql, uri), open_store(uri) as store, TemporaryDirectory() as directory:
        settings = postgres_settings(sql)
        expected = seed_queue(store, traces)
        original = prepare_tags(store, expected, extra)
        archive_root = Path(directory).resolve()
        finalizers = {"stock": nullcontext, "three_key": three_key_finalizer, "tag_upsert": tag_upsert_finalizer}
        with finalizers[mode](store):
            with count_pass_sql(store, count_tag_writes=count_tag_writes) if diagnostics else nullcontext() as counts:
                passes = measure_drain(store, archive_root.as_uri(), expected)
        if diagnostics:
            # Omit diagnostic latency entirely. Timed comparisons have no SQL listeners.
            tag_rows_per_trace = 1 if mode == "three_key" else 2 + extra
            for row, count in zip(passes, counts, strict=True):
                n = row["archived_count"]
                if count["tag_selects"] != n or count["tag_rows"] != n * tag_rows_per_trace:
                    raise RuntimeError(f"Unexpected finalizer tag reads on pass {row['pass_number']}: {count}")
                if count_tag_writes:
                    expected_upserts = n if mode == "tag_upsert" else 0
                    if (count["tag_upserts"], count["tag_upsert_rows"]) != (expected_upserts, 2 * expected_upserts):
                        raise RuntimeError(f"Unexpected tag upsert count on pass {row['pass_number']}: {count}")
                del row["selection_ms"], row["total_ms"]
                row.update(count)
        readback = verify_readback(store, sql, expected, archive_root)
        tags = verify_tags(store, original, expected, archive_root, extra)
    return settings, {"workload": workload, "mode": mode, "passes": passes, "readback": readback, "tags": tags}


def summarize(rounds, pass_size):
    summary = {}
    workloads = {case["workload"] for case in rounds[0]["cases"]}
    candidate, = {case["mode"] for case in rounds[0]["cases"] if case["mode"] != "stock"}
    for workload in sorted(workloads, key=CROSSOVER_WORKLOADS.__getitem__):
        paired = []
        all_times = {mode: [] for mode in ("stock", candidate)}
        for trial in rounds:
            medians = {}
            for case in trial["cases"]:
                if case["workload"] == workload:
                    times = [p["total_ms"] for p in case["passes"] if p["archived_count"] == pass_size]
                    mode = case["mode"]
                    all_times[mode].extend(times)
                    medians[mode] = median(times)
            difference = medians[candidate] - medians["stock"]
            paired.append({"round": trial["round"], "stock_ms": medians["stock"], candidate + "_ms": medians[candidate],
                           "difference_ms": difference, "difference_pct": 100 * difference / medians["stock"]})
        deltas = [row["difference_ms"] for row in paired]
        summary[workload] = {
            "modes": {mode: {"passes": len(times), "mean_total_ms": mean(times), "median_total_ms": median(times)}
                      for mode, times in all_times.items()},
            "round_medians": paired,
            "paired": {"median_difference_ms": median(deltas), "min_difference_ms": min(deltas),
                       "max_difference_ms": max(deltas), candidate + "_faster_rounds": sum(delta < 0 for delta in deltas),
                       "median_difference_pct": median(row["difference_pct"] for row in paired)},
        }
    return summary


def compare(rounds=7, traces=92, *, study="baseline", schedule_offset=0):
    if rounds < 1 or traces < 1:
        raise ValueError("rounds and traces must be positive")
    candidate = "tag_upsert" if study == "tag-upsert" else "three_key"
    report = {
        "round_count": rounds, "traces_per_queue": traces, "max_traces_per_pass": BATCH_SIZE,
        "compared_pass_size": min(BATCH_SIZE, traces),
        "extra_user_tags_per_trace": CROSSOVER_WORKLOADS if study == "crossover" else WORKLOADS,
        "broader_retention": RETENTION, "artifact_storage": "local filesystem",
        "platform": platform.platform(), "python": platform.python_version(), "mlflow_revision": MLFLOW_REVISION,
        "packages": {name: version(name) for name in ("mlflow", "SQLAlchemy", "psycopg2-binary")},
        "timing": "Matched fresh queues, ANALYZE trace_tags after seeding. Synchronous archive_traces wall time. "
                  f"No detailed probes or SQL listeners. Paired differences are {candidate} minus stock round medians.",
        "counting": "One separate queue per case. SQL counts cover cursor executions during the archive pass. "
                    "Finalizer tag rows count rows returned by the tag collection SELECT only.",
        "rounds": [], "diagnostics": [],
    }
    if study != "baseline":
        report.update(study=study, schedule_offset=schedule_offset)
    if study == "tag-upsert":
        report["counting"] += (" Separate insert/update counts exclude ON CONFLICT DO UPDATE. "
                               "Upsert rows are PostgreSQL's affected rows for those statements.")
    reference = None
    for number in range(1, rounds + 2):
        diagnostic = number > rounds
        cases = []
        for workload, mode in case_order(number, study=study, schedule_offset=schedule_offset):
            settings, case = run_queue(traces, workload, mode, diagnostics=diagnostic,
                                       count_tag_writes=study == "tag-upsert")
            if settings != report.setdefault("postgresql", settings):
                raise RuntimeError("PostgreSQL settings changed between queues")
            observed = ([p["selected_ids"] for p in case["passes"]], case["readback"])
            if reference is not None and reference != observed:
                raise RuntimeError(f"Matched queues differ in ordered selection or readback for {workload}/{mode}")
            reference = observed
            cases.append(case)
        if diagnostic:
            report["diagnostics"] = cases
        else:
            report["rounds"].append({"round": number, "cases": cases})
    report["summary"] = summarize(report["rounds"], report["compared_pass_size"])
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study", choices=OUTPUT_FILES, default="baseline",
                        help="compare filtered tag reads, vary their tag count, or compare two-row tag upserts")
    parser.add_argument("--schedule-offset", type=int, choices=(0, 1), default=0,
                        help="use 1 for the second crossover or upsert runner to reverse each round's order")
    parser.add_argument("--rounds", type=positive_int, default=7)
    parser.add_argument("--traces", type=positive_int, default=92)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.study == "baseline" and args.schedule_offset:
        parser.error("--schedule-offset 1 requires --study crossover or tag-upsert")
    report = compare(args.rounds, args.traces, study=args.study, schedule_offset=args.schedule_offset)
    output = args.output or Path(OUTPUT_FILES[args.study])
    opener = gzip.open if output.suffix == ".gz" else open
    with opener(output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")
    candidate = "tag_upsert" if args.study == "tag-upsert" else "three_key"
    label = "Tag upsert" if args.study == "tag-upsert" else "Three-key"
    print(f"| Extra tags | Stock median ms | {label} median ms | Median paired difference ms |")
    print("| ---: | ---: | ---: | ---: |")
    workloads = report["extra_user_tags_per_trace"]
    for workload, extra in workloads.items():
        stats = report["summary"][workload]
        print(f"| {extra} | {stats['modes']['stock']['median_total_ms']:.3f} | "
              f"{stats['modes'][candidate]['median_total_ms']:.3f} | {stats['paired']['median_difference_ms']:+.3f} |")
    print(f"\nMedian counts per {report['compared_pass_size']}-trace diagnostic pass\n")
    columns = {"sql_statements": "All SQL", "finalizer_sql_statements": "Finalizer SQL", "tag_selects": "Tag SELECTs",
               "tag_rows": "Tag rows", "tag_lookups": "Tag lookups"}
    if args.study == "tag-upsert":
        columns.update(tag_inserts="Tag inserts", tag_updates="Tag updates", tag_upserts="Tag upserts",
                       tag_upsert_rows="Rows upserted")
    print("| Extra tags | Finalizer | " + " | ".join(columns.values()) + " |")
    print("| ---: | --- |" + " ---: |" * len(columns))
    for case in report["diagnostics"]:
        rows = [p for p in case["passes"] if p["archived_count"] == report["compared_pass_size"]]
        values = " | ".join(f"{median(row[key] for row in rows):g}" for key in columns)
        print(f"| {workloads[case['workload']]} | {case['mode']} | {values} |")
    print(f"\nSaved per-pass timings, diagnostic counts and readback checks to {output}.")


if __name__ == "__main__":
    main()
