"""Compare MLflow's trace archival candidate query before and after its ordering index."""
import argparse
import hashlib
import json
import os
import platform
from pathlib import Path

from bench.selection.queues import CREATE_INDEX, INDEX, MLFLOW_REVISION, QUERY, prepare
from bench.selection.timing import EXPLAIN_PREFIX, measured_rounds
from bench.shared.cli import positive_int
from bench.shared.local_postgres import Sql, local_postgres, postgres_settings


def measure(sql: Sql, batch_size: int, samples: int) -> tuple[dict, str]:
    values = {"batch_size": batch_size}
    result_rows = sql(QUERY, variables=values)
    plans = measured_rounds(sql, {"candidate": EXPLAIN_PREFIX + QUERY}, values, samples)
    return plans["candidate"], result_rows


def run_case(rows: int, archived_pct: int, batch_size: int, samples: int, indexed_first: bool):
    with local_postgres() as sql:
        counts = prepare(sql, rows, archived_pct)
        expected_rows = min(batch_size, counts["eligible_before"] - counts["archived"])
        measurements, results = {}, {}
        order = ["indexed", "baseline"] if indexed_first else ["baseline", "indexed"]
        for variant in order:
            if variant == "indexed":
                sql(CREATE_INDEX)
                index_bytes = int(sql(f"SELECT pg_relation_size('{INDEX}');"))
            elif indexed_first:
                sql(f"DROP INDEX {INDEX};")
            measurements[variant], results[variant] = measure(sql, batch_size, samples)
        if results["baseline"] != results["indexed"]:
            raise RuntimeError("The index variants returned different ordered candidate rows.")
        returned = results["baseline"].splitlines()
        if len(returned) != expected_rows:
            raise RuntimeError(f"Expected {expected_rows} candidates, got {len(returned)}.")
        settings = postgres_settings(sql)
    case = {
        "rows": rows, "archived_pct": archived_pct, **counts, "returned": len(returned),
        "result_sha256": hashlib.sha256(results["baseline"].encode()).hexdigest(),
        "measurement_order": order, "index_bytes": index_bytes, **measurements,
    }
    return case, settings


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=positive_int, nargs="+", default=[10000, 100000])
    parser.add_argument("--archived-pct", type=int, nargs="+", default=[0, 50, 95])
    parser.add_argument("--batch-size", type=positive_int, default=100)
    parser.add_argument("--samples", type=positive_int, default=7)
    parser.add_argument("--output", type=Path, help="save raw timings and representative PostgreSQL plans as JSON")
    args = parser.parse_args()
    if any(p < 0 or p > 100 for p in args.archived_pct):
        parser.error("--archived-pct must be between 0 and 100 inclusive")
    report = {
        "mlflow_revision": MLFLOW_REVISION,
        "system": platform.system(), "architecture": platform.machine(), "cpu_count": os.cpu_count(),
        "python": platform.python_version(),
        "batch_size": args.batch_size, "samples_per_variant": args.samples, "cases": [],
    }
    print("     rows  archived  returned   baseline ms    indexed ms", flush=True)
    for rows in args.rows:
        for pct in args.archived_pct:
            indexed_first = len(report["cases"]) % 2 == 1
            case, report["postgres_settings"] = run_case(rows, pct, args.batch_size, args.samples, indexed_first)
            report["cases"].append(case)
            print(f"{rows:9,d}  {pct:7}%  {case['returned']:8}  {case['baseline']['median_ms']:12.3f}  "
                  f"{case['indexed']['median_ms']:12.3f}", flush=True)
    if args.output:
        args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
