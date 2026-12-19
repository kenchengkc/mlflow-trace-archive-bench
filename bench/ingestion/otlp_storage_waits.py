"""Probe TOAST extension locks as the PostgreSQL WAL limit changes."""
import argparse
import gzip
import json
from pathlib import Path
from time import perf_counter_ns

from bench.ingestion.otlp_arrivals import environment
from bench.ingestion.otlp_hybrid_phases import RATES, _trial
from bench.shared.cli import positive_int


def run(*, disk_io=None, max_wal_mb=None, origin=None):
    pairs = [(max_wal_mb, rate) for rate in RATES]
    if max_wal_mb is None:
        pairs.extend((4096, rate) for rate in reversed(RATES))
    trials = []
    start = perf_counter_ns() if origin is None else origin
    for index, order in enumerate((pairs, pairs[::-1]) if disk_io else (pairs,)):
        for limit, rate in order:
            trial = _trial(rate, "sampled", index, 32, 16, storage=True, max_wal_size_mb=limit, disk_io=disk_io)
            if not trial["storage"]["sizes"]:
                raise RuntimeError("No TOAST file observations during replay")
            if disk_io == "pages":
                trial["storage"]["start_ns"] -= start
            trials.append(trial)
    return {**environment(), "trials": trials}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--disk-io", nargs="?", const="counters", choices=("counters", "pages"),
                        help="match macOS process I/O with checkpoint logs, optionally sample dirty pages")
    parser.add_argument("--max-wal-mb", type=positive_int, help="probe only this WAL limit in MiB")
    args = parser.parse_args()
    report = run(disk_io=args.disk_io, max_wal_mb=args.max_wal_mb)
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, separators=(",", ":"))
