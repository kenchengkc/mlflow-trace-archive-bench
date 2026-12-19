"""Probe TOAST extension locks with the default and a larger PostgreSQL WAL limit."""
import argparse
import gzip
import json
from pathlib import Path

from bench.ingestion.otlp_arrivals import environment
from bench.ingestion.otlp_hybrid_phases import RATES, _trial


def run():
    trials = []
    for limit, rates in ((None, RATES), (4096, reversed(RATES))):
        for rate in rates:
            trial = _trial(rate, "sampled", 0, 32, 16, storage=True, max_wal_size_mb=limit)
            if not trial["storage"]["sizes"]:
                raise RuntimeError("No TOAST file observations during replay")
            trials.append(trial)
    return {**environment(), "trials": trials}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = run()
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, separators=(",", ":"))
