"""Find the trace lengths at which compact usage summaries consistently save write time."""
import argparse
import gzip
import json
from pathlib import Path
from statistics import median

from bench.ingestion.agent_reads_study import BATCH_SIZES, run as measure
from bench.shared.cli import positive_int


STEPS = (4, 8, 12, 16, 20, 24, 32, 40, 48, 56, 64, 80, 96, 128)
ROUNDS = 6
MIN_WINS = 5


def paired_savings(stock, projected):
    differences = [a - b for a, b in zip(stock, projected, strict=True)]
    return {
        "stock_ms": median(stock) / 1e6,
        "projected_ms": median(projected) / 1e6,
        "wins": sum(d > 0 for d in differences),
        "median_saving_ms": median(differences) / 1e6,
        "median_saving_pct": median(100 * d / a for d, a in zip(differences, stock, strict=True)),
    }


def crossover(linux, macos):
    """Earliest sampled length meeting the win threshold through the longest trace."""
    if not linux or linux.keys() != macos.keys():
        raise ValueError("Expected the same trace lengths on both runners")
    first = None
    for steps in sorted(linux, reverse=True):
        if min(linux[steps], macos[steps]) < MIN_WINS:
            break
        first = steps
    return first


def run(sizes=STEPS, growth_bytes=8192):
    if not sizes or len(set(sizes)) != len(sizes) or min(sizes) < 1:
        raise ValueError("Use distinct positive step counts")
    report = {"cases": [], "paired": []}
    for steps in sizes:
        # Start fresh for each length to bound disk use and isolate the longer traces.
        trial = measure([steps], growth_bytes, ROUNDS, compare_projection=True, modes=tuple(BATCH_SIZES))
        cases = trial.pop("cases")
        report.update(trial)
        report["cases"].extend(cases)
        by_reader = {(c["mode"], c["reader"]): c for c in cases}
        for mode in BATCH_SIZES:
            stock, projected = (by_reader[mode, name] for name in ("stock", "projected"))
            for key in ("calls", "queries", "stored_bytes", "historical_rows", "current_rows",
                        "token_usage", "cost", "spans_read_back"):
                if stock[key] != projected[key]:
                    raise RuntimeError(f"{key} differs at {steps} steps, batch {mode}")
            stats = paired_savings(stock["elapsed_ns"], projected["elapsed_ns"])
            report["paired"].append({"steps": steps, "mode": mode, **stats})
    return report


def _wins_by_mode(report):
    wins = {mode: {} for mode in BATCH_SIZES}
    for row in report["paired"]:
        mode, steps, count = row["mode"], row["steps"], row["wins"]
        if (mode not in wins or type(steps) is not int or steps < 1 or steps in wins[mode]
                or type(count) is not int or not 0 <= count <= ROUNDS):
            raise ValueError("Invalid or duplicate paired result")
        wins[mode][steps] = count
    if not wins["whole"] or any(grid.keys() != wins["whole"].keys() for grid in wins.values()):
        raise ValueError("Each trace length must include every batch size")
    return wins


def compare(linux, macos):
    if (linux["system"], macos["system"]) != ("Linux", "Darwin"):
        raise ValueError("Pass Linux then macOS results")
    if (linux["rounds"] != ROUNDS or macos["rounds"] != ROUNDS
            or linux["growth_bytes"] != macos["growth_bytes"] or linux["packages"] != macos["packages"]):
        raise ValueError("Expected matched six-round runs with identical packages and input growth")
    left, right = _wins_by_mode(linux), _wins_by_mode(macos)
    return {mode: crossover(left[mode], right[mode]) for mode in BATCH_SIZES}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", nargs="+", type=positive_int)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--output", type=Path, help="save all paired measurements as JSON.gz")
    action.add_argument("--compare", nargs=2, type=Path, metavar=("LINUX", "MACOS"),
                        help="locate the crossover in two matching JSON.gz reports")
    args = parser.parse_args()
    if args.compare:
        if args.steps:
            parser.error("--steps applies only to new runs")
        with gzip.open(args.compare[0]) as linux, gzip.open(args.compare[1]) as macos:
            thresholds = compare(json.load(linux), json.load(macos))
        print("| Spans per call | First sustained win (steps) |")
        print("| ---: | ---: |")
        for mode, first in thresholds.items():
            print(f"| {BATCH_SIZES[mode] or 'All'} | {first or 'None'} |")
        return

    report = run(args.steps or STEPS)
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, separators=(",", ":"))
    print("| Steps | Batch | Stock ms | Summary ms | Median paired saving | Wins |")
    print("| ---: | ---: | ---: | ---: | ---: | ---: |")
    for r in report["paired"]:
        print(f"| {r['steps']} | {BATCH_SIZES[r['mode']] or 'All'} | {r['stock_ms']:.2f} | "
              f"{r['projected_ms']:.2f} | {r['median_saving_pct']:+.1f}% | {r['wins']}/{ROUNDS} |")


if __name__ == "__main__":
    main()
