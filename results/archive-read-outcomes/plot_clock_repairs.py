"""Plot full-page recovery times and missed repairs from a --timed-repair run."""
import argparse
import gzip
from itertools import product
import json
from math import ceil
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.lines import Line2D


READERS = {"stock": "Stock MLflow", "client": "Delayed splits",
           "immediate": "Immediate splits", "partial": "Server prototype"}
REPAIRS = {5: ("o", "#355e80"), 20: ("s", "#a45523")}


def plot(report, output):
    ids = report["search_ids"]
    rounds = range(1, report["rounds"] + 1)
    if len(ids) != 11 or not rounds or not report["stock_delay"]:
        raise ValueError("Expected an 11-trace --timed-repair run")
    times = {}
    for case in report["cases"]:
        seconds = case["repair_seconds"]
        ns = case["full_recovery_ns"]
        if case["missed_repair"] != (ns is None) or (ns is not None and ns < seconds * 1e9):
            raise ValueError("Full recovery must follow the repair and be absent for a miss")
        key = (ids.index(case["bad_id"]) + 1, case["reader"], seconds, case["round"])
        times[key] = None if ns is None else ns / 1e9
    if len(times) != len(report["cases"]) or set(times) != set(product((10, 11), READERS, REPAIRS, rounds)):
        raise ValueError("Expected one search per position, reader, repair time and round")

    fig, axes = plt.subplots(2, 1, figsize=(7.2, 6), sharex=True)
    fig.subplots_adjust(left=.27, right=.96, top=.80, bottom=.12, hspace=.40)
    fig.suptitle("Time to recover all 11 traces", x=.04, ha="left",
                 fontsize=16, weight="bold", color="#172f40")
    handles = [Line2D([], [], ls="", marker=m, color=c, label=f"Repair at {s} s")
               for s, (m, c) in REPAIRS.items()]
    fig.legend(handles=handles, loc="upper left", bbox_to_anchor=(.015, .93),
               ncol=2, frameon=False, fontsize=11)
    longest = max((t for t in times.values() if t is not None), default=20)
    axes[-1].set_xlim(0, 5 * ceil((longest + 1) / 5))
    axes[-1].set_xlabel("Seconds since search started", labelpad=7)
    for pos, ax in zip((10, 11), axes):
        ax.set_title(f"Trace {pos} malformed", loc="left", color="#172f40", weight="bold")
        ax.set_ylim(len(READERS) - .5, -.5)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, labelbottom=True, labelcolor="#354b58", pad=5, labelsize=10)
        ax.grid(axis="x", color="#dce4e8")
        labels = []
        for y, (reader, label) in enumerate(READERS.items()):
            if y % 2 == 0:
                ax.axhspan(y - .5, y + .5, color="#f4f7f9", zorder=0)
            for seconds, (symbol, color) in REPAIRS.items():
                samples = [times[pos, reader, seconds, i] for i in rounds]
                missed = samples.count(None)
                if missed:
                    label += f"\n{missed}/{len(rounds)} missed at {seconds} s"
                for i, t in enumerate(samples):
                    if t is not None:
                        offset = .8 * ((i + .5) / len(rounds) - .5)
                        ax.plot(t, y + offset, symbol, color=color, ms=4, zorder=3)
            labels.append(label)
        ax.set_yticks(range(len(READERS)), labels)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    opener = gzip.open if args.input.suffix == ".gz" else open
    with opener(args.input, "rt", encoding="utf-8") as source:
        plot(json.load(source), args.output)
