"""Plot median paired time savings and the frequency of faster writes on both hosts."""
import argparse
import gzip
from itertools import product
import json
from math import isfinite
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.patches import Patch, Rectangle


BATCHES = {"single": "1", "two": "2", "four": "4", "eight": "8", "sixteen": "16", "whole": "All"}
COLORS = {range(5, 7): "#a2ddcd", range(2, 5): "#edf1f4", range(2): "#f5c9ab"}
INK = "#172f40"


def read_cases(path, system):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as source:
        report = json.load(source)
    if report["system"] != system or report["rounds"] != 6:
        raise ValueError(f"Expected six paired rounds on {system} in {path}")
    rows = report["paired"]
    cases = {(r["steps"], r["mode"]): r for r in rows}
    steps = {n for n, _ in cases}
    if not steps or len(rows) != len(cases) or set(cases) != set(product(steps, BATCHES)):
        raise ValueError(f"Expected one result per trace length and batch size in {path}")
    if any(r["wins"] not in range(7) or not isfinite(r["median_saving_pct"]) for r in rows):
        raise ValueError(f"Invalid win count or time saving in {path}")
    return cases


def plot(linux, macos, output):
    hosts = {"Linux": read_cases(linux, "Linux"), "macOS": read_cases(macos, "Darwin")}
    if hosts["Linux"].keys() != hosts["macOS"].keys():
        raise ValueError("Trace lengths must match on both hosts")
    steps = sorted({n for n, _ in hosts["Linux"]})
    height = 1.63 + .34 * len(steps)
    fig, axes = plt.subplots(1, 2, figsize=(8.5, height))
    fig.subplots_adjust(left=.095, right=.975, top=1 - 1.08 / height, bottom=.55 / height, wspace=.08)
    fig.suptitle("Median write time saved with usage summaries", x=.025, y=1 - .12 / height,
                 ha="left", fontsize=16, weight="bold", color=INK)
    for ax, (host, cases) in zip(axes, hosts.items(), strict=True):
        ax.set_axis_off()
        ax.set_xlim(0, len(BATCHES))
        ax.set_ylim(len(steps), 0)
        ax.text(0, -.98, host, color=INK, fontsize=13, weight="bold")
        ax.text(len(BATCHES), -.98, "Spans per call", color="#485d6a", fontsize=10, ha="right")
        for x, (mode, label) in enumerate(BATCHES.items()):
            ax.text(x + .5, -.25, label, ha="center", color=INK, fontsize=10, weight="bold")
            for y, n in enumerate(steps):
                case = cases[n, mode]
                fill = next(color for counts, color in COLORS.items() if case["wins"] in counts)
                ax.add_patch(Rectangle((x, y), 1, 1, facecolor=fill, edgecolor="white", lw=1.5))
                saving = case["median_saving_pct"]
                value = f"{saving:+.0f}%" if abs(saving) >= 1 else f"{saving:+.1f}%"
                if abs(saving) < .05:
                    value = "≈0%"
                ax.text(x + .5, y + .5, value.replace("-", "−"), ha="center", va="center",
                        color=INK, fontsize=9.5)

    axes[0].text(-.16, -.25, "Steps", ha="right", color=INK, fontsize=10, weight="bold")
    for y, n in enumerate(steps):
        axes[0].text(-.16, y + .5, str(n), ha="right", va="center", color=INK, fontsize=10)
    legend = [Patch(facecolor=color, label=f"Faster in {counts[0]}–{counts[-1]} of 6 pairs")
              for counts, color in COLORS.items()]
    fig.legend(handles=legend, loc="lower center", ncol=3, frameon=False, labelcolor=INK, fontsize=10)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--linux", type=Path, required=True)
    parser.add_argument("--macos", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    plot(args.linux, args.macos, args.output)
