"""Compare MLflow write time and earlier span data returned for the longest trace."""
import argparse
import gzip
from itertools import product
import json
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.transforms import blended_transform_factory


MODES = {"single": "One span\nper call", "eight": "Eight spans\nper call", "whole": "Entire trace\nin one call"}
READERS = {"stock": ("Stock MLflow", "#355e80"), "projected": ("Usage and cost summaries", "#298273")}


def byte_label(size):
    if size >= 2**20:
        return f"{size / 2**20:,.2f} MiB"
    if size >= 1024:
        return f"{size / 1024:,.1f} KiB"
    return f"{size} B"


def plot(report, output):
    steps = max(c["steps"] for c in report["cases"])
    rows = [c for c in report["cases"] if c["steps"] == steps]
    cases = {(c["mode"], c["reader"]): c for c in rows}
    if len(rows) != len(cases) or set(cases) != set(product(MODES, READERS)):
        raise ValueError("Expected one stock and one projected case per batch size")
    rounds = {len(c["elapsed_ns"]) for c in rows}
    if len({c["stored_bytes"] for c in rows}) != 1 or len(rounds) != 1 or 0 in rounds:
        raise ValueError("Expected matching trace sizes and round counts")

    fig, ax = plt.subplots(figsize=(8.5, 4.5))
    fig.subplots_adjust(left=.18, right=.60, top=.70, bottom=.05)
    fig.suptitle(f"Writing a {steps}-step agent trace", x=.04, ha="left",
                 fontsize=16, weight="bold", color="#172f40")
    table = blended_transform_factory(fig.transFigure, ax.transData)
    left, data_x, reduction_x = ax.get_position().x0, .79, .96
    for x, title, align in ((left, "Median write time", "left"),
                            (data_x, "Earlier span data", "right"),
                            (reduction_x, "Reduction", "right")):
        fig.text(x, .74, title, ha=align, fontsize=11.5, weight="bold", color="#172f40")

    for i, (reader, (label, color)) in enumerate(READERS.items()):
        samples = [cases[mode, reader] for mode in MODES]
        seconds = [median(c["elapsed_ns"]) / 1e9 for c in samples]
        positions = [y + (i - .5) * .33 for y in range(len(MODES))]
        bars = ax.barh(positions, seconds, height=.25, color=color, label=label)
        labels = [f"{s:.2f} s" if s >= .1 else f"{s * 1000:.3g} ms" for s in seconds]
        ax.bar_label(bars, labels=labels, padding=4, fontsize=10, color="#172f40")
        for y, case in zip(positions, samples, strict=True):
            ax.text(data_x, y, byte_label(case["historical_bytes"]), transform=table,
                    ha="right", va="center", fontsize=10, color=color)

    for y, mode in enumerate(MODES):
        before = cases[mode, "stock"]["historical_bytes"]
        after = cases[mode, "projected"]["historical_bytes"]
        reduction = f"{1 - after / before:.2%}" if before else "—"
        if 0 < after * 10000 < before:
            reduction = ">99.99%"
        ax.text(reduction_x, y, reduction, transform=table, ha="right", va="center",
                fontsize=11, color="#172f40", weight="bold")
        if y:
            ax.plot([left, reduction_x], [y - .5] * 2, transform=table, lw=.8, color="#dce4e8", clip_on=False)
    ax.set_yticks(range(len(MODES)), list(MODES.values()))
    ax.set_ylim(len(MODES) - .5, -.5)
    ax.set_xticks([])
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0, colors="#354b58", pad=9)
    ax.margins(x=.30)
    fig.legend(loc="upper left", ncol=2, bbox_to_anchor=(.025, .91), frameon=False, columnspacing=1.6)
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
