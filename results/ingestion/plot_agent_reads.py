"""Plot historical span reads relative to stored content and median trace write time."""
import argparse
import gzip
from itertools import product
import json
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt


MODES = {
    "single": ("One span per call", "#355e80"),
    "eight": ("Eight spans per call", "#a45523"),
    "whole": ("Entire trace in one call", "#298273"),
}


def plot(report, output):
    cases = {(c["steps"], c["mode"]): c for c in report["cases"]}
    steps = sorted({n for n, _ in cases})
    if not steps or len(cases) != len(report["cases"]) or set(cases) != set(product(steps, MODES)):
        raise ValueError("Expected one case per batch size at each trace length")
    sizes = []
    for n in steps:
        stored = {cases[n, mode]["stored_bytes"] for mode in MODES}
        if len(stored) != 1 or min(stored) <= 0:
            raise ValueError(f"Expected matching stored content sizes at {n} steps")
        sizes.append(stored.pop())

    height = 2 + len(steps)
    fig, axes = plt.subplots(1, 2, figsize=(8.5, height), sharey=True)
    fig.subplots_adjust(left=.20, right=.97, top=1 - 1.3 / height, bottom=.04, wspace=.17)
    fig.suptitle("How batch size affects agent trace ingestion", x=.04, ha="left",
                 fontsize=16, weight="bold", color="#172f40")
    for i, (mode, (label, color)) in enumerate(MODES.items()):
        rows = [cases[n, mode] for n in steps]
        reads = [c["historical_bytes"] / c["stored_bytes"] for c in rows]
        seconds = [median(c["elapsed_ns"]) / 1e9 for c in rows]
        positions = [y + (i - 1) * .24 for y in range(len(steps))]
        for ax, values, fmt in zip(axes, (reads, seconds), ("{:.1f}×", "{:.2f} s"), strict=True):
            bars = ax.barh(positions, values, height=.19, color=color, label=label)
            labels = [fmt.format(v) if v else "0" for v in values]
            ax.bar_label(bars, labels=labels, padding=4, fontsize=10, color="#172f40")

    for ax, title in zip(axes, ("Bytes reread / final span bytes", "Median time to write a trace"), strict=True):
        ax.set_title(title, fontsize=11.5, loc="left", weight="bold", color="#172f40", pad=12)
        ax.spines[:].set_visible(False)
        ax.set_xticks([])
        ax.set_ylim(len(steps) - .5, -.5)
        ax.tick_params(length=0, colors="#354b58", pad=9)
        ax.margins(x=.30)
        for y in range(1, len(steps)):
            ax.axhline(y - .5, lw=.8, color="#dce4e8")
    axes[0].set_yticks(range(len(steps)), [
        f"{n} steps\n{size / 2**20:.1f} MiB stored" for n, size in zip(steps, sizes, strict=True)
    ])
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper left", ncol=3,
               bbox_to_anchor=(.025, 1 - .45 / height), frameon=False, columnspacing=1.6)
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
