"""Plot the span at p95 in each matched trial at 680 spans/s."""
import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.patches import Patch
from matplotlib.ticker import MaxNLocator
from matplotlib.transforms import blended_transform_factory

from results.ingestion.compare_otlp_p95 import breakdown
from results.ingestion.compare_otlp_timed_sync import read_report


INK = "#172f40"
PARTS = (
    ("blocked_ms", "Blocked behind prior requests", "#126e60"),
    ("server_ms", "Server", "#537da6"),
    ("other_ms", "Other", "#e3a352"),
)


def plot(pairs, output):
    pairs = sorted(pairs, key=lambda row: row["pair"])
    if not pairs:
        raise ValueError("No matched trials at 680 spans/s")
    height = 1.55 + .48 * len(pairs)
    fig, ax = plt.subplots(figsize=(8.5, height))
    fig.subplots_adjust(left=.275, right=.845, top=1 - 1.17 / height, bottom=.38 / height)
    fig.text(.03, 1 - .31 / height, "P95 span latency at 680 spans/s", color=INK, weight="bold", fontsize=15)
    fig.legend(handles=[Patch(color=color, label=label) for _, label, color in PARTS],
               loc="upper left", bbox_to_anchor=(.015, 1 - .38 / height), ncol=3, frameon=False,
               labelcolor=INK, columnspacing=1.8, handletextpad=.55, fontsize=10)
    for x, label, align in ((.03, "Pair", "left"), (.095, "Trial", "left"), (.25, "Wait polls", "right"),
                            (.275, "Latency (ms)", "left"), (.97, "Δ p95 (ms)", "right")):
        fig.text(x, 1 - 1.05 / height, label, ha=align, color=INK, fontsize=10, weight="bold")

    labels = {"transform": blended_transform_factory(fig.transFigure, ax.transData), "va": "center", "color": INK}
    for i, pair in enumerate(pairs):
        if i:
            ax.axhline(i - .5, xmin=-.43, xmax=1.22, clip_on=False, color="#e2e9ed", lw=.8)
        fig.text(.05, i, str(pair["pair"]), ha="center", fontsize=10, weight="bold", **labels)
        delta = pair["sync"]["p95_ms"] - pair["control"]["p95_ms"]
        fig.text(.97, i, f"{delta:+.1f}", ha="right", fontsize=11, weight="bold", **labels)
        for arm, offset in (("control", -.19), ("sync", .19)):
            trial = pair[arm]
            y = i + offset
            fig.text(.095, y, arm.title(), fontsize=9.5, **labels)
            fig.text(.25, y, f"{trial['wait_pct']:.1f}%", ha="right", fontsize=9.5, **labels)
            left = 0
            for key, _, color in PARTS:
                ax.barh(y, trial[key], left=left, height=.29, color=color)
                left += trial[key]
            ax.annotate(f"{trial['p95_ms']:.1f}", (left, y), xytext=(4, 0),
                        textcoords="offset points", va="center", color=INK, fontsize=9)
    ax.set(yticks=[], ylim=(len(pairs) - .5, -.5))
    ax.margins(x=.12)
    ax.xaxis.set_major_locator(MaxNLocator(5, integer=True))
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0, colors="#354b58", labelsize=10)
    ax.set_axisbelow(True)
    ax.grid(axis="x", color="#e2e9ed")
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    plot(breakdown(read_report(args.input)), args.output)
