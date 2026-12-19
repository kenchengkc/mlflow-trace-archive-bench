"""Plot paired changes in p95 span latency during timed system-wide sync trials."""
import argparse
import gzip
import json
from math import ceil
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import FixedLocator, StrMethodFormatter

from results.ingestion.compare_otlp_timed_sync import comparisons


INK = "#172f40"
QUEUE = "#126e60"
OTHER = "#526c81"
MEDIAN = "#b7551b"


def plot(rows, output):
    rows = sorted(rows, key=lambda row: row["round"])
    rates = sorted({row["rate"] for row in rows})
    if not rates:
        raise ValueError("No matched sync trials")
    fig, axes = plt.subplots(2, len(rates), figsize=(8.5, 6.1), sharex=True, sharey=True, squeeze=False)
    fig.subplots_adjust(left=.22, right=.975, bottom=.12, top=.8, wspace=.14, hspace=.28)
    fig.text(.03, .93, "Paired p95 span latency, sync minus control", color=INK, weight="bold", fontsize=15)
    fig.legend(handles=[
        Line2D([], [], linestyle="none", marker="o", color=QUEUE, label="Slow queue after sync start"),
        Line2D([], [], linestyle="none", marker="o", color=OTHER, markerfacecolor="white",
               label="No slow queue observed"),
        Line2D([], [], color=MEDIAN, linestyle="--", label="Median change"),
    ], loc="upper left", bbox_to_anchor=(.015, .92), ncol=3, frameon=False, labelcolor=INK,
        columnspacing=1.4, handletextpad=.45, fontsize=10)
    for (post, run), rate in zip(axes.T, rates, strict=True):
        pairs = [row for row in rows if row["rate"] == rate]
        x = [pair["round"] + 1 for pair in pairs]
        queued = [bool(pair["sync"]["queue_samples"]) for pair in pairs]
        for ax, key in ((post, "p95_ms"), (run, "run_p95_ms")):
            changes = [pair["sync"][key] - pair["control"][key] for pair in pairs]
            center = median(changes)
            ax.axhline(0, color=OTHER, linewidth=1)
            ax.vlines(x, 0, changes, color="#aec4d4", linewidth=2)
            ax.axhline(center, color=MEDIAN, linestyle="--", linewidth=1.5)
            ax.scatter(x, changes, facecolors=[QUEUE if q else "white" for q in queued],
                       edgecolors=[QUEUE if q else OTHER for q in queued], linewidths=1.4, s=35, zorder=3)
            ax.set_title(f"{center:+.1f} ms", loc="right", color=MEDIAN, weight="bold", fontsize=10)
            # Keep both small delays and multi-second backlog differences visible.
            ax.set_yscale("symlog", linthresh=50)
            ax.yaxis.set_major_locator(FixedLocator([-5000, -500, -50, 0, 50, 500, 5000]))
            ax.yaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
            ax.minorticks_off()
            ax.spines[:].set_visible(False)
            ax.tick_params(length=0, colors="#354b58", labelsize=10)
            ax.margins(x=.06, y=.04)
            ax.set_axisbelow(True)
            ax.grid(axis="y", color="#e2e9ed")
        post.set_title(f"{rate} spans/s", loc="left", color=INK, weight="bold", fontsize=11)
        run.set_xticks(x[::ceil(len(x) / 12)])
    for row, window in zip(axes, ("Next second", "Measured run"), strict=True):
        bounds = row[0].get_position()
        fig.text(.078, bounds.y0 + bounds.height / 2, f"{window}\n(ms)", color=INK, weight="bold",
                 ha="center", va="center", fontsize=10)
    fig.supxlabel("Trial pair", y=.035, color=INK, weight="bold", fontsize=11)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with gzip.open(args.input, "rt", encoding="utf-8") as stream:
        plot(comparisons(json.load(stream)), args.output)
