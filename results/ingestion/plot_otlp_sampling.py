"""Compare wait polling with inline and separate storage sampling."""
import argparse
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import MaxNLocator

from results.ingestion.compare_otlp_timed_sync import sampler_comparison


INK = "#172f40"
INLINE = "#b7551b"
SEPARATE = "#126e60"


def plot(baseline, separate, output):
    rates = sorted({row["rate"] for row in baseline})
    groups = [(rate, arm) for rate in rates for arm in ("sync", "control")]
    fig, axes = plt.subplots(1, 2, figsize=(8.5, 4.7), sharey=True)
    fig.subplots_adjust(left=.205, right=.91, bottom=.10, top=.71, wspace=.4)
    fig.text(.03, .91, "Wait polling in the second after the scheduled burst",
             color=INK, weight="bold", fontsize=15)
    fig.legend(handles=[
        Line2D([], [], color=INLINE, lw=4, label="Inline storage checks"),
        Line2D([], [], color=SEPARATE, lw=4, label="Separate storage checks"),
        Line2D([], [], linestyle="none", marker="o", color=INK, alpha=.4, label="Trial"),
        Line2D([], [], linestyle="none", marker="D", color=INK, label="Median"),
    ], loc="upper left", bbox_to_anchor=(.015, .895), ncol=4, frameon=False, labelcolor=INK,
        columnspacing=1.5, handletextpad=.55, fontsize=10)
    bounds = axes[0].get_position()
    for x, label in ((.03, "Spans/s"), (.12, "Arm")):
        fig.text(x, bounds.y1 + .03, label, color=INK, fontsize=10, weight="bold")
    for i, (rate, arm) in enumerate(groups):
        y = bounds.y1 - (i + .5) * bounds.height / len(groups)
        for x, text in ((.03, str(rate)), (.12, arm.title())):
            fig.text(x, y, text, color=INK, va="center", fontsize=10)
    metrics = (("max_gap_ms", "Longest polling gap (ms)"), ("wait_pct", "Polls with an extend wait (%)"))
    for ax, (key, label) in zip(axes, metrics, strict=True):
        ax.set_title(label, loc="left", color=INK, weight="bold", fontsize=11, pad=10)
        for i, (rate, arm) in enumerate(groups):
            if i:
                ax.axhline(i - .5, color="#e2e9ed", lw=1)
            for rows, y, color in ((baseline, i - .18, INLINE), (separate, i + .18, SEPARATE)):
                values = [row[arm][key] for row in rows if row["rate"] == rate]
                center = median(values)
                ax.scatter(values, [y] * len(values), s=23, color=color, alpha=.32, edgecolor="none")
                ax.scatter(center, y, marker="D", s=49, color=color, edgecolor="white", zorder=3)
                ax.text(1.04, y, f"{center:.2f}", transform=ax.get_yaxis_transform(), color=color,
                        va="center", weight="bold", fontsize=10)
        ax.set(yticks=[], ylim=(len(groups) - .5, -.5))
        ax.set_xlim(left=-.05 * ax.get_xlim()[1])
        ax.xaxis.set_major_locator(MaxNLocator(5, integer=True))
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors="#354b58", labelsize=10)
        ax.set_axisbelow(True)
        ax.grid(axis="x", color="#e2e9ed")
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    plot(*sampler_comparison(args.baseline, args.input), args.output)
