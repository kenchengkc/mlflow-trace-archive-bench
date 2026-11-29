"""Plot paired round medians for the two tag-count crossover reports. Requires Matplotlib."""

import argparse
import gzip
import json
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator


HERE = Path(__file__).resolve().parent
REPORTS = HERE.parent / "three-key-crossover"


def plot(paths, output):
    fig, axes = plt.subplots(1, 2, figsize=(8.6, 4), sharex=True, sharey=True)
    fig.subplots_adjust(left=.12, right=.97, bottom=.24, top=.78, wspace=.08)
    for number, (ax, path) in enumerate(zip(axes, paths, strict=True), start=1):
        with gzip.open(path, "rt", encoding="utf-8") as stream:
            report = json.load(stream)
        levels = sorted(report["extra_user_tags_per_trace"].items(), key=lambda item: item[1])
        if [tags for _, tags in levels] != [0, 5, 10, 25, 50]:
            raise ValueError(f"Expected five crossover tag counts in {path}")
        for position, (workload, _) in enumerate(levels):
            rounds = report["summary"][workload]["round_medians"]
            deltas = [row["three_key_ms"] - row["stock_ms"] for row in rounds]
            # Give each observation a small vertical offset, preserving round order.
            y = [position + .3 * ((i + .5) / len(rounds) - .5) for i in range(len(rounds))]
            ax.scatter(deltas, y, s=22, facecolor="white", edgecolor="#46789b",
                       linewidth=.9, label="Paired round" if position == 0 else None, zorder=2)
            ax.scatter(median(deltas), position, s=38, marker="D", color="#162e42",
                       label="Median" if position == 0 else None, zorder=3)
        ax.set_title(f"Runner {number}", color="#172f40", fontsize=13, weight="bold")
        ax.set_yticks(range(len(levels)), [str(tags) for _, tags in levels])
        ax.set_ylim(len(levels) - .5, -.5)
        ax.axvline(0, color="#707d85", linewidth=1)
        ax.xaxis.set_major_locator(MaxNLocator(nbins=5))
        ax.grid(axis="x", color="#e2e8ec", linewidth=.7)
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors="#485d6a", labelsize=10, pad=5)
    axes[0].set_ylabel("Extra tags per trace", color="#485d6a")
    fig.supxlabel("Three-key minus stock (ms per three-trace pass)", y=.08, fontsize=11)
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper center", ncol=2,
               bbox_to_anchor=(.5, .99), frameon=False)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reports", type=Path, nargs=2,
                        default=[REPORTS / f"runner-{n}.json.gz" for n in (1, 2)])
    parser.add_argument("--output", type=Path, default=HERE / "three-key-crossover.png")
    args = parser.parse_args()
    plot(args.reports, args.output)
