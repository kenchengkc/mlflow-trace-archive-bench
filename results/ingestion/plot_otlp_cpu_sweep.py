"""Plot saturation counts and trial ranges by busy CPU workers at 680 spans/s."""
import argparse
import csv
from itertools import product
from math import isfinite
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import LogLocator, MaxNLocator


INK = "#172f40"
TRACKING = {"on": ("#355e80", -.17), "off": ("#126e60", .17)}
METRICS = {
    "p95_ms": "End-to-end p95 (ms)",
    "queue_growth": "Queue growth (spans)",
    "client_write_pct": "Polls with ClientWrite (%)",
}
WORKERS = range(5)
SCHEDULES = range(1, 4)


def plot(rows, output):
    trials = {}
    for row in rows:
        key = int(row["active_workers"]), row["tracking"], int(row["schedule"])
        if key in trials or row["saturated"] not in ("True", "False"):
            raise ValueError(f"Duplicate trial or invalid saturation flag for {key}")
        data = {metric: float(row[metric]) for metric in METRICS}
        if not all(map(isfinite, data.values())) or data["p95_ms"] <= 0 or not 0 <= data["client_write_pct"] <= 100:
            raise ValueError("Invalid CPU sweep measurements")
        trials[key] = {**data, "saturated": row["saturated"] == "True"}
    if trials.keys() != set(product(WORKERS, TRACKING, SCHEDULES)):
        raise ValueError("Expected all three schedules for each worker count and tracking setting")

    fig, axes = plt.subplots(2, 2, figsize=(9, 6.8), sharex=True)
    fig.subplots_adjust(left=.105, right=.97, top=.795, bottom=.095, hspace=.34, wspace=.24)
    fig.text(.03, .936, "CPU contention and hybrid ingestion at 680 spans/s", color=INK, weight="bold", fontsize=15)
    counts, *panels = axes.flat
    counts.set_title("Saturated trials", loc="left", color=INK, weight="bold", fontsize=11, pad=9)
    counts.set_yticks(range(4), ["0", "1/3", "2/3", "3/3"])
    counts.set_ylim(0, 3.2)
    for setting, (color, offset) in TRACKING.items():
        x = [n + offset for n in WORKERS]
        groups = [[trials[n, setting, s] for s in SCHEDULES] for n in WORKERS]
        counts.bar(x, [sum(t["saturated"] for t in group) for group in groups],
                   width=.29, color=color, label=f"Utility tracking {setting}")
        for ax, metric in zip(panels, METRICS, strict=True):
            values = [[t[metric] for t in group] for group in groups]
            ax.vlines(x, list(map(min, values)), list(map(max, values)), color=color, linewidth=1.6)
            for endpoint in (min, max):
                ax.scatter(x, list(map(endpoint, values)), s=23, edgecolors=color, facecolors="white",
                           linewidths=1.4, zorder=3)
            ax.scatter(x, list(map(median, values)), marker="_", s=155, color=color, linewidths=3, zorder=4)

    for ax, (metric, title) in zip(panels, METRICS.items(), strict=True):
        ax.yaxis.set_major_locator(MaxNLocator(5, integer=True))
        if metric == "p95_ms":
            values = [t[metric] for t in trials.values()]
            if max(values) >= 10 * min(values):
                ax.set_yscale("log")
                ax.yaxis.set_major_locator(LogLocator(subs=(1, 2, 5)))
                ax.yaxis.set_minor_formatter("")
                title = "End-to-end p95 (ms, log scale)"
        elif metric == "queue_growth":
            ax.axhline(0, color="#899eac", linewidth=1)
        ax.set_title(title, loc="left", color=INK, weight="bold", fontsize=11, pad=9)
        ax.yaxis.set_major_formatter("{x:,g}")
        ax.margins(y=.12)
    for ax in axes.flat:
        ax.set_xlim(-.55, 4.55)
        ax.set_xticks(WORKERS)
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#e2e9ed")
        ax.spines[:].set_visible(False)
        ax.tick_params(which="both", length=0, colors="#354b58", labelsize=10, pad=6)
    for ax in axes[-1]:
        ax.set_xlabel("Busy CPU workers", color=INK, fontsize=11, labelpad=7)
    handles, labels = counts.get_legend_handles_labels()
    handles.extend([Line2D([], [], marker="_", markersize=13, markeredgewidth=3, color=INK, linestyle="none"),
                    Line2D([], [], marker="o", markersize=5, markerfacecolor="white", color=INK, linestyle="none")])
    fig.legend(handles, [*labels, "Median", "Minimum and maximum"], loc="upper left", bbox_to_anchor=(.015, .92),
               frameon=False, labelcolor=INK, ncol=4, columnspacing=1.5, handletextpad=.4, fontsize=10)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.input.open(encoding="utf-8", newline="") as stream:
        plot(csv.DictReader(stream), args.output)
