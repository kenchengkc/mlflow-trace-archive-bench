"""Compare request time, backlog and PostgreSQL waits with two and three busy workers."""
import argparse
import csv
from itertools import product
from math import isclose, isfinite
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.patches import Patch
from matplotlib.ticker import MaxNLocator
from matplotlib.transforms import blended_transform_factory


INK = "#172f40"
PARTS = (
    ("extra_sql_ms", "SQL calls", "#355e80"),
    ("extra_fetch_ms", "Row fetch", "#70afcf"),
    ("extra_other_driver_ms", "Other driver", "#845aa6"),
    ("extra_other_server_ms", "Other server", "#126e60"),
    ("extra_client_ms", "Client / HTTP", "#e3a352"),
)


def plot(rows, output):
    pairs = sorted(rows, key=lambda r: (int(r["schedule"]), r["tracking"] != "on"))
    if [(int(r["schedule"]), r["tracking"]) for r in pairs] != list(product(range(1, 4), ("on", "off"))):
        raise ValueError("Expected each schedule and tracking setting once")
    values = [[float(r[key]) for key, _, _ in PARTS] for r in pairs]
    for row, parts in zip(pairs, values, strict=True):
        if not all(map(isfinite, parts)) or not isclose(sum(parts), float(row["extra_busy_ms"]), abs_tol=1e-9):
            raise ValueError("Request times must add up to the change in mean duration")

    fig, ax = plt.subplots(figsize=(9, 4.3))
    fig.subplots_adjust(left=.25, right=.70, bottom=.09, top=.66)
    fig.text(.03, .90, "From two to three busy CPU workers at 680 spans/s", color=INK, weight="bold", fontsize=15)
    fig.legend(handles=[Patch(color=color, label=label) for _, label, color in PARTS],
               loc="upper left", bbox_to_anchor=(.015, .87), ncol=5, frameon=False,
               labelcolor=INK, columnspacing=1.5, handletextpad=.5, fontsize=10)
    for x, title in ((.08, "Schedule"), (.19, "Utility\ntracking"), (.475, "Change in mean request time (ms)"),
                     (.78, "Extra backlog\n(spans)"), (.92, "ClientWrite\n(pct. points)")):
        fig.text(x, .685, title, ha="center", color=INK, fontsize=10, weight="bold")

    labels = dict(transform=blended_transform_factory(fig.transFigure, ax.transData),
                  ha="center", va="center", color=INK, fontsize=10.5)
    for i, (row, parts) in enumerate(zip(pairs, values, strict=True)):
        if i % 2 == 0:
            fig.text(.08, i + .5, row["schedule"], weight="bold", **labels)
            if i:
                ax.axhline(i - .5, xmin=-.49, xmax=1.61, clip_on=False, color="#e2e9ed")
        fig.text(.19, i, row["tracking"].title(), **labels)
        fig.text(.78, i, f"{int(row['extra_queue_growth']):+,}", **labels)
        fig.text(.92, i, f"{float(row['client_write_change_pp']):+.2f}".replace("-", "−"), **labels)
        left = right = 0
        for value, (_, _, color) in zip(parts, PARTS, strict=True):
            ax.barh(i, value, left=right if value > 0 else left, height=.58, color=color)
            left += min(0, value)
            right += max(0, value)
        ax.annotate(f"{sum(parts):+.2f}", (right, i), xytext=(4, 0), textcoords="offset points",
                    va="center", color=INK, fontsize=9.5)

    ax.set(yticks=[], ylim=(len(pairs) - .5, -.5))
    ax.margins(x=.17)
    ax.xaxis.set_major_locator(MaxNLocator(6))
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
    with args.input.open(encoding="utf-8", newline="") as stream:
        plot(csv.DictReader(stream), args.output)
