"""Place observed PostgreSQL extension queues inside traced launchd sync calls."""
import argparse
import gzip
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from matplotlib.ticker import MaxNLocator

from results.ingestion.compare_otlp_disk_io import queues
from results.ingestion.compare_otlp_fs_usage import comparisons
from results.ingestion.compare_otlp_waits import MS


INK = "#172f40"
SYNC = "#b8d1e2"
QUEUE = "#126e60"
CLEAN = "#b7551b"


def plot(path, output):
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        report = json.load(stream)
    rows = sorted(comparisons(report), key=lambda row: row[1])
    if not rows:
        raise ValueError("No complete launchd sync calls during ingestion")

    fig, ax = plt.subplots(figsize=(8.5, 2 + .39 * len(rows)))
    fig.subplots_adjust(left=.255, right=.865, bottom=.15, top=.72)
    fig.text(.03, .92, "PostgreSQL extension queues during launchd sync calls",
             color=INK, weight="bold", fontsize=15)
    fig.legend(handles=[
        Patch(color=SYNC, label="launchd sync duration"),
        Line2D([], [], linestyle="none", marker="|", markersize=11, markeredgewidth=2,
               color=QUEUE, label="Slow TOAST queue sample"),
        Line2D([], [], linestyle="none", marker="D", color=CLEAN, label="Database volume marker clean"),
    ], loc="upper left", bbox_to_anchor=(.015, .895), ncol=3, frameon=False, labelcolor=INK,
        columnspacing=1.2, handletextpad=.45, fontsize=10)

    columns = (.055, .139, .213, .934)
    bounds = ax.get_position()
    for x, label in zip(columns, ("Round", "Spans/s", "WAL", "Queue polls"), strict=True):
        fig.text(x, .74, label, ha="center", color=INK, weight="bold", fontsize=10)

    for i, (trial, start, end, event, _) in enumerate(rows):
        storage = trial["storage"]
        origin = start - storage["start_ns"]
        stop = end - storage["start_ns"]
        duration = (end - start) / MS
        samples = [((a + b) / 2 - origin) / MS for a, b, _, _ in queues(trial)
                   if origin <= a <= b <= stop]
        clean = [(b - start) / MS for _, b in report["sync"]["markers"][0] if start <= b <= end]
        ax.barh(i, duration, color=SYNC, height=.62)
        ax.plot(samples, [i] * len(samples), "|", color=QUEUE, markersize=10, markeredgewidth=1.8)
        ax.scatter(clean, [i] * len(clean), marker="D", s=40, color=CLEAN, edgecolor="white", zorder=3)
        ax.annotate(f"{duration:,.0f} ms", (duration, i), (5, 0), textcoords="offset points",
                    va="center", fontsize=9.5, color=INK)
        values = (trial["round"] + 1, trial["rate"], f'{storage["max_wal_bytes"] / 2**30:g} GiB',
                  len(samples) if event else "n/a")
        y = bounds.y1 - (i + .5) * bounds.height / len(rows)
        poll_color = QUEUE if samples else "#647789"
        for x, value in zip(columns, values, strict=True):
            fig.text(x, y, str(value), ha="center", va="center", fontsize=10,
                     color=poll_color if x == columns[-1] else INK,
                     weight="bold" if x == columns[-1] else "normal")

    ax.set(yticks=[], ylim=(len(rows) - .5, -.5), xlim=(0, 1.16 * max(b - a for _, a, b, _, _ in rows) / MS))
    ax.xaxis.set_major_locator(MaxNLocator(7, integer=True))
    ax.set_xlabel("Time from sync entry (ms)", color=INK, weight="bold", fontsize=11, labelpad=7)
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
    plot(args.input, args.output)
