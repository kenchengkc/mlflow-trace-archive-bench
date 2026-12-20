"""Show the requests that blocked each trial's p95 batch at 680 spans/s."""
import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.patches import Patch
from matplotlib.ticker import MaxNLocator
from matplotlib.transforms import blended_transform_factory

from results.ingestion.compare_otlp_backlog import backlogs
from results.ingestion.compare_otlp_timed_sync import read_report


INK = "#172f40"
PARTS = (
    ("pg_ms", "PostgreSQL waits (est.)", "#126e60"),
    ("gc_ms", "Python GC overlap", "#845aa6"),
    ("server_other_ms", "Other server", "#84a6c6"),
    ("client_ms", "Client / HTTP", "#e3a352"),
)


def plot(pairs, output):
    pairs = sorted(pairs, key=lambda row: row["pair"])
    if not pairs:
        raise ValueError("No matched trials at 680 spans/s")
    height = 1.55 + .48 * len(pairs)
    fig, ax = plt.subplots(figsize=(8.5, height))
    fig.subplots_adjust(left=.375, right=.97, top=1 - 1.17 / height, bottom=.38 / height)
    fig.text(.03, 1 - .31 / height, "Requests blocking the p95 batch at 680 spans/s",
             color=INK, weight="bold", fontsize=15)
    fig.legend(handles=[Patch(color=color, label=label) for _, label, color in PARTS],
               loc="upper left", bbox_to_anchor=(.015, 1 - .38 / height), ncol=4, frameon=False,
               labelcolor=INK, columnspacing=1.8, handletextpad=.55, fontsize=10)
    columns = ((.05, "Pair", "center"), (.095, "Trial", "left"), (.198, "Client", "center"),
               (.297, "Requests", "center"), (.375, "Blocked (ms)", "left"))
    for x, label, align in columns:
        fig.text(x, 1 - 1.05 / height, label, ha=align, color=INK, fontsize=10, weight="bold")

    labels = {"transform": blended_transform_factory(fig.transFigure, ax.transData), "va": "center", "color": INK}
    for i, pair in enumerate(pairs):
        if i:
            ax.axhline(i - .5, xmin=-.58, clip_on=False, color="#e2e9ed", lw=.8)
        fig.text(.05, i, str(pair["pair"]), ha="center", fontsize=10, weight="bold", **labels)
        for arm, offset in (("control", -.19), ("sync", .19)):
            trial = pair[arm]
            y = i + offset
            first, last = trial["first"], trial["last"]
            requests = str(first) if first is not None else "–"
            if first != last:
                requests = f"{first}–{last}"
            for (x, _, align), value in zip(columns[1:4], (arm.title(), trial["client"], requests), strict=True):
                fig.text(x, y, str(value), ha=align, fontsize=9.5, **labels)
            left = 0
            for key, _, color in PARTS:
                ax.barh(y, trial[key], left=left, height=.29, color=color)
                left += trial[key]
            ax.annotate(f"{trial['blocked_ms']:.1f}", (left, y), xytext=(4, 0),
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
    plot(backlogs(read_report(args.input)), args.output)
