"""Plot hybrid ingestion in capture order across the first utility tracking run."""
import argparse
import csv
from math import isfinite
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator


INK = "#172f40"
BLUE = "#355e80"
GREEN = "#126e60"


def plot(rows, output):
    trials = sorted((r for r in rows if int(r["run"]) == 1), key=lambda r: int(r["trial"]))
    x = range(1, len(trials) + 1)
    if not trials or [int(r["trial"]) for r in trials] != list(x):
        raise ValueError("Expected consecutive trial numbers starting at 1")
    states = [r["saturated"] for r in trials]
    split = states.count("True")
    if not 0 < split < len(trials) or states != ["True"] * split + ["False"] * (len(trials) - split):
        raise ValueError("Expected a single transition out of saturation in run 1")

    def series(key):
        values = [float(r[key]) for r in trials]
        if not all(isfinite(v) for v in values):
            raise ValueError(f"Invalid measurements for {key}")
        return values

    fig, axes = plt.subplots(4, 1, figsize=(9, 8.4), sharex=True)
    fig.subplots_adjust(left=.103, right=.97, top=.855, bottom=.08, hspace=.52)
    fig.text(.03, .953, "Hybrid ingestion at 680 spans/s", color=INK, weight="bold", fontsize=16)
    queue, times, cpu, waits = axes
    for ax, title in zip(axes, ("Client queue growth (spans)", "Mean time per request (ms)",
                                "Host CPU busy (%)", "PostgreSQL wait samples (%)"), strict=True):
        ax.axvline(split + .5, color="#899eac", linestyle="--", linewidth=1.2)
        ax.set_title(title, loc="left", color=INK, weight="bold", fontsize=11, pad=8)
        ax.yaxis.set_major_locator(MaxNLocator(4))
        ax.spines[:].set_visible(False)
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#e2e9ed")
        ax.tick_params(length=0, colors="#354b58", labelsize=10, pad=6)
        ax.set_xlim(.5, len(trials) + .5)
        ax.margins(y=.1)

    for left, right, label, color in ((1, split, "Saturated", BLUE),
                                      (split + 1, len(trials), "Below saturation", GREEN)):
        queue.text((left + right) / 2, 1.38, f"{label} ({left}–{right})", ha="center",
                   transform=queue.get_xaxis_transform(), color=color, weight="bold", fontsize=11)
    queue.bar(x, series("queue_growth"), width=.75, color=[BLUE] * split + [GREEN] * (len(trials) - split))
    queue.axhline(0, color="#526c81", linewidth=1)
    queue.yaxis.set_major_formatter("{x:,.0f}")

    times.plot(x, series("busy_ms"), color=BLUE, marker="o", markersize=4, label="Client busy")
    times.plot(x, series("server_ms"), color=GREEN, marker=".", markersize=5, label="Server")
    times.step(x, series("budget_ms"), where="mid", color="#ac531a", linestyle="--", linewidth=1.8,
               label="Client budget")
    cpu.plot(x, series("cpu_pct"), color=BLUE, marker="o", markersize=4)
    cpu.set_ylim(0, 104)
    waits.plot(x, series("client_write_pct"), color=BLUE, marker="o", markersize=4, label="ClientWrite")
    waits.plot(x, series("extension_pct"), color=GREEN, marker=".", markersize=5, label="File extension")
    waits.set_ylim(bottom=0)
    for ax in (times, waits):
        ax.legend(loc="lower right", bbox_to_anchor=(1, 1.02), frameon=False, ncol=3, fontsize=10,
                  borderaxespad=0, columnspacing=1.4, labelcolor=INK)
    waits.set_xticks(sorted({1, *range(4, len(trials), 4), len(trials)}))
    waits.set_xlabel("Trial in execution order", color=INK, fontsize=11, labelpad=8)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.input.open(encoding="utf-8", newline="") as stream:
        plot(csv.DictReader(stream), args.output)
