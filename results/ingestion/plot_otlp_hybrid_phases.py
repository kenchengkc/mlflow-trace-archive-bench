"""Show the waiting queue and time per request in paired hybrid batching trials."""
import argparse
import gzip
from itertools import product
import json
from math import isclose, isfinite
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator


INK = "#172f40"
RATES = (560, 680)
PHASES = {"driver": ("DB driver", "#355e80"), "server_other": ("App outside driver", "#298273"),
          "http_other": ("HTTP outside app", "#e4ac4c"), "encode": ("Encoding", "#9c8ab5")}


def read_profiles(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as source:
        report = json.load(source)
    rows = [r for r in report["trials"] if r["mode"] == "profile"]
    trials = {(r["rate"], r["round"]): r for r in rows}
    rounds = range(report["rounds"])
    if not rounds or len(trials) != len(rows) or set(trials) != set(product(RATES, rounds)):
        raise ValueError(f"Expected one profiled trial per rate and round in {path}")
    cycles = report["cycles"]
    for trial in rows:
        depths, service = trial["queue_depths"], trial["service_ms"]
        if (cycles < 1 or len(depths) != cycles or any(d < 0 or not isfinite(d) for d in depths)
                or any(service[k] < 0 or not isfinite(service[k]) for k in (*PHASES, "budget"))
                or service["budget"] == 0 or not isclose(sum(service[k] for k in PHASES), service["busy"])):
            raise ValueError(f"Invalid queue depths or service times in {path}")
    host = "macOS" if report["system"] == "Darwin" else report["system"]
    return host, {rate: [trials[rate, i] for i in rounds] for rate in RATES}


def plot(path, output):
    host, profiles = read_profiles(path)
    fig, axes = plt.subplots(2, 2, figsize=(8.5, 7), sharex="row", sharey="row")
    fig.subplots_adjust(left=.12, right=.966, top=.81, bottom=.095, hspace=.65, wspace=.12)
    fig.suptitle(f"Profiled hybrid batching on {host}", x=.03, y=.98, ha="left",
                 fontsize=16, weight="bold", color=INK)
    peak = 3
    for (queue, bars), (rate, trials) in zip(axes.T, profiles.items(), strict=True):
        queue.set_title(f"{rate} spans/s", color=INK, weight="bold", pad=10)
        depths = [t["queue_depths"] for t in trials]
        peak = max(peak, *map(max, depths))
        cycles = range(1, len(depths[0]) + 1)
        by_cycle = list(zip(*depths, strict=True))
        lines = queue.plot(cycles, by_cycle, color="#aac0d0", linewidth=1.2)
        lines[0].set_label("Individual rounds")
        queue.plot(cycles, list(map(median, by_cycle)), label="Median queue",
                   color="#355e80", linewidth=2.2, marker="o", markersize=4)
        queue.set_xticks(sorted({1, *range(4, len(cycles), 4), len(cycles)}))
        queue.yaxis.set_major_locator(MaxNLocator(4, integer=True))
        queue.yaxis.set_major_formatter("{x:,.0f}")
        queue.set_xlabel("Cycle", color=INK)
        queue.grid(axis="y", color="#e2e9ed")

        times = [t["service_ms"] for t in trials]
        rounds = range(1, len(times) + 1)
        totals = [0] * len(times)
        for key, (label, color) in PHASES.items():
            values = [t[key] for t in times]
            bars.barh(rounds, values, left=totals, height=.62, color=color, label=label)
            totals = [x + y for x, y in zip(totals, values, strict=True)]
        budgets = [t["budget"] for t in times]
        bars.plot(budgets, rounds, "|", markersize=18, markeredgewidth=4.5, color="white")
        bars.plot(budgets, rounds, "|", markersize=18, markeredgewidth=2, color=INK, label="Budget")
        for i, total, budget in zip(rounds, totals, budgets, strict=True):
            bars.annotate(f"{total:.1f}", (max(total, budget), i), xytext=(5, 0),
                          textcoords="offset points", va="center", fontsize=9, color=INK)
        bars.set_yticks(rounds)
        bars.set_ylim(len(times) + .6, .4)
        bars.set_xlabel("Mean time per request (ms)", color=INK)
        bars.xaxis.set_major_locator(MaxNLocator(5))
        bars.margins(x=.2)
        bars.grid(axis="x", color="#e2e9ed")
        for ax in (queue, bars):
            ax.spines[:].set_visible(False)
            ax.tick_params(length=0, colors="#354b58", labelsize=9.5)
            ax.set_axisbelow(True)

    axes[0, 0].set_ylim(-.05 * peak, 1.1 * peak)
    axes[0, 0].set_ylabel("Spans waiting at cycle end", color=INK, weight="bold", labelpad=6)
    axes[1, 0].set_ylabel("Round", color=INK, weight="bold", labelpad=6)
    for ax, top in zip(axes[:, 0], (.93, .455), strict=True):
        fig.legend(*ax.get_legend_handles_labels(), loc="upper center", ncol=5, fontsize=9.5,
                   bbox_to_anchor=(.5, top), frameon=False, columnspacing=1.2, labelcolor=INK)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    plot(args.input, args.output)
