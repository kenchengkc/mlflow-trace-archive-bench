"""Plot launchd kernel CPU time and two independent file markers on a common clock."""
import argparse
from collections import Counter
import gzip
from itertools import pairwise
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator


INK = "#172f40"
SECOND = 1_000_000_000


def cpu_bins(samples):
    """Assign each counter increment to the second nearest its interval midpoint."""
    totals = Counter()
    for (a, previous, b), (c, current, d) in pairwise(samples):
        if not a <= b < c <= d or current < previous:
            raise ValueError("Expected increasing launchd counter readings and sample times")
        second = (a + b + c + d + 2 * SECOND) // (4 * SECOND)
        totals[second] += current - previous
    return totals


def plot(path, output):
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        sync = json.load(stream)["sync"]
    cpu = cpu_bins(sync["launchd_cpu"])
    fig, (activity, markers) = plt.subplots(2, 1, sharex=True, figsize=(8.5, 4), height_ratios=(3, 1))
    fig.subplots_adjust(left=.21, right=.965, bottom=.19, top=.82, hspace=.08)
    fig.text(.035, .91, "launchd kernel CPU time and file writeback", fontsize=15, weight="bold", color=INK)
    activity.bar(list(cpu), list(cpu.values()), width=1, color="#126e60")
    activity.yaxis.set_major_locator(MaxNLocator(5, integer=True))
    activity.set_ylabel("PID 1 CPU\n(ms per second)", rotation=0, va="center", labelpad=47,
                        color=INK, weight="bold", fontsize=10)
    labels = ("Database volume", "APFS image")
    for y, samples, color in zip((1, 0), sync["markers"], ("#b7551b", "#594180"), strict=True):
        times = [(a + b) / (2 * SECOND) for a, b in samples]
        markers.scatter(times, [y] * len(times), color=color, s=46, zorder=3, clip_on=False)
    markers.set_yticks([1, 0], labels, color=INK, weight="bold")
    markers.set(ylim=(-.5, 1.5), xlim=(-.5, max(cpu) + .5))
    markers.xaxis.set_major_locator(MaxNLocator(10, steps=[1, 2, 3, 5, 10], integer=True))
    markers.set_xlabel("Elapsed time from launch (s)", weight="bold", color=INK, labelpad=9, fontsize=11)
    for axis in (activity, markers):
        axis.spines[:].set_visible(False)
        axis.tick_params(length=0, colors="#354b58", labelsize=10)
        axis.set_axisbelow(True)
        axis.grid(axis="y", color="#e2e9ed")
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    plot(args.input, args.output)
