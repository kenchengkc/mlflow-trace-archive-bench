"""Plot the paired change in hybrid ingestion with PostgreSQL utility tracking enabled."""
import argparse
import csv
from math import isfinite
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator


INK = "#172f40"
ARMS = {
    "control": ("No scheduled sync", "#355e80", "o", -.15),
    "sync": ("One scheduled sync", "#126e60", "D", .15),
}
METRICS = {
    "p95_ms": "End-to-end p95 (ms)",
    "spans_per_second": "Throughput (spans/s)",
    "close_p95_ms": "Named cursor close p95 (ms)",
}


def plot(rows, output):
    pairs = {}
    for row in rows:
        pair = pairs.setdefault((int(row["run"]), int(row["pair"])), {})
        key = row["arm"], row["tracking"]
        if key in pair or key[0] not in ARMS or key[1] not in ("on", "off"):
            raise ValueError(f"Unexpected or duplicate trial {key}")
        pair[key] = {metric: float(row[metric]) for metric in METRICS}
        if not all(isfinite(x) and x >= 0 for x in pair[key].values()):
            raise ValueError("Expected finite, nonnegative latency and throughput")
    if not pairs or any(len(pair) != 4 for pair in pairs.values()):
        raise ValueError("Expected utility tracking on and off for both sync conditions")

    blocks = sorted(pairs)
    fig, axes = plt.subplots(len(METRICS), 1, figsize=(9, 7.6), sharex=True)
    fig.subplots_adjust(left=.12, right=.97, top=.82, bottom=.10, hspace=.46)
    fig.text(.03, .945, "Utility tracking on minus off at 680 spans/s", color=INK, weight="bold", fontsize=15)
    for ax, (metric, title) in zip(axes, METRICS.items(), strict=True):
        for i in range(1, len(blocks)):
            if blocks[i][0] != blocks[i - 1][0]:
                ax.axvline(i - .5, color="#899eac", linestyle="--", linewidth=1)
        ax.axhline(0, color="#526c81", linewidth=1)
        for arm, (label, color, marker, offset) in ARMS.items():
            x = [i + offset for i in range(len(blocks))]
            changes = [pairs[i][arm, "on"][metric] - pairs[i][arm, "off"][metric] for i in blocks]
            ax.vlines(x, 0, changes, color=color, linewidth=2)
            ax.scatter(x, changes, marker=marker, label=label, s=33, edgecolor=color,
                       facecolor="white" if arm == "control" else color, linewidth=1.5, zorder=3)
        ax.set_title(title, loc="left", color=INK, weight="bold", fontsize=11, pad=8)
        ax.yaxis.set_major_locator(MaxNLocator(5))
        ax.yaxis.set_major_formatter(lambda y, _: f"{y:+g}" if y else "0")
        ax.spines[:].set_visible(False)
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#e2e9ed")
        ax.tick_params(length=0, colors="#354b58", labelsize=10, pad=6)
        ax.margins(y=.1)
    axes[-1].set_xticks(range(len(blocks)), [str(pair) for _, pair in blocks])
    for run in sorted({r for r, _ in blocks}):
        indices = [i for i, (r, _) in enumerate(blocks) if r == run]
        axes[-1].text((indices[0] + indices[-1]) / 2, -.29, f"Run {run}", ha="center",
                      transform=axes[-1].get_xaxis_transform(), color=INK, weight="bold", fontsize=11)
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper left", bbox_to_anchor=(.015, .935),
               ncol=2, frameon=False, labelcolor=INK, columnspacing=1.5, handletextpad=.4, fontsize=10)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.input.open(encoding="utf-8", newline="") as stream:
        plot(csv.DictReader(stream), args.output)
