"""Plot matched CPU load trials at 680 spans/s, grouped by utility tracking."""
import argparse
import csv
from math import isfinite
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator


INK = "#172f40"
METRICS = {
    "p95_ms": "End-to-end p95 (ms)",
    "queue_growth": "Queue growth (spans)",
    "client_write_pct": "Polls with ClientWrite (%)",
}
LOADS = {
    "control": ("No added load", "#355e80", "o", -.16),
    "loaded": ("Added CPU load", "#126e60", "D", .16),
}


def plot(rows, output):
    blocks = {}
    for row in rows:
        block = blocks.setdefault(int(row["block"]), {})
        key = row["tracking"], row["load"]
        if key in block or key[0] not in ("on", "off") or key[1] not in LOADS:
            raise ValueError(f"Unexpected or duplicate trial {key}")
        data = {metric: float(row[metric]) for metric in METRICS}
        if not all(map(isfinite, data.values())) or data["p95_ms"] < 0 or not 0 <= data["client_write_pct"] <= 100:
            raise ValueError("Invalid CPU replay measurements")
        block[key] = data
    if not blocks or any(len(block) != 4 for block in blocks.values()):
        raise ValueError("Expected a control and load trial per tracking setting in every block")

    numbers = sorted(blocks)
    fig, axes = plt.subplots(2, 3, figsize=(9.5, 6.6), sharex="col", sharey=True)
    fig.subplots_adjust(left=.135, right=.97, top=.765, bottom=.08, hspace=.17, wspace=.17)
    fig.text(.03, .935, "CPU load and hybrid ingestion at 680 spans/s", color=INK, weight="bold", fontsize=15)
    for panels, setting in zip(axes, ("on", "off"), strict=True):
        for ax, (metric, title) in zip(panels, METRICS.items(), strict=True):
            for number in numbers:
                values = [blocks[number][setting, load][metric] for load in LOADS]
                ax.plot(values, [number + style[3] for style in LOADS.values()], color="#a8becd", linewidth=1.5)
            for load, (label, color, marker, offset) in LOADS.items():
                ax.scatter([blocks[i][setting, load][metric] for i in numbers], [i + offset for i in numbers],
                           s=32, marker=marker, label=label, edgecolor=color, linewidth=1.4,
                           facecolor="white" if load == "control" else color, zorder=3)
            if setting == "on":
                ax.set_title(title, loc="left", color=INK, weight="bold", fontsize=11, pad=9)
            ax.spines[:].set_visible(False)
            ax.set_axisbelow(True)
            ax.grid(axis="x", color="#dce4e8")
            ax.tick_params(length=0, colors="#354b58", labelsize=10, pad=6)
            ax.xaxis.set_major_locator(MaxNLocator(4))
            ax.xaxis.set_major_formatter("{x:,g}")
            ax.margins(x=.06)
        panels[0].set_ylabel(f"Utility tracking {setting}", color=INK, weight="bold", fontsize=11, labelpad=13)
    axes[0, 0].set_yticks(numbers, [f"Block {i}" for i in numbers])
    axes[0, 0].set_ylim(numbers[-1] + .6, numbers[0] - .6)
    fig.legend(*axes[0, 0].get_legend_handles_labels(), loc="upper left", bbox_to_anchor=(.015, .922),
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
