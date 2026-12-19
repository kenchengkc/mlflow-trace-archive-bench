"""Plot sampled PostgreSQL waits and Python collections across paired OTLP replays."""
import argparse
import gzip
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator, PercentFormatter
from matplotlib.transforms import blended_transform_factory

from results.ingestion.compare_otlp_waits import event_counts


INK = "#172f40"
EVENTS = {
    "extend": ("Extension waits", "#355e80", "white"),
    "ClientWrite": ("ClientWrite", "#298273", "white"),
    "ClientRead": ("ClientRead", "#e4ac4c", INK),
    "other": ("Other waits", "#795c90", "white"),
    "none": ("No wait event", "#dce4e8", INK),
}


def read_run(path, *, packed):
    with gzip.open(path, "rt", encoding="utf-8") as source:
        report = json.load(source)
    if report.get("packed_history", False) != packed:
        raise ValueError(f"Unexpected history storage in {path}")
    order, durations = [], []
    for i, trial in enumerate(report["trials"], 1):
        order.append((trial["round"], trial["rate"], trial["mode"]))
        for start, end, generation in trial["gc"]:
            if generation == 2:
                if end < start:
                    raise ValueError(f"Negative collection duration in {path}")
                durations.append((i, (end - start) / 1e6))
    return order, durations, None if packed else event_counts(report)


def plot(path, packed_path, output):
    order, original, counts = read_run(path, packed=False)
    other_order, packed, _ = read_run(packed_path, packed=True)
    if not order or order != other_order:
        raise ValueError("Expected both runs to replay the same trials in the same order")
    groups = {"span_upsert": "Span upsert", "named_cursor": "Cursor fetch"}
    rows = [counts[key, speed] for key in groups for speed in ("reference", "slow")]
    if any(not row.total() or row.keys() - EVENTS.keys() for row in rows):
        raise ValueError("Expected sampled calls with known wait categories in every group")

    fig = plt.figure(figsize=(8.5, 7))
    fig.text(.03, .95, "PostgreSQL waits in the first sweep", fontsize=15, weight="bold", color=INK)
    bars = fig.add_axes((.29, .59, .59, .26))
    y = (0, 1, 2.4, 3.4)
    left = [0] * len(rows)
    for key, (label, color, text) in EVENTS.items():
        widths = [100 * row[key] / row.total() for row in rows]
        segments = bars.barh(y, widths, left=left, height=.7, label=label, color=color)
        bars.bar_label(segments, labels=[f"{w:.1f}%" if w >= 12 else "" for w in widths],
                       label_type="center", fontsize=9, weight="bold", color=text)
        left = [x + w for x, w in zip(left, widths, strict=True)]
    bars.set(xlim=(0, 100), ylim=(4, -.6))
    bars.set_yticks(y, ["10–<20 ms", "≥50 ms"] * 2)
    bars.xaxis.set_major_formatter(PercentFormatter(decimals=0))
    table = blended_transform_factory(fig.transFigure, bars.transData)
    for name, center in zip(groups.values(), (.5, 2.9), strict=True):
        bars.text(.03, center, name, transform=table, va="center", weight="bold", color=INK)
    for index, row in zip(y, rows, strict=True):
        bars.text(102, index, f"n = {row.total():,}", va="center", fontsize=9, color=INK)
    fig.legend(*bars.get_legend_handles_labels(), loc="upper left", bbox_to_anchor=(.015, .935),
               ncol=5, columnspacing=1.4, frameon=False, labelcolor=INK, fontsize=9.5)

    fig.text(.03, .46, "Python generation 2 collections", fontsize=15, weight="bold", color=INK)
    gc = fig.add_axes((.115, .09, .85, .325))
    for data, name, marker, color in ((original, "Original", "o", "#355e80"), (packed, "Packed", "D", "#b65c24")):
        gc.scatter([i for i, _ in data], [ms for _, ms in data], marker=marker, label=name,
                   color=color, s=37, linewidths=.7, edgecolors="white", alpha=.9)
    gc.set_xticks(sorted({1, *range(4, len(order), 4), len(order)}))
    gc.set_xlim(.5, len(order) + .5)
    gc.set_ylim(bottom=0)
    gc.yaxis.set_major_locator(MaxNLocator(5))
    gc.set_ylabel("Duration (ms)", color=INK, weight="bold", labelpad=8)
    gc.set_xlabel("Trial number", color=INK, labelpad=6)
    gc.set_axisbelow(True)
    gc.grid(axis="y", color="#e2e9ed")
    fig.legend(*gc.get_legend_handles_labels(), loc="lower right", bbox_to_anchor=(.98, .432),
               ncol=2, frameon=False, columnspacing=1.3, labelcolor=INK)
    for ax in (bars, gc):
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors="#354b58", labelsize=9.5)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--packed", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    plot(args.input, args.packed, args.output)
