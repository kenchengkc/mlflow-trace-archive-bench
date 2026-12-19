"""Compare median throughput and p95 request latency for two OTLP batch layouts."""
import argparse
import gzip
from itertools import product
import json
from math import isfinite
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.transforms import blended_transform_factory


MODES = {"grouped": "1 trace", "mixed": "4 traces"}
READERS = {"stock": ("Stock MLflow", "#355e80"), "projected": ("Usage and cost summaries", "#298273")}
METRICS = {"spans_per_second": "Spans per second", "p95_ms": "p95 request time (ms)"}
INK = "#172f40"


def plot(report, output):
    cases = {(c["steps"], c["mode"], c["reader"]): c for c in report["cases"]}
    steps = sorted({n for n, _, _ in cases})
    if not steps or len(cases) != len(report["cases"]) or set(cases) != set(product(steps, MODES, READERS)):
        raise ValueError("Expected both readers and both batch layouts at each trace length")
    if any(not isfinite(c[key]) or c[key] <= 0 for c in cases.values() for key in METRICS):
        raise ValueError("Expected positive finite throughput and request times")

    groups = list(product(steps, MODES))
    height = 1.5 + .68 * len(groups)
    fig, axes = plt.subplots(1, 2, figsize=(8.5, height), sharey=True)
    fig.subplots_adjust(left=.27, right=.97, top=1 - 1.28 / height, bottom=.13 / height, wspace=.16)
    fig.suptitle("Mixing traces in eight-span OTLP requests", x=.035, ha="left",
                 fontsize=16, weight="bold", color=INK)
    for ax, key in zip(axes, METRICS, strict=True):
        for i, (reader, (label, color)) in enumerate(READERS.items()):
            values = [cases[n, mode, reader][key] for n, mode in groups]
            positions = [y + (i - .5) * .34 for y in range(len(groups))]
            bars = ax.barh(positions, values, height=.26, color=color, label=label)
            labels = [f"{v:,.1f}" if v >= 1 else f"{v:.2g}" for v in values]
            ax.bar_label(bars, labels=labels, padding=4, fontsize=10, color=INK)
        ax.set_axis_off()
        ax.set_ylim(len(groups) - .5, -.5)
        ax.margins(x=.36)

    table = blended_transform_factory(fig.transFigure, axes[0].transData)
    headers = [(.035, "Steps"), (.135, "Batch")]
    headers.extend((ax.get_position().x0, title) for ax, title in zip(axes, METRICS.values(), strict=True))
    for x, title in headers:
        fig.text(x, 1 - 1.17 / height, title, fontsize=11.5, weight="bold", color=INK)
    for y, (_, mode) in enumerate(groups):
        axes[0].text(.135, y, MODES[mode], transform=table, va="center", fontsize=10, color="#354b58")
    for i, n in enumerate(steps):
        axes[0].text(.035, 2 * i + .5, str(n), transform=table, va="center", weight="bold", color=INK)
        if i:
            axes[0].plot([.035, .97], [2 * i - .5] * 2, transform=table,
                         clip_on=False, lw=.8, color="#dce4e8")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper left", ncol=2,
               bbox_to_anchor=(.02, 1 - .44 / height), frameon=False, columnspacing=1.6)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    opener = gzip.open if args.input.suffix == ".gz" else open
    with opener(args.input, "rt", encoding="utf-8") as source:
        plot(json.load(source), args.output)
