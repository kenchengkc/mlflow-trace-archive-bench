"""Plot complete archive-read latency with 20 ms added per S3 request."""
import argparse
import gzip
import json
from math import isfinite
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator


HERE = Path(__file__).resolve().parent
READERS = {"when_supported": "Default MLflow", "when_required": "SDK GET-first",
           "managed_fallback": "GET + fallback"}


def plot(report, output):
    workloads = sorted(report["workloads"], key=lambda work: work["object_bytes"])
    if [work["object_bytes"] for work in workloads] != [64 * 1024, 12 * 1024**2]:
        raise ValueError("Expected 64 KiB and 12 MiB archives")

    fig, axes = plt.subplots(1, 2, sharex=True, sharey=True, figsize=(8.6, 4.3))
    fig.subplots_adjust(left=.16, right=.98, top=.72, bottom=.18, wspace=.15)
    fig.suptitle("Archive reads with 20 ms added per S3 request", x=.05, y=.98,
                 ha="left", fontsize=18, weight="bold", color="#172f40")
    for ax, work, title in zip(axes, workloads, ("64 KiB archive", "12 MiB archive"), strict=True):
        for case, offset, label, color in (("clean", .18, "Clean download", "#355e80"),
                                          ("interrupted", -.18, "One interruption", "#a45523")):
            condition, = (c for c in work["conditions"] if c["delay_ms"] == 20 and c["case"] == case)
            values = [condition["cases"][reader]["full_read_latency_ms"]["p50"] for reader in READERS]
            if any(not isfinite(value) or value <= 0 for value in values):
                raise ValueError(f"Expected positive median latencies for {case} reads")
            bars = ax.barh([2 - i + offset for i in range(len(READERS))], values, height=.31,
                           color=color, label=label)
            ax.bar_label(bars, fmt="%.1f", padding=3, color="#253d4d", fontsize=9)
        ax.set_title(title, fontsize=12, weight="bold", color="#172f40")
        ax.set_yticks([2, 1, 0], list(READERS.values()))
        ax.margins(x=.21, y=.10)
        ax.xaxis.set_major_locator(MaxNLocator(nbins=4))
        ax.grid(axis="x", color="#dce4e8", linewidth=.8)
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors="#485d6a", labelsize=10, pad=5)

    fig.supxlabel("Median time to a complete span (ms)", y=.04, fontsize=11, color="#485d6a")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper left", ncol=2,
               bbox_to_anchor=(.04, .91), frameon=False)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=HERE.parent / "sdk-reads/linux.json.gz")
    parser.add_argument("--output", type=Path, default=HERE / "sdk-reads.png")
    args = parser.parse_args()
    opener = gzip.open if args.input.suffix == ".gz" else open
    with opener(args.input, "rt", encoding="utf-8") as stream:
        plot(json.load(stream), args.output)
