"""Plot time to a verified full span on either side of the S3 multipart threshold."""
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


def plot(report, output):
    workloads = sorted(report["workloads"], key=lambda work: work["object_bytes"])
    sizes = [work["object_bytes"] for work in workloads]
    threshold = report["multipart_threshold"]
    if len(sizes) != 3 or sizes[:2] != [threshold - 1, threshold + 1] or sizes[2] <= sizes[1]:
        raise ValueError("Expected archives one byte below and above the threshold and a larger archive")
    threshold_label = f"{threshold / 2**20:g} MiB"
    size_labels = [f"{threshold_label} − 1 B", f"{threshold_label} + 1 B", f"{sizes[2] / 2**20:g} MiB"]
    positions = range(len(workloads))

    fig, axes = plt.subplots(1, 2, sharey=True, figsize=(8.6, 4.5))
    fig.subplots_adjust(left=.10, right=.98, top=.73, bottom=.15, wspace=.13)
    fig.suptitle("Time to read the full archived span", x=.05, y=.98, ha="left",
                 fontsize=18, weight="bold", color="#172f40")
    for ax, (case, title) in zip(axes, (("clean", "Clean download"),
                                        ("interrupted", "One midstream interruption")), strict=True):
        for reader, offset, label, color in (
            ("stock", -.18, "Stock MLflow", "#355e80"),
            ("single_get", .18, "Single GET (caller retries after interruption)", "#a45523"),
        ):
            medians = [work["cases"][case][reader]["full_read_latency_ms"]["p50"] for work in workloads]
            if any(not isfinite(value) or value <= 0 for value in medians):
                raise ValueError(f"Expected positive median latency for {reader} in {case}")
            bars = ax.bar([i + offset for i in positions], medians, width=.32, color=color, label=label)
            ax.bar_label(bars, fmt="%.1f", fontsize=9, padding=3, color="#253d4d")

        ax.set_title(title, fontsize=12, weight="bold", color="#172f40")
        ax.set_xticks(positions, size_labels)
        ax.set_xlim(-.5, len(workloads) - .5)
        ax.margins(y=.18)
        ax.yaxis.set_major_locator(MaxNLocator(nbins=5))
        ax.grid(axis="y", color="#dce4e8", linewidth=.8)
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors="#485d6a", labelsize=10, pad=5)

    axes[0].set_ylabel("Median full-read latency (ms)", color="#485d6a")
    fig.supxlabel("Archived object size", fontsize=11, y=.025, color="#485d6a")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper left", ncol=2,
               bbox_to_anchor=(.04, .91), frameon=False)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=HERE.parent / "multipart-reads/linux.json.gz")
    parser.add_argument("--output", type=Path, default=HERE / "multipart-reads.png")
    args = parser.parse_args()
    opener = gzip.open if args.input.suffix == ".gz" else open
    with opener(args.input, "rt", encoding="utf-8") as stream:
        plot(json.load(stream), args.output)
