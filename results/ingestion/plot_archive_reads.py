"""Plot MLflow trace read latency by storage path and span size. Requires Matplotlib."""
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
    workloads = sorted(report["workloads"], key=lambda case: case["padding_bytes"])
    if [case["padding_bytes"] for case in workloads] != [0, 65536]:
        raise ValueError("Expected one small-span workload and one with 64 KiB of extra text")

    fig, axes = plt.subplots(1, 2, figsize=(8.2, 4.25), sharey=True)
    fig.subplots_adjust(left=.09, right=.98, top=.71, bottom=.13, wspace=.15)
    fig.suptitle("MLflow trace read latency", x=.05, y=.98, ha="left", fontsize=18,
                 weight="bold", color="#172f40")
    for ax, case, title in zip(axes, workloads, ("Small spans", "64 KiB of extra text per span"), strict=True):
        latency = case["latency_ms"]
        for backend in ("postgres", "s3"):
            p50, p95 = latency[backend]["p50"], latency[backend]["p95"]
            if not (isfinite(p50) and isfinite(p95) and 0 < p50 <= p95):
                raise ValueError(f"Expected positive, ordered read latencies for {backend}")

        for stat, offset, label, color in (
            ("p50", -.18, "Median", "#355e80"),
            ("p95", .18, "95th percentile", "#a45523"),
        ):
            values = [latency[backend][stat] for backend in ("postgres", "s3")]
            bars = ax.bar([offset, 1 + offset], values, width=.32, color=color, label=label)
            ax.bar_label(bars, labels=[f"{v:.2f}" for v in values], padding=3, fontsize=9)

        ax.set_title(title, fontsize=12, weight="bold", color="#172f40")
        ax.set_xticks([0, 1], ["PostgreSQL", "S3 archive"])
        ax.set_xlim(-.55, 1.55)
        ax.margins(y=.18)
        ax.yaxis.set_major_locator(MaxNLocator(nbins=4))
        ax.grid(axis="y", color="#dce4e8", linewidth=.8)
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors="#485d6a", labelsize=10, pad=5)

    axes[0].set_ylabel("Read latency (ms)", color="#485d6a")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper left", ncol=2,
               bbox_to_anchor=(.04, .91), frameon=False)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=HERE.parent / "archive-reads/linux.json.gz")
    parser.add_argument("--output", type=Path, default=HERE / "archive-reads.png")
    args = parser.parse_args()
    opener = gzip.open if args.input.suffix == ".gz" else open
    with opener(args.input, "rt", encoding="utf-8") as stream:
        plot(json.load(stream), args.output)
