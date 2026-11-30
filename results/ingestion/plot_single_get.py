"""Plot median archive read latency at each added S3 request delay. Requires Matplotlib."""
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
    workloads = sorted(report["workloads"], key=lambda item: item["padding_bytes"])
    if [w["padding_bytes"] for w in workloads] != [0, 65536]:
        raise ValueError("Expected small spans and spans with 64 KiB of extra text")
    cases = [sorted(w["cases"], key=lambda c: c["delay_ms"]) for w in workloads]
    delays = [c["delay_ms"] for c in cases[0]]
    if (not delays or len(delays) != len(set(delays)) or any(not isfinite(d) or d < 0 for d in delays)
            or delays != [c["delay_ms"] for c in cases[1]]):
        raise ValueError("Expected matching, nonnegative request delays for both span sizes")

    fig, axes = plt.subplots(1, 2, sharey=True, figsize=(8.6, 4.3))
    fig.subplots_adjust(left=.09, right=.97, top=.72, bottom=.18, wspace=.15)
    fig.suptitle("S3 archive read latency", x=.05, y=.98, ha="left", fontsize=18,
                 weight="bold", color="#172f40")
    for ax, group, title in zip(axes, cases, ("Small spans", "64 KiB of extra text per span"), strict=True):
        for name, label, color, style, marker in (
            ("stock", "Stock MLflow", "#355e80", "-", "o"),
            ("single_get", "Single GET", "#a45523", "--", "s"),
        ):
            values = [case["latency_ms"][name]["p50"] for case in group]
            if any(not isfinite(v) or v <= 0 for v in values):
                raise ValueError(f"Expected positive median latencies for {name}")
            ax.plot(delays, values, color=color, linestyle=style, marker=marker,
                    linewidth=2, markersize=5, label=label)
        ax.set_title(title, fontsize=12, weight="bold", color="#172f40")
        ax.set_xticks(delays)
        ax.margins(x=.08, y=.12)
        ax.yaxis.set_major_locator(MaxNLocator(nbins=5))
        ax.grid(axis="y", color="#dce4e8", linewidth=.8)
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors="#485d6a", labelsize=10, pad=5)

    axes[0].set_ylim(bottom=0)
    axes[0].set_ylabel("Median read latency (ms)", color="#485d6a")
    fig.supxlabel("Added delay per S3 request (ms)", y=.04, fontsize=11, color="#485d6a")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper left", ncol=2,
               bbox_to_anchor=(.04, .91), frameon=False)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=HERE.parent / "single-get/linux.json.gz")
    parser.add_argument("--output", type=Path, default=HERE / "single-get.png")
    args = parser.parse_args()
    opener = gzip.open if args.input.suffix == ".gz" else open
    with opener(args.input, "rt", encoding="utf-8") as stream:
        plot(json.load(stream), args.output)
