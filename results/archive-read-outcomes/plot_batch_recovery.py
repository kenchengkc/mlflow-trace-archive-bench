"""Plot observed tracking requests and S3 GETs for batch recovery."""
import argparse
import gzip
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator


HERE = Path(__file__).resolve().parent


def plot(report, output):
    cases = report["cases"]
    if [case["position"] for case in cases] != ["clean", "first", "middle", "last"]:
        raise ValueError("Expected a clean batch and one malformed trace placed first, middle or last")

    fig, axes = plt.subplots(1, 2, sharey=True, figsize=(8.6, 4.4))
    fig.subplots_adjust(left=.08, right=.98, top=.74, bottom=.20, wspace=.12)
    fig.suptitle(f"Requests per {report['traces']}-trace batch", x=.04, y=.98, ha="left",
                 fontsize=18, weight="bold", color="#172f40")

    for ax, (key, title) in zip(axes, (("tracking_requests", "Tracking API requests"),
                                      ("s3_gets", "S3 object GETs")), strict=True):
        for strategy, offset, label, color in (("individual", -.19, "Individual retries", "#355e80"),
                                               ("bisect", .19, "Split failed batches", "#a45523")):
            counts = [case["summary"][strategy][key] for case in cases]
            if any(type(n) is not int or n <= 0 for n in counts):
                raise ValueError(f"Expected positive integer counts for {strategy} {key}")
            bars = ax.bar([i + offset for i in range(len(cases))], counts, width=.34,
                          label=label, color=color)
            ax.bar_label(bars, fmt="%d", padding=2, fontsize=9, color="#253d4d")

        ax.set_title(title, fontsize=12, weight="bold", color="#172f40")
        ax.set_xticks(range(len(cases)), ["None", "First", "Middle", "Last"])
        ax.yaxis.set_major_locator(MaxNLocator(nbins=5, integer=True))
        ax.margins(y=.15)
        ax.grid(axis="y", color="#dce4e8", linewidth=.8)
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors="#485d6a", labelsize=10, pad=5)

    fig.supxlabel("Position of malformed trace", y=.05, fontsize=11, color="#485d6a")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper left", ncol=2,
               bbox_to_anchor=(.035, .91), frameon=False)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=HERE / "batch-recovery-linux.json.gz")
    parser.add_argument("--output", type=Path, default=HERE / "batch-recovery.png")
    args = parser.parse_args()
    opener = gzip.open if args.input.suffix == ".gz" else open
    with opener(args.input, "rt", encoding="utf-8") as stream:
        plot(json.load(stream), args.output)
