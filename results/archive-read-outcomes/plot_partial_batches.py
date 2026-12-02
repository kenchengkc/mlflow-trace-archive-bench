"""Plot observed S3 downloads with whole-batch and per-trace retries."""
import argparse
import gzip
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator


HERE = Path(__file__).resolve().parent
CASES = {
    "clean": "Healthy batch",
    "persistent_last": "One stays malformed",
    "repair_last": "One repaired",
    "two_bad_repair_middle": "Two malformed, one repaired",
}


def plot(report, output):
    fig, ax = plt.subplots(figsize=(8.2, 4.0))
    fig.subplots_adjust(left=.29, right=.94, top=.77, bottom=.17)
    fig.suptitle(f"S3 downloads for a {report['traces']}-trace search", x=.04, ha="left",
                 fontsize=16, weight="bold", color="#172f40")
    for offset, reader, label, color in (
        (-.17, "stock", "Stock MLflow", "#355e80"),
        (.17, "partial", "Retry failed IDs", "#a45523"),
    ):
        counts = []
        for state in CASES:
            observed = {c["s3_gets"] for c in report["cases"]
                        if c["state"] == state and c["reader"] == reader and c["max_retries"] == 7}
            if len(observed) != 1:
                raise ValueError(f"Expected a consistent S3 count for {state}, {reader}: {observed}")
            counts.append(observed.pop())
        bars = ax.barh([i + offset for i in range(len(counts))], counts, height=.29, label=label, color=color)
        ax.bar_label(bars, padding=4, color=color, fontsize=10)
    handles, labels = ax.get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper left", bbox_to_anchor=(.035, .91), ncol=2, frameon=False)
    ax.set_yticks(range(len(CASES)), CASES.values())
    ax.invert_yaxis()
    ax.set_xlabel("S3 GET requests")
    ax.set_xlim(left=0)
    ax.margins(x=.11)
    ax.xaxis.set_major_locator(MaxNLocator(integer=True, nbins=5))
    ax.grid(axis="x", color="#dce4e8")
    ax.set_axisbelow(True)
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0, labelcolor="#354b58", pad=5)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=HERE / "partial-batch-linux.json.gz")
    parser.add_argument("--output", type=Path, default=HERE / "partial-batch.png")
    args = parser.parse_args()
    opener = gzip.open if args.input.suffix == ".gz" else open
    with opener(args.input, "rt", encoding="utf-8") as source:
        plot(json.load(source), args.output)
