"""Plot first and repeated S3 downloads on either side of the SDK batch boundary."""
import argparse
import gzip
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator


HERE = Path(__file__).resolve().parent
READERS = {"stock": "Stock MLflow", "client": "Client-only recovery", "partial": "Server prototype"}


def downloads(cases, position, reader):
    observed = {
        (c["s3_gets"], c["repeated_gets"], c["repeated_healthy_gets"])
        for c in cases if c["state"] == f"persistent_{position}" and c["reader"] == reader
    }
    if len(observed) != 1:
        raise ValueError(f"Expected consistent downloads at position {position} for {reader}: {observed}")
    total, repeated, healthy = observed.pop()
    if not 0 <= healthy <= repeated < total:
        raise ValueError(f"Invalid repeat counts at position {position} for {reader}")
    return total - repeated, repeated - healthy, healthy


def plot(report, output):
    segments = (
        ("First reads", "#355e80", "white"),
        ("Repeats on malformed trace", "#b9c8d4", "#172f40"),
        ("Repeats on healthy traces", "#a45523", "white"),
    )
    fig, axes = plt.subplots(2, 1, sharex=True, figsize=(8.2, 4.8))
    fig.subplots_adjust(left=.24, right=.96, top=.74, bottom=.13, hspace=.40)
    fig.suptitle("S3 downloads for an 11-trace search", x=.04, ha="left",
                 fontsize=16, weight="bold", color="#172f40")

    for ax, position in zip(axes, (10, 11), strict=True):
        for y, reader in enumerate(READERS):
            left = 0
            counts = downloads(report["cases"], position, reader)
            for n, (label, fill, ink) in zip(counts, segments, strict=True):
                ax.barh(y, n, left=left, height=.68, color=fill, label=label if y == 0 else None)
                if n:
                    ax.text(left + n / 2, y, str(n), va="center", ha="center", color=ink)
                left += n
            ax.annotate(f"{left} total", (left, y), xytext=(5, 0), textcoords="offset points",
                        va="center", weight="bold", color="#172f40")
        ax.set_title(f"Trace {position} stays malformed", loc="left", weight="bold", color="#172f40")
        ax.set_yticks(range(len(READERS)), READERS.values())
        ax.invert_yaxis()
        ax.grid(axis="x", color="#dce4e8")
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, labelcolor="#354b58", pad=5)

    axes[0].margins(x=.17)
    axes[-1].xaxis.set_major_locator(MaxNLocator(integer=True, nbins=5))
    axes[-1].set_xlabel("S3 GET requests")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper left", ncol=3,
               bbox_to_anchor=(.025, .91), columnspacing=1.3, frameon=False)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=HERE / "batch-boundary-linux.json.gz")
    parser.add_argument("--output", type=Path, default=HERE / "batch-boundary.png")
    args = parser.parse_args()
    opener = gzip.open if args.input.suffix == ".gz" else open
    with opener(args.input, "rt", encoding="utf-8") as source:
        plot(json.load(source), args.output)
