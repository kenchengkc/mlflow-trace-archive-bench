"""Compare delivery of healthy traces with retry exhaustion when trace 10 stays malformed."""
import argparse
import gzip
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import FuncFormatter


READERS = {"stock": "Stock MLflow", "client": "Delayed splits",
           "immediate": "Immediate splits", "partial": "Server prototype"}


def plot(report, output):
    cases = [c for c in report["cases"] if c["state"] == "persistent_10"]
    rows = {c["reader"]: c for c in cases}
    if not report["stock_delay"] or len(cases) != len(READERS) or rows.keys() != READERS.keys():
        raise ValueError("Expected one persistent_10 trial per reader with --stock-delay --immediate")

    fig, ax = plt.subplots(figsize=(7.2, 4))
    fig.subplots_adjust(left=.24, right=.96, top=.76, bottom=.17)
    fig.suptitle("When trace 10 stays malformed", x=.04, ha="left",
                 fontsize=16, weight="bold", color="#172f40")
    ax.set_xscale("log")
    ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x:g}"))
    ax.minorticks_off()
    ax.set_xlabel("Seconds since search started (log scale)", labelpad=7)
    ax.set_yticks(range(len(READERS)), READERS.values())
    ax.set_ylim(len(READERS) - .5, -.8)
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0, labelcolor="#354b58", pad=6, labelsize=11)
    ax.grid(axis="x", color="#dce4e8")

    background = {"facecolor": "white", "edgecolor": "none", "pad": 1}
    for y, reader in enumerate(READERS):
        ready = rows[reader]["all_intact_ns"]
        end = rows[reader]["elapsed_ns"]
        if reader == "stock":
            if ready is not None or rows[reader]["returned_ids"]:
                raise ValueError("Expected stock MLflow to return no traces")
            ax.text(.03, y, "No traces returned", transform=ax.get_yaxis_transform(),
                    va="center", color="#354b58", bbox=background)
        else:
            if ready is None or not 0 < ready < end:
                raise ValueError(f"Invalid delivery and exhaustion times for {reader}")
            ax.plot([ready / 1e9, end / 1e9], [y, y], color="#b9c8d4", lw=2)
            delivered, = ax.plot(ready / 1e9, y, "o", color="#355e80", ms=8)
        exhausted, = ax.plot(end / 1e9, y, "s", color="#a45523", ms=7)
        for ns in (ready, end):
            if ns is not None:
                label = f"{ns / 1e6:.1f} ms" if ns < 1e9 else f"{ns / 1e9:.1f} s"
                ax.annotate(label, (ns / 1e9, y), xytext=(0, 9), textcoords="offset points",
                            ha="center", color="#172f40", bbox=background)

    ax.margins(x=.11)
    fig.legend([delivered, exhausted], ["All 10 healthy traces available", "Retries exhausted"],
               loc="upper left", bbox_to_anchor=(.015, .89), ncol=2, frameon=False, fontsize=11)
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
