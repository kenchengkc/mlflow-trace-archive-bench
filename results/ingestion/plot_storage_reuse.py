"""Plot the storage recorded for paired MLflow archival trials. Requires Matplotlib."""

import argparse
import gzip
import json
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator


HERE = Path(__file__).resolve().parent


def paired_sizes(trials, padding):
    by_mode = {False: {}, True: {}}
    for trial in trials:
        if trial["padding_bytes"] != padding:
            continue
        rounds = by_mode[trial["archival"]]
        if trial["round"] in rounds:
            raise ValueError("Duplicate trial for one workload, archival mode, and round")
        phases = trial["phases"]
        final_bytes = phases["second_batch"]["tracking_bytes"]
        growth_bytes = final_bytes - phases["after_vacuum"]["tracking_bytes"]
        rounds[trial["round"]] = (growth_bytes, final_bytes)
    if not by_mode[False] or by_mode[False].keys() != by_mode[True].keys():
        raise ValueError(f"Expected matched archival-on and archival-off rounds for {padding} bytes")
    return {
        mode: [median(metric) for metric in zip(*rounds.values())]
        for mode, rounds in by_mode.items()
    }


def plot(report, output):
    fig, axes = plt.subplots(1, 2, figsize=(8.8, 4.4), facecolor="white")
    fig.subplots_adjust(left=.10, right=.98, top=.71, bottom=.17, wspace=.34)
    fig.suptitle("PostgreSQL storage in MLflow tables", x=.05, y=.98, ha="left",
                 fontsize=18, weight="bold", color="#172f40")
    for ax, padding, title in zip(axes, (0, 65536), ("Small spans", "64 KiB spans"), strict=True):
        sizes = paired_sizes(report["trials"], padding)
        # Use a separate, labelled scale so that changes on the smaller workload are visible.
        peak = max(abs(value) for metrics in sizes.values() for value in metrics)
        unit, divisor = ("KiB", 1024) if peak < 1024**2 else ("MiB", 1024**2)
        for mode, offset, label, color in (
            (False, -.19, "Archival off", "#355e80"),
            (True, .19, "Archival on", "#298273"),
        ):
            values = [value / divisor for value in sizes[mode]]
            bars = ax.bar([offset, 1 + offset], values, width=.33, label=label, color=color)
            labels = [f"{value:,.2f}".rstrip("0").rstrip(".") for value in values]
            ax.bar_label(bars, labels=labels, fontsize=9, color="#253d4d", padding=4)
        ax.set_title(title, fontsize=13, weight="bold", color="#172f40")
        ax.set_ylabel(f"Median size ({unit})", color="#485d6a")
        ax.set_xticks([0, 1], ["Second-batch\ngrowth", "Final\nfootprint"])
        ax.set_xlim(-.57, 1.57)
        ax.margins(y=.18)
        ax.yaxis.set_major_locator(MaxNLocator(nbins=4))
        ax.grid(axis="y", color="#dce4e8", linewidth=.8)
        ax.axhline(0, color="#899aa4", linewidth=.8)
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors="#485d6a", labelsize=10, pad=5)

    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper left", ncol=2,
               bbox_to_anchor=(.04, .91), frameon=False)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=HERE.parent / "storage-reuse.json.gz")
    parser.add_argument("--output", type=Path, default=HERE / "storage-reuse.png")
    args = parser.parse_args()
    opener = gzip.open if args.input.suffix == ".gz" else open
    with opener(args.input, "rt", encoding="utf-8") as stream:
        plot(json.load(stream), args.output)
