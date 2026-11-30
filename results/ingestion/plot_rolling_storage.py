"""Plot median tracking-table storage after each rolling retention cycle. Requires Matplotlib."""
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


def median_sizes(trials, padding):
    rounds = {False: {}, True: {}}
    for trial in trials:
        if trial["padding_bytes"] != padding:
            continue
        arm = rounds[trial["archival"]]
        cycles = trial["cycles"]
        expected_cycles = list(range(1, len(cycles) + 1))
        if not cycles or trial["round"] in arm or [c["cycle"] for c in cycles] != expected_cycles:
            raise ValueError("Expected unique rounds with consecutive retention cycles")
        arm[trial["round"]] = [trial["seed"]["tracking_bytes"],
                               *(c["after_ingest"]["tracking_bytes"] for c in cycles)]
    if not rounds[False] or rounds[False].keys() != rounds[True].keys():
        raise ValueError(f"Missing paired measurements for {padding} bytes")
    if len({len(series) for arm in rounds.values() for series in arm.values()}) != 1:
        raise ValueError("Mismatched cycle counts across paired rounds")
    return {mode: [median(values) / 2**20 for values in zip(*arm.values(), strict=True)]
            for mode, arm in rounds.items()}


def plot(report, output):
    fig, axes = plt.subplots(1, 2, figsize=(9, 4.5))
    fig.subplots_adjust(left=.09, right=.97, top=.73, bottom=.2, wspace=.33)
    fig.suptitle("Tracking-table storage across retention cycles", x=.04, y=.98,
                 ha="left", fontsize=17, weight="bold", color="#172f40")
    for ax, padding, title in zip(axes, (0, 65536), ("Small spans", "Spans with 64 KiB of extra text"),
                                  strict=True):
        sizes = median_sizes(report["trials"], padding)
        last = len(sizes[False]) - 1
        for mode, color, label, marker, style in (
            (False, "#355e80", "Archival off", "o", "-"),
            (True, "#298273", "Archival on", "D", "--"),
        ):
            series = sizes[mode]
            ax.plot(range(last + 1), series, label=label, marker=marker, linestyle=style,
                    color=color, markerfacecolor="white" if mode else color, linewidth=2, markersize=5)
            higher = series[-1] > sizes[not mode][-1] or (mode and series[-1] == sizes[False][-1])
            ax.annotate(f"{series[-1]:.2f}", (last, series[-1]), xytext=(2, 9 if higher else -13),
                        textcoords="offset points", ha="center", color=color, fontsize=9, weight="bold")
        ticks = sorted({0, last, *range(0, last + 1, max(1, (last + 5) // 6))})
        ax.set_xticks(ticks, ["0\n(seed)" if i == 0 else str(i) for i in ticks])
        ax.set_xlim(-.08 * last, last * 1.11)
        ax.set_ylim(0, max(max(values) for values in sizes.values()) * 1.16)
        ax.set_title(title, fontsize=12, weight="bold", color="#172f40")
        ax.set_ylabel("Median size (MiB)", color="#485d6a")
        ax.yaxis.set_major_locator(MaxNLocator(nbins=4))
        ax.grid(axis="y", color="#dce4e8", linewidth=.8)
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors="#485d6a", labelsize=10)
    fig.supxlabel("Retention cycle", y=.035, fontsize=11, color="#485d6a")
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper left", ncol=2,
               bbox_to_anchor=(.03, .92), frameon=False)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=HERE.parent / "rolling-storage/linux.json.gz")
    parser.add_argument("--output", type=Path, default=HERE / "rolling-storage.png")
    args = parser.parse_args()
    opener = gzip.open if args.input.suffix == ".gz" else open
    with opener(args.input, "rt", encoding="utf-8") as stream:
        plot(json.load(stream), args.output)
