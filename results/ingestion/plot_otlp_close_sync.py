"""Plot paired PostgreSQL CLOSE durations and actual overlap with system sync."""
import argparse
import csv
from math import isfinite
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import LogLocator, MaxNLocator, StrMethodFormatter


INK = "#172f40"
MARKERS = {
    "control": ("Control", "o", "#355e80"),
    "full": ("Full sync overlap", "D", "#126e60"),
    "partial": ("Partial overlap", "s", "#b7551b"),
    "missed": ("No overlap", "x", "#67737c"),
}


def plot(rows, output):
    grouped = {}
    for row in rows:
        lead, tracking = int(row["lead_ms"]), row["utility_tracking"]
        if tracking not in ("on", "off"):
            raise ValueError("Expected utility tracking on or off")
        grouped.setdefault((lead, tracking), []).append(row)
    order = sorted(grouped, key=lambda g: (g[1] == "off", g[0]))
    panels = {f"{lead} ms lead\nUtility tracking {tracking}": grouped[lead, tracking] for lead, tracking in order}
    plot_pairs(panels, output, "PostgreSQL CLOSE at 680 spans/s")


def plot_pairs(panels, output, title):
    pairs = {}
    observed = set()
    durations = []
    for label, rows in panels.items():
        for row in rows:
            key = label, int(row["pair"])
            arm, coverage = row["arm"], row["coverage"]
            ms = float(row["pg_ms"])
            pair = pairs.setdefault(key, {})
            if arm in pair or coverage not in MARKERS or (arm == "control") != (coverage == "control"):
                raise ValueError(f"Invalid arm or coverage for {key}")
            if not isfinite(ms) or ms <= 0:
                raise ValueError("Expected positive PostgreSQL active time")
            pair[arm] = ms, coverage
            durations.append(ms)
            observed.add(coverage)
    if not pairs or any(pair.keys() != {"control", "sync"} for pair in pairs.values()):
        raise ValueError("Expected matched sync and control trials")

    numbers = sorted({number for _, number in pairs})
    ratio = max(durations) / min(durations)
    log_scale = ratio > 25
    fig, axes = plt.subplots(1, len(panels), sharex=True, sharey=True, squeeze=False, figsize=(9, 5.9))
    fig.subplots_adjust(left=.09, right=.97, top=.725, bottom=.14, wspace=.17)
    fig.text(.03, .93, title, color=INK, weight="bold", fontsize=15)
    markers = {key: dict(marker=shape, color=color, markersize=6,
                         markerfacecolor="white" if key == "control" else color, markeredgewidth=1.4)
               for key, (_, shape, color) in MARKERS.items() if key in observed}
    fig.legend(handles=[Line2D([], [], linestyle="none", label=MARKERS[k][0], **style)
                        for k, style in markers.items()],
               loc="upper left", bbox_to_anchor=(.015, .91), ncol=len(markers), frameon=False,
               labelcolor=INK, columnspacing=1.6, handletextpad=.4, fontsize=10)

    for ax, group in zip(axes[0], panels, strict=True):
        for number in sorted(n for key, n in pairs if key == group):
            pair = pairs[group, number]
            control, _ = pair["control"]
            sync, coverage = pair["sync"]
            # Offset the two marks so even equal measurements remain visible.
            ax.plot([control, sync], [number - .17, number + .17], color="#a8becd", linewidth=1.5)
            ax.plot(control, number - .17, **markers["control"])
            ax.plot(sync, number + .17, **markers[coverage])
        ax.set_title(group, loc="left", color=INK, weight="bold", fontsize=10.5, pad=9)
        ax.spines[:].set_visible(False)
        ax.set_axisbelow(True)
        ax.grid(axis="x", color="#dce4e8")
        ax.tick_params(length=0, colors="#354b58", labelsize=10, pad=7)
        ax.margins(x=.06)
    first = axes[0, 0]
    first.set_yticks(numbers)
    first.set_ylim(max(numbers) + .6, min(numbers) - .6)
    first.set_ylabel("Trial pair", color=INK, labelpad=8)
    if log_scale:
        first.set_xscale("log")
        first.xaxis.set_major_locator(LogLocator(subs=(1, 3) if ratio < 200 else (1,)))
        first.minorticks_off()
    else:
        first.set_xlim(left=0)
        first.xaxis.set_major_locator(MaxNLocator(5))
    first.xaxis.set_major_formatter(StrMethodFormatter("{x:g}"))
    units = "ms, log scale" if log_scale else "ms"
    fig.supxlabel(f"PostgreSQL active time ({units})", y=.03, color=INK, fontsize=11)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.input.open(encoding="utf-8", newline="") as stream:
        plot(csv.DictReader(stream), args.output)
