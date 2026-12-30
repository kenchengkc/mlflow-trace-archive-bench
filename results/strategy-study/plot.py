"""Rebuild the light and dark README charts from the published reports. Requires Matplotlib."""
import gzip
import json
from dataclasses import dataclass
from itertools import accumulate
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.colors import to_rgb
from matplotlib.patches import Rectangle
from matplotlib.ticker import NullLocator
from matplotlib.transforms import blended_transform_factory
import numpy as np


HERE = Path(__file__).resolve().parent
DEPTHS = (0, 50, 95, 99, 100)
ALL = tuple(range(1, 9))
STRATEGIES = {"global": "Global (MLflow)", "per_experiment": "Per experiment", "bounded_probe": "Bounded probe"}


@dataclass(frozen=True)
class Theme:
    background: str
    ink: str
    muted: str
    grid: str
    reference: str
    fresh: str
    late: str
    faster: str
    slower: str
    read: str
    returned: str
    waiting: str
    unread: str
    fastest: str


LIGHT = Theme(background="#ffffff", ink="#172f40", muted="#485d6a", grid="#dce4e8", reference="#657983",
              fresh="#305e82", late="#784d88", faster="#086f65", slower="#a0441f",
              read="#9db8df", returned="#c93f0a", waiting="#8391a8", unread="#e9edf3", fastest="#145e65")
DARK = Theme(background="#0d1117", ink="#edf3f7", muted="#b2c0cb", grid="#35424d", reference="#8295a1",
             fresh="#8dc9f5", late="#dda8ee", faster="#6cdbca", slower="#ffb58c",
             read="#41639a", returned="#ff9a5c", waiting="#929eb2", unread="#262c38", fastest="#88d8c9")


def load_report(name):
    with gzip.open(HERE / name, "rt", encoding="utf-8") as source:
        return json.load(source)


def total_ms(measurement):
    pairs = zip(measurement["planning_samples_ms"], measurement["samples_ms"], strict=True)
    return [planning + execution for planning, execution in pairs]


def figure(height, title, theme):
    fig = plt.figure(figsize=(9.4, height), facecolor=theme.background)
    fig.text(.035, 1 - .22 / height, title, va="top", fontsize=20, weight="bold", color=theme.ink)
    return fig


def log_axis(ax, ticks, labels, theme):
    ax.set_facecolor(theme.background)
    ax.set_xscale("log")
    ax.set_xticks(ticks, labels)
    ax.xaxis.set_minor_locator(NullLocator())
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0, colors=theme.muted, labelsize=10, pad=7)
    ax.set_axisbelow(True)
    ax.grid(axis="x", color=theme.grid, linewidth=.8)


def queue_map(queue, theme, columns=520, cell=2):
    """Color one cell per matching header, wrapping from the oldest at top left."""
    headers, read = queue["matching_headers"], queue["kth_eligible_header_position"]
    rows = -(-headers // columns)
    pixels = np.full((rows * columns, 3), to_rgb(theme.background))
    pixels[:headers] = to_rgb(theme.unread)
    pixels[:read] = to_rgb(theme.read)
    eligible = np.array(list(accumulate(queue["position_gaps"]))) - 1
    pixels[eligible] = to_rgb(theme.waiting)
    grid = pixels.reshape(rows, columns, 3)
    for at in eligible[:queue["returned"]]:
        row, column = divmod(at, columns)
        grid[row:row + 2, column:column + 2] = to_rgb(theme.returned)  # Larger marks keep 100 traces visible.
    return grid.repeat(cell, axis=0).repeat(cell, axis=1)


def queue_chart(study, positions, theme, suffix):
    height, dpi = 6.2, 180
    fig = figure(height, "Two queues, 95% archived. Which query wins?", theme)
    fig.set_dpi(dpi)
    times = [{key: median(total_ms(case["strategies"][key])) for key in STRATEGIES} for case in study["cases"]]
    longest = max(max(lane.values()) for lane in times)
    left, right = .035, .965
    for lane, (queue, title) in enumerate(zip(positions["queues"],
                                              ["Oldest archived first", "Archived at scattered times"], strict=True)):
        image = queue_map(queue, theme)
        map_right = left + image.shape[1] / (fig.get_figwidth() * dpi)
        top = height - 1.12 - 2.5 * lane
        fig.text(left, (top + .12) / height, title, fontsize=12.5, weight="bold", color=theme.ink)
        fig.text(map_right, (top + .12) / height,
                 f"Global scan reads {queue['kth_eligible_header_position']:,} headers",
                 fontsize=11, ha="right", color=theme.muted)
        fig.figimage(image, round(left * fig.get_figwidth() * dpi), round(top * dpi) - image.shape[0])
        start = map_right + .035
        for i, (key, value) in enumerate(times[lane].items()):
            best = value == min(times[lane].values())
            y = (top - .42 - .56 * i) / height
            style = dict(fontsize=11.5, color=theme.fastest if best else theme.ink, weight="bold" if best else "normal")
            fig.text(start, y, "Global scan" if key == "global" else STRATEGIES[key], **style)
            fig.text(right, y, f"{value:,.2f} ms", ha="right", **style)
            fig.add_artist(Rectangle((start, y - .025), (right - start) * value / longest, .01,
                                     color=theme.fastest if best else theme.waiting, linewidth=0))
    x = left
    for color, label, width in [(theme.read, "Read by the global scan", .225), (theme.returned, "Returned", .115),
                                (theme.waiting, "Eligible, not reached", .2), (theme.unread, "Not read", .1)]:
        fig.add_artist(Rectangle((x, .045), .011, .018, color=color, linewidth=0))
        fig.text(x + .018, .046, label, fontsize=10.5, color=theme.muted)
        x += width
    fig.savefig(HERE / f"queue-maps{suffix}.png", dpi=dpi)
    plt.close(fig)


def latency_chart(start, late, theme, suffix):
    fig = figure(4.35, "Time to select the next 100 traces", theme)
    ax = fig.add_axes([.25, .16, .37, .63])
    log_axis(ax, [1, 10, 100, 1000], ["1", "10", "100", "1,000"], theme)
    ax.set(xlim=(.75, 2600), ylim=(7.05, -.95), yticks=[])
    ax.set_xlabel("Planning + execution time (ms, log scale)", fontsize=11, color=theme.muted, labelpad=7)
    # Align the text columns to the plotted rows while keeping the log scale independent.
    row_coordinates = blended_transform_factory(fig.transFigure, ax.transData)
    for x, title in [(.757, "Median (ms)"), (.965, "Six-run range (ms)")]:
        fig.text(x, .82, title, fontsize=11, weight="bold", ha="right", color=theme.muted)

    for offset, report, color, marker in [(0, start, theme.fresh, "o"), (4, late, theme.late, "D")]:
        case = report["cases"][0]
        fig.text(.035, offset - .65, f"{case['archived_pct']}% archived", transform=row_coordinates,
                 color=color, fontsize=12.5, weight="bold", va="center")
        for i, (key, label) in enumerate(STRATEGIES.items()):
            samples = total_ms(case["strategies"][key])
            middle, low, high = median(samples), min(samples), max(samples)
            y = offset + i + .33
            ax.errorbar(middle, y, xerr=[[middle - low], [high - middle]],
                        fmt=marker, ms=5.4, capsize=3.6, elinewidth=1.7, capthick=1.3,
                        color=color, markerfacecolor=theme.background, markeredgewidth=1.5, zorder=3)
            for x, text, align, weight in [
                (.035, label, "left", "normal"), (.757, f"{middle:,.2f}", "right", "bold"),
                (.965, f"{low:,.2f}–{high:,.2f}", "right", "normal")
            ]:
                fig.text(x, y, text, transform=row_coordinates, ha=align, va="center",
                         fontsize=11.5, weight=weight, color=theme.ink)

    fig.savefig(HERE / f"query-latency{suffix}.png", dpi=180)
    plt.close(fig)


def scope_chart(report, theme, suffix):
    fig = figure(3.95, "Bounded probe time by experiment scope", theme)
    cases = {(tuple(c["experiment_ids"]), c["archived_pct"]): c for c in report["cases"]
             if c["rows"] == 100_000 and c["batch_size"] == 100}
    scopes = [((1,), "Frequent experiment (ID 1)"), ((8,), "Rare experiment (ID 8)"), (ALL, "All eight experiments")]
    fig.text(.036, .80, "Archived", color=theme.muted, fontsize=10.5, weight="bold")
    for i, (scope, title) in enumerate(scopes):
        ax = fig.add_axes([.13 + i * .286, .22, .251, .54])
        log_axis(ax, [.25, .5, 1, 2, 4], ["¼×", "½×", "1×", "2×", "4×"], theme)
        ax.set(xlim=(.15, 6.6), ylim=(4.55, -.55))
        ax.set_title(title, fontsize=11.5, color=theme.ink, weight="bold", pad=12)
        ax.set_yticks(range(len(DEPTHS)))
        ax.tick_params(axis="y", labelleft=False)
        ax.axvline(1, color=theme.reference, lw=1.15, zorder=2)
        for y, pct in enumerate(DEPTHS):
            measures = cases[scope, pct]["strategies"]
            ratio = median(total_ms(measures["bounded_probe"])) / median(total_ms(measures["global"]))
            color = theme.faster if ratio <= 1 else theme.slower
            ax.hlines(y, 1, ratio, color=color, lw=2, zorder=2)
            ax.plot(ratio, y, marker="o", mfc=color, mec=theme.background, mew=.8, ms=7, zorder=3)
            offset, align = (-6, "right") if ratio <= 1 else (6, "left")
            ax.annotate(f"{ratio:.2f}×", (ratio, y), xytext=(offset, 0), textcoords="offset points",
                        va="center", ha=align, fontsize=10, color=color, weight="bold")
            if i == 0:
                ax.text(-.12, y, f"{pct}%", transform=ax.get_yaxis_transform(), ha="right",
                        va="center", color=theme.ink, fontsize=11.5)
    fig.text(.5, .055, "Median time ratio (bounded probe / global query, log scale)",
             ha="center", fontsize=11, color=theme.muted)
    fig.savefig(HERE / f"scope-and-depth{suffix}.png", dpi=180)
    plt.close(fig)


if __name__ == "__main__":
    start = load_report("million-start.json.gz")
    late = load_report("million-late.json.gz")
    matrix = load_report("matrix.json.gz")
    matched = load_report("matched-queues.json.gz")
    positions = json.loads((HERE / "queue-positions.json").read_text(encoding="utf-8"))
    for suffix, theme in [("", LIGHT), ("-dark", DARK)]:
        queue_chart(matched, positions, theme, suffix)
        latency_chart(start, late, theme, suffix)
        scope_chart(matrix, theme, suffix)
