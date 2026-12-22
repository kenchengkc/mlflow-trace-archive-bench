"""Align slow cursor closes with PostgreSQL polls, system sync and Python GC."""
import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator

from results.ingestion.compare_otlp_closes import close_calls, sync_overlap
from results.ingestion.compare_otlp_timed_sync import read_report
from results.ingestion.compare_otlp_waits import EXTENSION, MS, SLOW


INK = "#172f40"
STATES = {
    "CLOSE, no reported wait": "#126e60",
    "CLOSE, named wait": "#b54c3b",
    "Idle, ClientRead": "#355e80",
    "Other backend state": "#67737c",
    "Other writer extension wait": "#c17312",
}


def samples(trial, call):
    start, end = call["start_ns"], call["end_ns"]
    points = {key: [] for key in STATES}
    for a, b, state, _, event, _, _, closing in call["matches"]:
        if closing and state == "active":
            key = "CLOSE, named wait" if event else "CLOSE, no reported wait"
        elif closing and state == "idle in transaction" and event == "ClientRead":
            key = "Idle, ClientRead"
        else:
            key = "Other backend state"
        points[key].append(((a + b) / 2 - start) / MS)
    for a, b, rows in trial["polls"]:
        if start <= a <= b <= end and any(r[0] != call["pid"] and r[1] == "active" and r[3] in EXTENSION
                                           for r in rows):
            points["Other writer extension wait"].append(((a + b) / 2 - start) / MS)
    return points


def plot(report, output, pilot=None):
    panels = []
    for label, data in (("Pair", report), ("Pilot", pilot)):
        if not data:
            continue
        for trial in data["trials"]:
            for call in close_calls(trial):
                if call["duration_ns"] >= SLOW:
                    panels.append((label, trial, call, samples(trial, call)))
    if not panels:
        raise ValueError("No cursor closes lasted at least 50 ms")
    states = [key for key in STATES if any(points[key] for _, _, _, points in panels)]
    labels = ["System sync", *states, "Python GC"]
    height = 1.0 + len(panels) * (.6 + len(labels) * .30)
    fig, axes = plt.subplots(len(panels), 1, sharex=True, squeeze=False, figsize=(8.5, height))
    fig.subplots_adjust(left=.275, right=.96, top=1 - .95 / height, bottom=.65 / height, hspace=.55)
    fig.text(.03, 1 - .35 / height, "Cursor closes of at least 50 ms at 680 spans/s",
             color=INK, fontsize=15, weight="bold")
    for ax, (label, trial, call, points) in zip(axes.flat, panels, strict=True):
        timer = trial["timer"]
        title = (f"{label} {trial['round'] + 1} ({timer['arm']})    Client {call['client']}    "
                 f"Request {call['request']}    Close {call['close']}")
        start, end = call["start_ns"], call["end_ns"]
        width = call["duration_ns"] / MS
        ax.set_title(title, loc="left", x=-.355, color=INK, fontsize=11, weight="bold")
        ax.set_title(f"{width:.1f} ms", loc="right", color=INK, fontsize=11, weight="bold")
        ax.axvspan(0, width, color="#f2f6f9", zorder=-1)
        for y, key in enumerate(states, 1):
            ax.scatter(points[key], [y] * len(points[key]), s=26, color=STATES[key], linewidth=0)
        intervals = [(a, b, len(labels) - 1, "#845aa6") for a, b, _ in trial["gc"] if a < end and b > start]
        if sync_overlap(timer, start, end):
            intervals.append((timer["start_ns"], timer["end_ns"], 0, "#355e80"))
        for a, b, y, color in intervals:
            ax.barh(y, (min(end, b) - max(start, a)) / MS, left=(max(start, a) - start) / MS,
                    height=.53, color=color)
        ax.set_yticks(range(len(labels)), labels)
        ax.set_ylim(len(labels) - .5, -.5)
        ax.spines[:].set_visible(False)
        ax.set_axisbelow(True)
        ax.grid(axis="x", color="#dce4e8")
        ax.tick_params(length=0, colors="#354b58", labelsize=9.5, pad=7)
    axes[-1, 0].set_xlim(0, max(c["duration_ns"] for _, _, c, _ in panels) / MS * 1.02)
    axes[-1, 0].xaxis.set_major_locator(MaxNLocator(7))
    axes[-1, 0].set_xlabel("Time since cursor close started (ms)", color=INK, labelpad=8)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--pilot", type=Path, help="include separately labeled pilot trials")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    plot(read_report(args.input), args.output, read_report(args.pilot) if args.pilot else None)
