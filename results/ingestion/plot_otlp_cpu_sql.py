"""Plot the mean change in SQL time by query type across six matched pairs."""
import argparse
import csv
from itertools import product
from math import isfinite
from pathlib import Path
from statistics import mean

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator
from matplotlib.transforms import blended_transform_factory


INK = "#172f40"
QUERIES = {
    "span_upsert": "Upsert spans",
    "generation_update": "Update payload generation",
    "timestamp_update": "Update trace timestamp",
    "trace_read": "Read trace headers",
    "tag_read": "Read trace tags",
    "metadata_read": "Read trace metadata",
    "trace_insert": "Insert trace headers",
    "tag_insert": "Insert trace tags",
    "experiment_read": "Read experiments",
    "experiment_tags": "Read experiment tags",
    "assessment_update": "Update assessments",
    "named_cursor": "Declare span cursor",
}


def changes(rows):
    rows = sorted(rows, key=lambda r: (r["kind"], int(r["schedule"]), r["tracking"]))
    expected = product(sorted(QUERIES), range(1, 4), ("off", "on"))
    if [(r["kind"], int(r["schedule"]), r["tracking"]) for r in rows] != list(expected):
        raise ValueError("Expected all six pairs for each query type")
    for kind, label in QUERIES.items():
        pairs = [r for r in rows if r["kind"] == kind]
        driver = mean(float(r["driver_change_ms"]) for r in pairs)
        full = mean(float(r["full_driver_change_ms"]) for r in pairs)
        # With utility tracking off, PostgreSQL has no DECLARE counter.
        pg = None if kind == "named_cursor" else mean(float(r["pg_change_ms"]) for r in pairs)
        if not (isfinite(driver) and isfinite(full) and (pg is None or isfinite(pg))):
            raise ValueError(f"Invalid timing for {kind}")
        yield label, driver, full, pg


def plot(rows, output):
    data = sorted(changes(rows), key=lambda row: row[1], reverse=True)
    fig, ax = plt.subplots(figsize=(9.5, 5.9))
    fig.subplots_adjust(left=.32, right=.58, bottom=.07, top=.79)
    fig.text(.03, .925, "Change in SQL time per request from 2 to 3 CPU workers at 680 spans/s",
             color=INK, weight="bold", fontsize=15)
    for x, heading in ((.49, "Cycles 2–8"), (.84, "Full replay")):
        fig.text(x, .854, heading, ha="center", color=INK, weight="bold", fontsize=11)
    fig.text(.03, .807, "Query type", color=INK, weight="bold", fontsize=10)
    for x, heading in ((.49, "Driver change (ms)"), (.77, "Driver (ms)"), (.912, "PostgreSQL (ms)")):
        fig.text(x, .807, heading, ha="center", color=INK, weight="bold", fontsize=10)

    labels = dict(transform=blended_transform_factory(fig.transFigure, ax.transData),
                  va="center", color=INK, fontsize=10)
    for i, (label, driver, full, pg) in enumerate(data):
        if i:
            ax.axhline(i - .5, xmin=-1.12, xmax=2.51, clip_on=False, color="#e2e9ed", linewidth=.8)
        fig.text(.03, i, label, **labels)
        ax.barh(i, driver, height=.55, color="#355e80")
        for x, value in ((.67, driver), (.81, full), (.95, pg)):
            if value is None:
                text = "—"
            elif 0 < abs(value) < .0005:
                text = "<0.001" if value > 0 else ">−0.001"
            else:
                text = f"{value:+.3f}".replace("-", "−")
            fig.text(x, i, text, ha="right", **labels)

    ax.set(yticks=[], ylim=(len(data) - .5, -.5))
    ax.axvline(0, color="#899eac", linewidth=.9)
    ax.xaxis.set_major_locator(MaxNLocator(4))
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0, colors="#354b58", labelsize=10)
    ax.set_axisbelow(True)
    ax.grid(axis="x", color="#e2e9ed")
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.input.open(encoding="utf-8", newline="") as stream:
        plot(csv.DictReader(stream), args.output)
