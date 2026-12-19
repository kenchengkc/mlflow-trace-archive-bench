"""Compare stock MLflow latency, delivery rate and queue growth as arrivals accelerate."""
import argparse
import gzip
from itertools import product
import json
from math import isfinite
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import LogLocator, MaxNLocator
from numpy import geomspace


POLICIES = {"mixed": ("Mixed", "#355e80", "o"), "trace": ("Trace-aware", "#298273", "s"),
            "hybrid": ("Hybrid", "#b65c24", "^")}
METRICS = {"p95_ms": "p95 latency (ms)", "spans_per_second": "Delivered spans/s",
           "queue_growth": "Queue growth (spans)"}
INK = "#172f40"


def read_cases(path, system):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as source:
        report = json.load(source)
    if report["system"] != system:
        raise ValueError(f"Expected {system} results in {path}")
    rows = report["cases"]
    cases = {(r["rate"], r["policy"]): r for r in rows}
    rates = sorted({rate for rate, _ in cases})
    if not rates or len(cases) != len(rows) or set(cases) != set(product(rates, POLICIES)):
        raise ValueError(f"Expected one result per policy at every rate in {path}")
    for r in rows:
        if (any(not isfinite(r[k]) for k in ("rate", *METRICS))
                or r["rate"] <= 0 or r["p95_ms"] <= 0 or r["spans_per_second"] < 0):
            raise ValueError(f"Invalid rate, latency or queue growth in {path}")
    saturation = report["saturation"]
    if set(saturation) != set(POLICIES) or any(r is not None and r not in rates for r in saturation.values()):
        raise ValueError(f"Expected a tested saturation rate or null for every policy in {path}")
    return rates, cases, saturation


def rate_ticks(rates, saturation):
    """Prefer measured saturation points when consecutive labels would overlap."""
    gap = (rates[-1] / rates[0]) ** .14
    ticks = {rates[0], rates[-1]}
    for rate in [*saturation.values(), *rates]:
        if rate and all(max(t, rate) / min(t, rate) >= gap for t in ticks):
            ticks.add(rate)
    return sorted(ticks)


def plot(linux, macos, output):
    hosts = {"Linux": read_cases(linux, "Linux"), "macOS": read_cases(macos, "Darwin")}
    fig, axes = plt.subplots(3, 2, figsize=(8.5, 8), sharex="col")
    fig.subplots_adjust(left=.125, right=.96, top=.82, bottom=.085, hspace=.18, wspace=.28)
    fig.suptitle("OTLP batching under load in stock MLflow", x=.03, y=.98, ha="left",
                 fontsize=16, weight="bold", color=INK)
    for column, (host, (rates, cases, saturation)) in zip(axes.T, hosts.items(), strict=True):
        column[0].set_title(host, color=INK, weight="bold", pad=10)
        column[-1].set_xlabel("Offered spans/s", color=INK, labelpad=6)
        column[-1].set_xscale("log")
        column[-1].xaxis.set_minor_formatter("")
        column[-1].set_xticks(rate_ticks(rates, saturation))
        column[-1].xaxis.set_major_formatter("{x:,.0f}")
        for ax, (key, label) in zip(column, METRICS.items(), strict=True):
            for policy, (name, color, marker) in POLICIES.items():
                values = [cases[r, policy][key] for r in rates]
                ax.plot(rates, values, color=color, label=name, linewidth=1.9, marker=marker,
                        markersize=6, markeredgecolor="white", markeredgewidth=.7)
            ax.margins(x=.045, y=.12)
            ax.spines[:].set_visible(False)
            ax.tick_params(which="both", length=0, colors="#354b58", labelsize=9.5)
            ax.grid(color="#e2e9ed", linewidth=.8)
            ax.set_axisbelow(True)
            ax.yaxis.set_major_locator(MaxNLocator(4, integer=True))
            if host == "Linux":
                ax.set_ylabel(label, color=INK, weight="bold", labelpad=8)
            if key == "p95_ms":
                if max(r[key] for r in cases.values()) >= 6 * min(r[key] for r in cases.values()):
                    ax.set_yscale("log")
                    ax.yaxis.set_major_locator(LogLocator(subs=(1, 2, 5)))
                    ax.yaxis.set_minor_formatter("")
            elif key == "spans_per_second":
                ax.set_ylim(bottom=0)
                ax.set_autoscalex_on(False)
                parity = geomspace(*ax.get_xlim(), 100)
                ax.plot(parity, parity, color="#8696a1", linestyle="--", label="Offered rate", zorder=1)
                thresholds = [(r, cases[r, p][key]) for p, r in saturation.items() if r is not None]
                ax.scatter([r for r, _ in thresholds], [y for _, y in thresholds], s=110, facecolors="none",
                           edgecolors=INK, linewidths=1.2, label="First sustained saturation", zorder=3)
            else:
                ax.axhline(0, color="#8696a1", linewidth=1, zorder=1)
            ax.yaxis.set_major_formatter("{x:,.0f}")
    fig.legend(*axes[1, 0].get_legend_handles_labels(), loc="upper left", ncol=5,
               bbox_to_anchor=(.015, .935), frameon=False, columnspacing=1.2, labelcolor=INK)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--linux", type=Path, required=True)
    parser.add_argument("--macos", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    plot(args.linux, args.macos, args.output)
