"""Compare span arrival-to-acknowledgment latency and throughput on both runners."""
import argparse
import gzip
from itertools import product
import json
from math import isfinite
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.transforms import blended_transform_factory


PATTERNS = {"staggered": "Staggered", "bursty": "Bursty"}
WAITS = (50, 750)
POLICIES = {"mixed": ("Mixed", "#355e80"), "trace": ("Trace-aware", "#298273"),
            "hybrid": ("Hybrid", "#b65c24")}
METRICS = {"p95_ms": "End-to-end p95 (ms)", "spans_per_second": "Spans per second"}
TITLES = {"stock": "Batching OTLP spans in stock MLflow",
          "projected": "Batching OTLP spans with usage summaries"}
INK = "#172f40"


def read_cases(path, system, reader):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as source:
        report = json.load(source)
    if report["system"] != system:
        raise ValueError(f"Expected {system} results in {path}")
    rows = [r for r in report["cases"] if r["reader"] == reader]
    cases = {(r["pattern"], r["wait_ms"], r["policy"]): r for r in rows}
    policies = tuple(POLICIES) if any(r["policy"] == "hybrid" for r in rows) else ("mixed", "trace")
    if len(cases) != len(rows) or set(cases) != set(product(PATTERNS, WAITS, policies)):
        raise ValueError(f"Expected one {reader} result per arrival pattern, wait and policy in {path}")
    if any(not isfinite(r[key]) or r[key] <= 0 for r in rows for key in METRICS):
        raise ValueError(f"Expected positive finite latency and throughput in {path}")
    return cases, policies


def plot(linux, macos, output, reader):
    linux_cases, policies = read_cases(linux, "Linux", reader)
    macos_cases, macos_policies = read_cases(macos, "Darwin", reader)
    if policies != macos_policies:
        raise ValueError("Expected the same batching policies on both hosts")
    hosts = {"Linux": linux_cases, "macOS": macos_cases}
    groups = list(product(PATTERNS, WAITS, hosts))
    hybrid = "hybrid" in policies
    height, top, spacing, thickness = (8.4, .85, .25, .20) if hybrid else (6.6, .81, .34, .26)
    fig, axes = plt.subplots(1, 2, figsize=(8.5, height), sharey=True)
    fig.subplots_adjust(left=.39, right=.98, top=top, bottom=.025, wspace=.14)
    fig.suptitle(TITLES[reader], x=.03, y=.98, ha="left",
                 fontsize=16, weight="bold", color=INK)
    for ax, key in zip(axes, METRICS, strict=True):
        for i, policy in enumerate(policies):
            label, color = POLICIES[policy]
            values = [hosts[host][pattern, wait, policy][key] for pattern, wait, host in groups]
            positions = [y + (i - (len(policies) - 1) / 2) * spacing for y in range(len(groups))]
            bars = ax.barh(positions, values, height=thickness, color=color, label=label)
            ax.bar_label(bars, labels=[f"{v:,.1f}" for v in values], padding=4, fontsize=10, color=INK)
        ax.set_axis_off()
        ax.set_ylim(len(groups) - .5, -.5)
        ax.margins(x=.46)

    table = blended_transform_factory(fig.transFigure, axes[0].transData)
    headers = [(.03, "Arrivals"), (.163, "Max wait"), (.285, "Host")]
    headers.extend((ax.get_position().x0, title) for ax, title in zip(axes, METRICS.values(), strict=True))
    for x, title in headers:
        fig.text(x, top + .02, title, fontsize=11, weight="bold", color=INK)
    for y, (pattern, wait, host) in enumerate(groups):
        axes[0].text(.285, y, host, transform=table, va="center", fontsize=10, color="#354b58")
        if y % 2 == 0:
            axes[0].text(.163, y + .5, f"{wait} ms", transform=table, va="center", fontsize=10, color=INK)
            if y % 4 == 0:
                axes[0].text(.03, y + 1.5, PATTERNS[pattern], transform=table, va="center",
                             fontsize=10, weight="bold", color=INK)
            if y:
                axes[0].plot([.03 if y % 4 == 0 else .163, .97], [y - .5] * 2, transform=table,
                             clip_on=False, color="#dce4e8", lw=1)
    fig.legend(*axes[0].get_legend_handles_labels(), loc="upper left", ncol=len(policies),
               bbox_to_anchor=(.015, .94 if hybrid else .93), frameon=False, columnspacing=1.6, labelcolor=INK)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--linux", type=Path, required=True)
    parser.add_argument("--macos", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--reader", choices=TITLES, default="stock")
    args = parser.parse_args()
    plot(args.linux, args.macos, args.output, args.reader)
