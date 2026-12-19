"""Align macOS disk counters and TOAST lock snapshots on the first checkpoint completion."""
import argparse
import gzip
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator


INK = "#172f40"
WINDOW_MS = 500


def draw_trial(trial, writes, locks):
    storage = trial["storage"]
    event = next((e for e in storage["checkpoints"] if e["message"].startswith("checkpoint complete:")), None)
    if event is None:
        raise ValueError(f"No logged checkpoint completion at {trial['rate']} spans/s")
    pid = str(event["pid"])
    if storage["roles"][pid] != "checkpointer":
        raise ValueError("Checkpoint log PID does not match the sampled checkpointer")
    zero = event["ns"]

    # Preserve the actual interval boundaries. Host and process counters can diverge.
    edges, host, process = [], [], []
    for left, right in zip(trial["host"], trial["host"][1:]):
        start, end = (left["ns"] - zero) / 1e6, (right["ns"] - zero) / 1e6
        if end <= -WINDOW_MS or start >= WINDOW_MS:
            continue
        if not edges:
            edges.append(start)
        edges.append(end)
        host.append((right["write_bytes"] - left["write_bytes"]) / 2**20)
        process.append((right["io"][pid][1] - left["io"][pid][1]) / 2**20)

    writes.set_title(f'{trial["rate"]} spans/s', weight="bold", color=INK, fontsize=12, pad=9)
    writes.stairs(host, edges, fill=True, color="#b8d1e2", label="Host disk writes")
    writes.stairs(process, edges, color="#126e60", linewidth=2.5, label="Checkpointer disk writes")
    sync = [(a + b - 2 * zero) / 2e6 for a, b, _, wait in storage["checkpointer_waits"] if wait == "DataFileSync"]
    writes.plot(sync, [.94] * len(sync), "|", color="#b7551b", markersize=10, markeredgewidth=1.8,
                transform=writes.get_xaxis_transform(), label="DataFileSync polls")
    writes.margins(y=.17)
    writes.yaxis.set_major_locator(MaxNLocator(5, integer=True))
    times = [(a + b - 2 * zero) / 2e6 for a, b, _ in storage["locks"]]
    waiters = [sum(not granted for _, granted in rows) for _, _, rows in storage["locks"]]
    locks.scatter(times, waiters, color="#594180", s=20, zorder=3)
    locks.set(ylim=(-.42, 3.5), yticks=range(4), xlim=(-WINDOW_MS, WINDOW_MS),
              xticks=range(-WINDOW_MS, WINDOW_MS + 1, WINDOW_MS // 2))
    for axis in (writes, locks):
        axis.axvline(0, color=INK, linewidth=1, linestyle="--")
        axis.spines[:].set_visible(False)
        axis.tick_params(length=0, colors="#354b58", labelsize=10)
        axis.set_axisbelow(True)
        axis.grid(axis="y", color="#e2e9ed")


def plot(path, output):
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        trials = [t for t in json.load(stream)["trials"]
                  if t["round"] == 0 and t["storage"]["max_wal_bytes"] == 2**30]
    if not trials:
        raise ValueError("Expected a first-round trial with max_wal_size set to 1 GiB")
    trials.sort(key=lambda t: t["rate"])
    fig, axes = plt.subplots(2, len(trials), sharex=True, sharey="row", squeeze=False,
                             figsize=(8.5, 5.1), height_ratios=(2, 1))
    fig.subplots_adjust(left=.105, right=.96, bottom=.16, top=.735, hspace=.15, wspace=.16)
    for trial, (writes, locks) in zip(trials, axes.T, strict=True):
        draw_trial(trial, writes, locks)
    fig.text(.03, .93, "Disk writes and TOAST extension waits", fontsize=15, weight="bold", color=INK)
    fig.legend(*axes[0, 0].get_legend_handles_labels(), loc="upper left", bbox_to_anchor=(.015, .92),
               ncol=3, frameon=False, labelcolor=INK, fontsize=10)
    axes[0, 0].set_ylabel("MiB per interval", weight="bold", color=INK, labelpad=6)
    axes[1, 0].set_ylabel("Waiters", weight="bold", color=INK, labelpad=6)
    fig.supxlabel("Time from first checkpoint completion (ms)", fontsize=11, weight="bold", color=INK, y=.035)
    fig.savefig(output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    plot(args.input, args.output)
