"""Pair cross-volume writeback with PID 1 CPU and PostgreSQL extension waits."""
import argparse
import gzip
from itertools import pairwise
import json
from statistics import median

from results.ingestion.compare_otlp_disk_io import MIB, page_changes, queues
from results.ingestion.compare_otlp_waits import MS


RADIUS = 200 * MS
CONTROL_LEAD = 1000 * MS


def paired_markers(markers, tolerance=250 * MS, radius=RADIUS):
    """Require unambiguous matches, using the first clean reading on each filesystem."""
    local, image = markers
    pairs = []
    used = set()
    for a, b in local:
        candidates = [(x, y) for x, y in image if abs(y - b) <= tolerance]
        if not candidates:
            continue
        if len(candidates) != 1 or candidates[0] in used:
            raise ValueError("Ambiguous marker match")
        used.add(candidates[0])
        x, y = candidates[0]
        if max(b, y) - min(a, x) > 2 * radius:
            raise ValueError("Marker samples do not fit the comparison window")
        pairs.append((min(a, x), max(b, y)))
    return pairs


def counter_edges(samples, low, high, time):
    edges = [min(samples, key=lambda row: abs(time(row) - t)) for t in (low, high)]
    times = [time(r) for r in edges]
    if any(abs(t - edge) > 100 * MS for t, edge in zip(times, (low, high))):
        raise ValueError("Counter sample more than 100 ms from a window edge")
    return edges[0], edges[1], (times[1] - times[0]) / MS


def pid1_cpu(cpu, center, radius):
    left, right, width = counter_edges(cpu, center - radius, center + radius, lambda r: (r[0] + r[2]) // 2)
    return right[1] - left[1], width


def window(trial, cpu, snapshots, center, radius):
    """Use complete lock samples and the counter readings nearest each window edge."""
    s = trial["storage"]
    low, high = center - radius, center + radius
    cpu_ms, cpu_window = pid1_cpu(cpu, center + s["start_ns"], radius)
    left, right, host_window = counter_edges(trial["host"], low, high, lambda r: r["ns"])
    groups = [calls for a, b, _, calls in snapshots if low <= a <= b <= high]
    writes = {(c["pid"], c["start_ns"]): (c["end_ns"] - c["start_ns"]) / MS
              for group in groups for c in group}
    return {
        "cpu_window_ms": cpu_window,
        "host_window_ms": host_window,
        "cpu_ms": cpu_ms,
        "host_mib": (right["write_bytes"] - left["write_bytes"]) / MIB,
        "pages": sum(n for a, b, _, n in page_changes(s) if 2 * low <= a + b < 2 * high),
        "sync_polls": sum(low <= a <= b <= high and e == "DataFileSync" for a, b, _, e in s["checkpointer_waits"]),
        "waiters": max((len(group) - 1 for group in groups), default=0),
        "slow_writes": len(writes),
        "max_ms": max(writes.values(), default=0),
    }


def comparisons(report, pairs, radius=RADIUS):
    for trial in report["trials"]:
        storage = trial["storage"]
        start = storage["start_ns"]
        stop = max(client[-1]["ack_ns"] for client in trial["clients"])
        snapshots = list(queues(trial))
        for a, b in pairs:
            center = (a + b) // 2 - start
            if not CONTROL_LEAD + radius <= center <= stop - radius:
                continue
            event, control = [window(trial, report["sync"]["launchd_cpu"], snapshots, t, radius)
                              for t in (center, center - CONTROL_LEAD)]
            yield trial["rate"], storage["max_wal_bytes"] // MIB, center, event, control


def summarize(report):
    markers = report["sync"]["markers"]
    pairs = paired_markers(markers)
    print("Clean markers", [len(m) for m in markers], "paired", len(pairs))
    print("Cross-volume brackets (s)", [(round(a / 1e9, 3), round(b / 1e9, 3)) for a, b in pairs])
    for label, samples in zip(("Database volume", "APFS image"), markers, strict=True):
        print(label, "gaps between clean readings (s)", [round((b[1] - a[1]) / 1e9, 3) for a, b in pairwise(samples)])
    rows = list(comparisons(report, pairs))
    print("Primary analysis, 400 ms windows")
    print_comparisons(rows)

    print("Sensitivity check, 1 s windows and up to 1 s between marker readings")
    radius = 500 * MS
    wide = paired_markers(markers, 2 * radius, radius)
    for a, b in wide:
        current, prior = [pid1_cpu(report["sync"]["launchd_cpu"], (a + b) // 2 - lag, radius)[0]
                          for lag in (0, CONTROL_LEAD)]
        print(f"  {(a+b)/2e9:.3f}s PID 1 kernel ms during / earlier {current} / {prior}")
    print_comparisons(list(comparisons(report, wide, radius)))


def print_comparisons(rows):
    for rate, limit, center, event, control in rows:
        print(rate, "WAL MiB", limit, "at", round(center / 1e9, 3), "s",
              {key: (round(event[key], 1), round(control[key], 1)) for key in event})
    for rate in sorted({r[0] for r in rows}):
        for label, column in (("event", 3), ("earlier", 4)):
            group = [r[column] for r in rows if r[0] == rate]
            print(rate, label, len(group), "windows, median PID 1 kernel ms", median(r["cpu_ms"] for r in group),
                  "median host MiB", round(median(r["host_mib"] for r in group), 1),
                  "with queue", sum(r["waiters"] > 0 for r in group),
                  "slow writes", sum(r["slow_writes"] for r in group))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    with gzip.open(parser.parse_args().report, "rt", encoding="utf-8") as stream:
        summarize(json.load(stream))
