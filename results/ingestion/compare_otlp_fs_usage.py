"""Match traced launchd sync intervals to modified pages and PostgreSQL extension queues."""
import argparse
import gzip
from itertools import pairwise
import json
from statistics import median

from results.ingestion.compare_otlp_disk_io import queues
from results.ingestion.compare_otlp_waits import MS


def measured_calls(report):
    """Keep complete calls inside the independent file observers' recording period."""
    activity = report["sync"]
    trace = activity["fs_usage"]
    if (trace["pid"], trace["process"], trace["syscall"]) != (1, "launchd", "sync"):
        raise ValueError("Expected a launchd sync trace filtered to PID 1")
    start = activity["launchd_cpu"][0][0]
    stop = activity["launchd_cpu"][-1][-1]
    return [(a, b) for a, b in trace["calls"] if start <= a < b <= stop]


def both_clean(markers, start, stop):
    """Match the first clean reading on each volume to the actual call interval."""
    return all(any(start <= b <= stop for _, b in changes) for changes in markers)


def counts(trial, snapshots, start, stop):
    groups = [calls for a, b, _, calls in snapshots if start <= a <= b <= stop]
    durations = {(c["pid"], c["start_ns"]): (c["end_ns"] - c["start_ns"]) / MS
                 for group in groups for c in group}
    polls = [rows for a, b, rows in trial["polls"] if start <= a <= b <= stop]
    if not polls:
        return None
    locks = [rows for a, b, rows in trial["storage"]["locks"] if start <= a <= b <= stop]
    return {
        "polls": len(polls),
        "toast_queues": sum(any(g for _, g in rows) and any(not g for _, g in rows) for rows in locks),
        "extension_waits": sum(any(r[3] == "extend" for r in rows) for rows in polls),
        "checkpoint_syncs": sum(e == "DataFileSync" for a, b, _, e in trial["storage"]["checkpointer_waits"]
                                if start <= a <= b <= stop),
        "queue_samples": len(groups),
        "slow_calls": len(durations),
        "longest_ms": max(durations.values(), default=0),
        "shortest_ms": min(durations.values(), default=0),
    }


def comparisons(report):
    calls = measured_calls(report)
    for trial in report["trials"]:
        start = trial["storage"]["start_ns"]
        stop = start + max(client[-1]["ack_ns"] for client in trial["clients"])
        snapshots = list(queues(trial))
        for a, b in calls:
            if not start <= a < b <= stop:
                continue
            event = counts(trial, snapshots, a - start, b - start)
            control = None
            # A fixed one-second shift would overlap the longest sync.
            prior = a - (b - a)
            if prior >= start and not any(x < a and y > prior for x, y in calls):
                control = counts(trial, snapshots, prior - start, a - start)
            yield trial, a, b, event, control


def summarize(report):
    markers = report["sync"]["markers"]
    calls = measured_calls(report)
    low, high = report["sync"]["fs_usage"]["offset_ns"]
    print("Calibration offset range width (µs)", (high - low) / 1000)
    print("Calls observed", len(calls), "with both first-clean readings",
          sum(both_clean(markers, a, b) for a, b in calls))
    if len(calls) >= 2:
        print("Median start interval (s)", round(median((b[0] - a[0]) / 1e9 for a, b in pairwise(calls)), 4))
    for volume, changes in zip(("Database", "Disk image"), markers, strict=True):
        lags = [(t - a) / MS for a, b in calls for _, t in changes if a <= t <= b]
        if lags:
            print(f"{volume} first clean reading after entry (ms) {min(lags):.3f}–{max(lags):.3f}")
    rows = list(comparisons(report))
    for rate in sorted({trial["rate"] for trial, *_ in rows}):
        trials = [(a, b, event, control) for trial, a, b, event, control in rows if trial["rate"] == rate]
        pairs = [(event, control) for _, _, event, control in trials if event and control]
        durations = [(b - a) / MS for a, b, _, _ in trials]
        print(f"{rate} spans/s, {len(pairs)}/{len(trials)} paired calls, "
              f"sync duration {min(durations):.3f}–{max(durations):.3f} ms")
        for label, windows in zip(("during", "before"), zip(*pairs)):
            slow = [w for w in windows if w["slow_calls"]]
            print(f"  {label}: {sum(w['toast_queues'] > 0 for w in windows)} windows with a TOAST queue, "
                  f"{len(slow)} with a slow queue, {sum(w['slow_calls'] for w in slow)} slow upserts")
            if slow:
                print(f"    {min(w['shortest_ms'] for w in slow):.3f}–{max(w['longest_ms'] for w in slow):.3f} ms")
            print(f"    samples: {sum(w['extension_waits'] for w in windows)} extend, "
                  f"{sum(w['queue_samples'] for w in windows)} slow queue, "
                  f"{sum(w['checkpoint_syncs'] for w in windows)} checkpointer DataFileSync")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    with gzip.open(parser.parse_args().report, "rt", encoding="utf-8") as stream:
        summarize(json.load(stream))
