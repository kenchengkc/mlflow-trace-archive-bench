"""Recompute PostgreSQL wait and host correlations from hybrid replay reports."""
import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
import gzip
import json
from statistics import median

from bench.ingestion.otlp_waits import correlate, driver_calls


MS = 1_000_000
SLOW = 50 * MS
EXTENSION = ("extend", "DataFileExtend")


def _group(call):
    if call["duration_ns"] >= SLOW:
        return "slow"
    if 10 * MS <= call["duration_ns"] < 20 * MS:
        return "reference"


def midpoint_event(call):
    """Give each covered call one vote, even when a stall spans many polls."""
    middle = call["start_ns"] + call["end_ns"]
    event = min(call["matches"], key=lambda m: abs(m[0] + m[1] - middle))[4]
    if event in EXTENSION:
        return "extend"
    if event in ("ClientRead", "ClientWrite"):
        return event
    return "none" if event is None else "other"


def observations(calls):
    for call in calls:
        group = _group(call)
        if group and call["matches"] and (call["phase"], call["kind"]) in (
            ("sql", "span_upsert"), ("fetch", "named_cursor")
        ):
            yield call, group, midpoint_event(call)


def event_counts(report):
    counts = defaultdict(Counter)
    for trial in report["trials"]:
        if trial["mode"] == "sampled":
            for call, group, event in observations(correlate(trial)):
                counts[call["kind"], group][event] += 1
    return counts


def host_bins(host, calls, cpus):
    """Count each interval once per fetch event and once for the slowest write group."""
    groups = defaultdict(set)
    for call, group, event in observations(calls):
        i = call["host_index"]
        if call["kind"] == "span_upsert":
            groups[i].add("extension" if group == "slow" and event == "extend" else group)
        elif group == "slow":
            groups[i].add(event)
    for i, labels in groups.items():
        a, b = host[i:i + 2]
        elapsed = (b["ns"] - a["ns"]) / 1e9
        total = b["total_s"] - a["total_s"]
        # macOS updates CPU ticks in batches. Reject stale or catch-up readings.
        busy = None
        if .75 <= total / (cpus * elapsed) <= 1.25:
            busy = 100 * (b["busy_s"] - a["busy_s"]) / total
        row = {"busy_pct": busy, "process_cores": (b["process_s"] - a["process_s"]) / elapsed,
               "write_mib": (b["write_bytes"] - a["write_bytes"]) / 2**20}
        for name in ("extension", "slow", "reference"):
            if name in labels:
                yield name, row
                break
        for name in ("ClientRead", "ClientWrite"):
            if name in labels:
                yield name, row


def summarize(report):
    trials = report["trials"]
    host = defaultdict(list)
    slow_calls = defaultdict(list)
    for rate in sorted({t["rate"] for t in trials}):
        for mode in ("timed", "sampled"):
            runs = [t for t in trials if (t["rate"], t["mode"]) == (rate, mode)]
            slow = Counter(c["phase"] for t in runs for c in driver_calls(t) if c["end_ns"] - c["start_ns"] >= SLOW)
            print(rate, mode, {k: round(median(t[k] for t in runs), 1)
                               for k in ("p95_ms", "spans_per_second")}, "slow calls", dict(slow))

        by_phase = defaultdict(list)
        for trial in trials:
            if trial["rate"] != rate or trial["mode"] != "sampled":
                continue
            calls = list(correlate(trial))
            for c in calls:
                if c["duration_ns"] >= SLOW:
                    by_phase[c["phase"]].append(c)
            for c, group, event in observations(calls):
                if group == "slow":
                    slow_calls[c["kind"], event].append(c)
            for group, row in host_bins(trial["host"], calls, report["logical_cpus"]):
                host[group].append(row)
        for phase, calls in by_phase.items():
            print(rate, phase, len(calls), "covered", sum(bool(c["matches"]) for c in calls),
                  "idle after command", sum(c["idle_tail_ns"] > 0 for c in calls),
                  "majority GC", sum(2 * c["gc2_ns"] > c["duration_ns"] for c in calls),
                  "median thread CPU %", round(median(100 * c["cpu_ns"] / c["duration_ns"] for c in calls), 2))
    for key, counts in sorted(event_counts(report).items()):
        print(*key, counts.total(), "midpoint events", dict(counts))
    for key, calls in sorted(slow_calls.items()):
        print(*key, len(calls), "slow calls, majority GC", sum(2 * c["gc2_ns"] > c["duration_ns"] for c in calls))
    for group, bins in host.items():
        medians = {}
        for key in bins[0]:
            values = [b[key] for b in bins if b[key] is not None]
            medians[key] = round(median(values), 2) if values else None
        print(group, len(bins), "intervals, valid CPU", sum(b["busy_pct"] is not None for b in bins), medians)
    for section in (trials[:6], trials[-6:]):
        pauses = [(b - a) / MS for t in section for a, b, gen in t["gc"] if gen == 2]
        print("Full collections", len(pauses), "median ms", round(median(pauses), 1) if pauses else None)


def storage_summary(trial):
    """Find queues where the holder and waiters were all inside slow span writes."""
    storage = trial["storage"]
    sizes = storage["sizes"]
    acks = sorted(r["ack_ns"] for client in trial["clients"] for r in client for _ in r["events"])
    calls = [c for c in correlate(trial) if c["duration_ns"] >= SLOW]
    writes = [c for c in calls if c["kind"] == "span_upsert"]
    peak = slow_peak = 0
    for start, end, locks in storage["locks"]:
        active = {c["pid"] for c in writes if c["start_ns"] <= start and end <= c["end_ns"]}
        if any(granted for _, granted in locks):
            peak = max(peak, sum(not granted for _, granted in locks))
        if any(granted and pid in active for pid, granted in locks):
            slow_peak = max(slow_peak, sum(not granted and pid in active for pid, granted in locks))
    print(trial["rate"], "max_wal_size MiB", storage["max_wal_bytes"] // 2**20,
          "peak TOAST waiters (all / slow writes only)", peak, slow_peak,
          "last requested/timed checkpoint counts", sizes[-1][5:])
    for call in sorted(writes, key=lambda c: c["start_ns"]):
        start, end = call["start_ns"], call["end_ns"]
        grants = [granted for a, b, locks in storage["locks"] if start <= a and b <= end
                  for pid, granted in locks if pid == call["pid"]]
        if grants:
            sample = min(sizes, key=lambda s: abs(s[1] - start))
            print("After", bisect_left(acks, start), "spans,", round(call["duration_ns"] / MS, 1), "ms,",
                  "held/waited", sum(grants), len(grants) - sum(grants), "TOAST MiB", round(sample[2] / 2**20, 1))
    for left, right in zip(sizes, sizes[1:]):
        if not left[3] and right[3]:
            print("Slow calls overlapping segment change",
                  sum(c["start_ns"] <= right[1] and c["end_ns"] >= left[0] for c in calls))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", nargs="+")
    for path in parser.parse_args().report:
        print(path)
        with gzip.open(path, "rt", encoding="utf-8") as stream:
            data = json.load(stream)
        if "storage" in data["trials"][0]:
            for trial in data["trials"]:
                storage_summary(trial)
        else:
            summarize(data)
