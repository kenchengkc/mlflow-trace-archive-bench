"""Match bursts of disk writes to checkpoint logs and queued span upserts."""
import argparse
from bisect import bisect_right
from collections import Counter
import gzip
from itertools import pairwise
import json

from bench.ingestion.otlp_waits import driver_calls
from results.ingestion.compare_otlp_waits import SLOW


MIB = 2**20


def bursts(trial):
    """Use complete intervals with at least 100 MiB of host writes."""
    stop = max(client[-1]["ack_ns"] for client in trial["clients"])
    roles = trial["storage"]["roles"]
    for a, b in pairwise(trial["host"]):
        host = b["write_bytes"] - a["write_bytes"]
        if host < 100 * MIB or not 0 <= a["ns"] < b["ns"] <= stop:
            continue
        writes = Counter()
        # A process that appeared or exited between readings has no measurable delta.
        for pid in a["io"].keys() & b["io"].keys():
            delta = b["io"][pid][1] - a["io"][pid][1]
            if delta < 0:
                raise ValueError("Process disk counter regressed")
            writes[roles[pid]] += delta
        if "checkpointer" not in writes:
            raise ValueError("Missing checkpointer reading during burst")
        yield a["ns"], b["ns"], host, writes


def queues(trial):
    """Match a slow holder and its slow waiters to the preceding activity sample."""
    slow = [c for c in driver_calls(trial) if c["kind"] == "span_upsert" and c["end_ns"] - c["start_ns"] >= SLOW]
    polls = trial["polls"]
    starts = [p[0] for p in polls]
    cp = {(a, b): event for a, b, _, event in trial["storage"]["checkpointer_waits"]}
    for a, b, locks in trial["storage"]["locks"]:
        i = bisect_right(starts, a) - 1
        if i < 0 or len(locks) < 2:
            continue
        before, after, activity = polls[i]
        events = {pid: event for pid, _, _, event, *_ in activity}
        calls = {c["pid"]: c for c in slow if c["start_ns"] <= before <= after <= a <= b <= c["end_ns"]}
        holder = next((pid for pid, held in locks if held), None)
        if holder not in calls or events.get(holder) != "DataFileExtend":
            continue
        waiting = [pid for pid, held in locks if not held and pid in calls and events.get(pid) == "extend"]
        if waiting:
            yield before, b, cp[before, after], [calls[pid] for pid in (holder, *waiting)]


def page_changes(storage):
    """Exclude evictions. Count only resident pages that changed from dirty to clean."""
    for left, right in pairwise(storage["pages"]):
        cleaned = sum(old & 5 == 5 and new & 5 == 1 for old, new in zip(left[3], right[3]))
        # The sampler dirties its independent marker again after each clean reading.
        yield left[0], right[1], right[2] & 5 == 1, cleaned


def page_summary(storage, intervals, snapshots):
    """Group consecutive intervals of the same kind and match the midpoint of each page check."""
    changes = list(page_changes(storage))
    for _, end, marker, _ in changes:
        if marker:
            print(f'  marker clean {(storage["start_ns"] + end) / 1e9:.3f}s after launch')
    totals = Counter()
    episodes = []
    for start, end, kind in intervals:
        if episodes and episodes[-1][1:] == (start, kind):
            start = episodes.pop()[0]
        episodes.append((start, end, kind))
    for start, end, kind in episodes:
        observed = [(m, n) for a, b, m, n in changes if 2 * start <= a + b < 2 * end]
        marker = any(m for m, _ in observed)
        cleaned = sum(n for _, n in observed)
        queued = any(start <= a <= b <= end for a, b, _, _ in snapshots)
        totals[kind + "_episodes"] += 1
        totals[kind + "_with_both_files"] += bool(marker and cleaned)
        totals[kind + "_with_queue"] += queued
        print(f"  {start/1e9:.3f}–{end/1e9:.3f}s {kind} marker clean {marker},",
              cleaned, "TOAST pages cleaned, queue", queued)
    return totals


def summarize(trial):
    storage = trial["storage"]
    log = storage["checkpoints"]
    if any(storage["roles"][str(row["pid"])] != "checkpointer" for row in log):
        raise ValueError("Checkpoint log process differs from the sampled checkpointer")
    print(trial["rate"], "spans/s, round", trial["round"] + 1, "WAL MiB", storage["max_wal_bytes"] // MIB)
    completions = [e["ns"] for e in log if e["message"].startswith("checkpoint complete:")]
    print("  completion times (s)", [round(t / 1e9, 3) for t in completions])
    syncs = [(a, b) for a, b, _, wait in storage["checkpointer_waits"] if wait == "DataFileSync"]
    snapshots = list(queues(trial))
    matches = [(a, calls) for a, _, event, calls in snapshots if event == "DataFileSync"]
    calls = {(c["pid"], c["start_ns"]) for _, group in matches for c in group}
    # The final checkpoint may still be running when the last request returns.
    queued = sum(any(start["ns"] <= t < end["ns"] for t, _ in matches)
                 for start, end in pairwise(log) if end["message"].startswith("checkpoint complete:"))
    totals = Counter(trials=1, spans=trial["verified_spans"], completions=len(completions),
                     queued_completions=queued,
                     sync_polls=len(syncs), queued_polls=len(matches), slow_upserts=len(calls))
    intervals = []
    for start, end, host, writes in bursts(trial):
        sync = any(start <= a <= b <= end for a, b in syncs)
        group = "sync" if sync else "nonsync"
        intervals.append((start, end, group))
        totals[group + "_intervals"] += 1
        totals[group + "_host_mib"] += host / MIB
        totals[group + "_checkpoint_mib"] += writes["checkpointer"] / MIB
        totals[group + "_other_process_mib"] += (sum(writes.values()) - writes["checkpointer"]) / MIB
        print(f"  {start / 1e9:.3f}–{end / 1e9:.3f}s {group} host {host/MIB:.1f} MiB",
              {role: round(writes[role] / MIB, 2) for role in ("checkpointer", "client backend", "walwriter",
                                                             "background writer", "replay")})
    if "pages" in storage:
        totals.update(page_summary(storage, intervals, snapshots))
    return totals


def main(paths):
    totals = Counter()
    groups = {}
    for path in paths:
        with gzip.open(path, "rt", encoding="utf-8") as stream:
            for trial in json.load(stream)["trials"]:
                row = summarize(trial)
                key = trial["storage"]["max_wal_bytes"] // MIB, trial["rate"]
                groups.setdefault(key, Counter()).update(row)
                totals.update(row)
    for key, row in sorted(groups.items()):
        print("WAL MiB, rate", key, "completions", row["completions"], "with queue", row["queued_completions"],
              "slow upserts", row["slow_upserts"])
    print("Total", {k: round(v, 2) for k, v in totals.items()})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", nargs="+")
    main(parser.parse_args().report)
