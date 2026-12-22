"""Compare scheduled syncs with the same arrivals in fresh, untreated databases."""
import argparse
import gzip
from itertools import pairwise
import json
from statistics import median

from bench.ingestion.otlp_arrivals import summarize
from bench.ingestion.otlp_hybrid_phases import RATES
from bench.ingestion.otlp_saturation import measure, schedule
from bench.ingestion.otlp_timed_sync import CYCLES, LEAD_CYCLES, STEPS, assignments
from bench.ingestion.otlp_waits import driver_calls
from results.ingestion.compare_otlp_disk_io import page_changes, queues
from results.ingestion.compare_otlp_fs_usage import counts
from results.ingestion.compare_otlp_waits import MS, SLOW


def check_pair(sync, control):
    for left, right in zip(sync["clients"], control["clients"], strict=True):
        for a, b in zip(left, right, strict=True):
            if any(a[k] != b[k] for k in ("events", "ready_ms", "body_bytes")):
                raise ValueError("Paired request schedules or payload sizes differ")
    for key in ("cost", "token_usage", "verified_spans"):
        if sync[key] != control[key]:
            raise ValueError(f"Paired readback differs for {key}")


def storage_overlap(trial, start, stop):
    """Count complete wait polls inside both a slow file query and the sync call."""
    reads = [(a, b) for a, b, *_ in trial["storage"]["sizes"]
             if b - a >= SLOW and a < stop and b > start]
    polls = [rows for a, b, rows in trial["polls"] if start <= a <= b <= stop
             and any(left <= a and b <= right for left, right in reads)]
    return {"reads": len(reads), "polls": len(polls),
            "waits": sum(any(row[3] == "extend" for row in rows) for rows in polls)}


def window(trial, ends, call):
    timer = trial["timer"]
    target = ends[LEAD_CYCLES - 1]
    start, stop = target * MS, (target + 1000) * MS
    clients = trial["clients"]
    if timer["target_ms"] != target or not start <= timer["start_ns"] < stop:
        raise ValueError("Timer missed the planned burst window")
    if trial["verified_spans"] != trial["postgres_stats"]["upsert_rows"]:
        raise ValueError("Readback and PostgreSQL row counts differ")
    run = measure(clients, ends)
    if run["p95_ms"] != trial["p95_ms"]:
        raise ValueError("Stored p95 differs from client timings")
    # Include the burst at the deadline even when the timer wakes a few ms later.
    latency = summarize(clients, window_ms=(target, target + 1000))
    snapshots = list(queues(trial))
    post = counts(trial, snapshots, start, stop)
    if not post:
        raise ValueError("No complete PostgreSQL samples in the comparison window")
    # Include the edges so a missed stretch at either boundary is visible.
    starts = [a for a, b, _ in trial["polls"] if start <= a <= b <= stop]
    gap = max(b - a for a, b in pairwise([start, *starts, stop]))
    # Driver timers keep running even if the sampler's own file query stalls.
    slow_writes = sum(c["kind"] == "span_upsert" and start <= c["start_ns"] < stop
                      and c["end_ns"] - c["start_ns"] >= SLOW for c in driver_calls(trial))
    # Compare the Python call interval at identical offsets in both runs.
    during = None
    if call["end_ns"] <= max(client[-1]["ack_ns"] for client in clients):
        during = counts(trial, snapshots, call["start_ns"], call["end_ns"])
    pending = sum(at < target and req["ack_ns"] >= start for client in clients
                  for req in client for at, _, _ in req["events"])
    changes = page_changes(trial["storage"])
    return {
        **post, "during": during, "pending": pending, "max_gap_ms": gap / MS, "slow_writes": slow_writes,
        "marker": any(clean and a < stop and b > start for a, b, clean, _ in changes),
        "duration_ms": (timer["end_ns"] - timer["start_ns"]) / MS,
        "late_ms": (timer["start_ns"] - start) / MS,
        "wait_pct": 100 * post["extension_waits"] / post["polls"],
        "p95_ms": latency["p95_ms"], "run_p95_ms": run["p95_ms"],
    }


def matched_trials(report):
    trials = iter(report["trials"])
    for rate, index, order in assignments(report["pairs_per_rate"], cursor_study=report.get("cursor_study", False)):
        pair = {}
        for arm in order:
            trial = next(trials, None)
            if not trial or (trial["rate"], trial["round"], trial["timer"]["arm"]) != (rate, index, arm):
                raise ValueError("Incomplete or misordered timed sync pair")
            pair[arm] = trial
        check_pair(pair["sync"], pair["control"])
        yield rate, index, pair
    if next(trials, None) is not None:
        raise ValueError("Unpaired trial")


def comparisons(report):
    for rate, index, pair in matched_trials(report):
        _, ends = schedule(STEPS, 1000, rate, cycles=CYCLES)
        call = pair["sync"]["timer"]
        yield {"rate": rate, "round": index,
               "overlap": storage_overlap(pair["sync"], call["start_ns"], call["end_ns"]),
               **{arm: window(trial, ends, call) for arm, trial in pair.items()}}


def read_report(path):
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        return json.load(stream)


def sampler_comparison(baseline, separate):
    old, new = read_report(baseline), read_report(separate)
    # The original report predates the worker option.
    if old.get("storage_sampler", "inline") != "inline" or new.get("storage_sampler") != "separate":
        raise ValueError("Expected an inline baseline and a separate storage replay")
    for key in ("policy", "steps", "cycles", "clients", "growth_bytes", "wait_ms", "pairs_per_rate"):
        if old[key] != new[key]:
            raise ValueError(f"Sampler workloads differ for {key}")
    for left, right in zip(old["trials"], new["trials"], strict=True):
        if left["storage"]["max_wal_bytes"] != right["storage"]["max_wal_bytes"]:
            raise ValueError("Different WAL limits")
        check_pair(left, right)
    return list(comparisons(old)), list(comparisons(new))


def describe(pairs):
    for metric in ("pending", "max_gap_ms", "wait_pct", "p95_ms", "run_p95_ms"):
        sync = [p["sync"][metric] for p in pairs]
        control = [p["control"][metric] for p in pairs]
        deltas = [s - c for s, c in zip(sync, control)]
        print(f"  {metric} medians {median(sync):.2f} / {median(control):.2f}, "
              f"paired change {median(deltas):+.2f}, higher in {sum(d > 0 for d in deltas)}/{len(pairs)}")
    covered = [p for p in pairs if p["sync"]["during"] and p["control"]["during"]]
    for arm in ("sync", "control"):
        windows = [p[arm] for p in pairs]
        slow = sum(w["queue_samples"] > 0 for w in windows)
        direct = sum(p[arm]["during"]["queue_samples"] > 0 for p in covered)
        print(f"  {arm} slow writes in {sum(w['slow_writes'] > 0 for w in windows)}/{len(pairs)} windows, "
              f"{sum(w['slow_writes'] for w in windows)} total, slow queues {slow}/{len(pairs)}, "
              f"{direct}/{len(covered)} queues within matched call offsets, "
              f"{sum(w['extension_waits'] for w in windows)}/{sum(w['polls'] for w in windows)} extend polls, "
              f"{sum(w['marker'] for w in windows)} windows with a clean marker")


def compare(report):
    rows = list(comparisons(report))
    for rate in sorted({p["rate"] for p in rows}):
        pairs = [p for p in rows if p["rate"] == rate]
        durations = [p["sync"]["duration_ms"] for p in pairs]
        print(f"{rate} spans/s, sync / control, calls {min(durations):.1f}–{max(durations):.1f} ms")
        describe(pairs)
        clean = [p for p in pairs if not p["control"]["marker"]]
        if 0 < len(clean) < len(pairs):
            print("  Excluding possible control writeback")
            describe(clean)
        idle = [p for p in pairs if not p["control"]["pending"] and not p["sync"]["pending"]]
        if idle:
            changes = [p["sync"]["p95_ms"] - p["control"]["p95_ms"] for p in idle]
            print(f"  No prior backlog in either trial: {len(idle)} pairs, median p95 change {median(changes):+.2f} ms")
    trials = report["trials"]
    print("Checkpoints logged", sum(len(t["storage"]["checkpoints"]) for t in trials))
    print("Verified spans", sum(t["verified_spans"] for t in trials))
    print("Maximum timer delay (ms)", round(max(p[arm]["late_ms"] for p in rows for arm in ("sync", "control")), 2))


def compare_samplers(baseline, separate):
    for label, rows in zip(("Inline", "Separate"), sampler_comparison(baseline, separate), strict=True):
        for rate in RATES:
            pairs = [p for p in rows if p["rate"] == rate]
            print(f"{label}, {rate} spans/s, sync / control")
            describe(pairs)
            overlaps = [p["overlap"] for p in pairs]
            print(f"  During sync: {sum(w['reads'] for w in overlaps)} storage queries ≥50 ms, "
                  f"{sum(w['polls'] for w in overlaps)} concurrent polls, "
                  f"{sum(w['waits'] for w in overlaps)} with extension waits")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    parser.add_argument("--baseline", help="compare separate storage polling with this inline report")
    args = parser.parse_args()
    if args.baseline:
        compare_samplers(args.baseline, args.report)
    else:
        compare(read_report(args.report))
