"""Compare utility tracking on and off without delaying any cursor closes."""
import argparse
from pathlib import Path
from statistics import median

from bench.ingestion.otlp_arrivals import _p95
from bench.ingestion.otlp_profile import MIN_CALL_NS
from bench.ingestion.otlp_saturation import CLIENTS, GROWTH_BYTES, WAIT_MS, measure, schedule
from bench.ingestion.otlp_timed_sync import (
    CYCLES, LEAD_CYCLES, STEPS, assignments, check_utility, utility_cases,
)
from results.ingestion.compare_otlp_closes import (
    close_calls, close_row, extension_pids, sync_overlap, write_csv,
)
from results.ingestion.compare_otlp_p95 import check_readback
from results.ingestion.compare_otlp_timed_sync import check_pair, read_report
from results.ingestion.compare_otlp_waits import MS, SLOW


def checked_metrics(trial, ends):
    check_readback(trial)
    stats = trial["postgres_stats"]
    if stats["upsert_rows"] != trial["verified_spans"]:
        raise ValueError("Readback and PostgreSQL upsert counts differ")
    clients = trial["clients"]
    metrics = measure(clients, ends)
    if any(metrics[key] != trial[key] for key in metrics):
        raise ValueError("Stored ingestion metrics differ from the request timings")
    return metrics


def summarize_trial(trial, enabled, ends):
    metrics = checked_metrics(trial, ends)
    stats = trial["postgres_stats"]
    clients = trial["clients"]
    timer = trial["timer"]
    start = timer["target_ms"] * MS
    if ("lead_ms" in timer or timer["target_ms"] != ends[LEAD_CYCLES - 1]
            or not start <= timer["start_ns"] <= timer["end_ns"] <= max(c[-1]["ack_ns"] for c in clients)):
        raise ValueError("Expected an uninterrupted replay with a cycle seven timer")

    named = []
    slow = []
    overlaps = 0
    extensions = extension_pids(trial)
    for call in close_calls(trial):
        if call["kind"] != "named_cursor":
            continue
        named.append(call["duration_ns"])
        overlaps += bool(sync_overlap(timer, call["start_ns"], call["end_ns"]))
        if call["duration_ns"] >= MIN_CALL_NS:
            slow.append({"tracking": stats["track_utility"], **close_row(trial, call, extensions, timer)})
    check_utility(stats, enabled, len(named))
    row = {
        "pair": trial["round"] + 1, "arm": timer["arm"], "tracking": stats["track_utility"],
        "sync_ms": (timer["end_ns"] - timer["start_ns"]) / MS if timer["arm"] == "sync" else 0,
        **{k: metrics[k] for k in ("p95_ms", "spans_per_second", "acknowledged_spans", "measured_spans",
                                  "requests", "queue_growth", "saturated")},
        "named_closes": len(named), "close_p95_ms": _p95(named), "max_close_ms": max(named) / MS,
        "overlapping_sync": overlaps, "closes_ge10ms": len(slow),
        "stalls_ge50ms": sum(ns >= SLOW for ns in named),
        "close_calls": stats["close_calls"], "close_statements": stats["close_statements"],
        "verified_spans": trial["verified_spans"],
    }
    return row, slow


def analyze(report):
    expected = {"policy": "hybrid", "clients": CLIENTS, "steps": STEPS, "cycles": CYCLES,
                "growth_bytes": GROWTH_BYTES, "wait_ms": WAIT_MS, "storage_sampler": "separate",
                "compare_utility": True, "cursor_study": True, "close_lead_ms": None}
    if any(report.get(k) != v for k, v in expected.items()):
        raise ValueError("Expected the 680 spans/s --compare-utility replay")
    _, ends = schedule(STEPS, 1000, 680, cycles=CYCLES)
    trials = iter(report["trials"])
    rows, slow = [], []
    for rate, index, order in assignments(report["pairs_per_rate"], cursor_study=True):
        reference = None
        for arm, enabled in utility_cases(index, order):
            trial = next(trials, None)
            if not trial or (trial["rate"], trial["round"], trial["timer"]["arm"]) != (rate, index, arm):
                raise ValueError("Incomplete or misordered utility comparison")
            if reference is None:
                reference = trial
            else:
                check_pair(reference, trial)
            row, calls = summarize_trial(trial, enabled, ends)
            rows.append(row)
            slow.extend(calls)
    if not rows or next(trials, None) is not None:
        raise ValueError("Expected complete four-trial blocks")
    return rows, slow


def describe(rows):
    for arm in ("control", "sync"):
        groups = {mode: [r for r in rows if r["arm"] == arm and r["tracking"] == mode]
                  for mode in ("on", "off")}
        print(arm)
        for key in ("p95_ms", "spans_per_second", "close_p95_ms"):
            on, off = ([r[key] for r in group] for group in groups.values())
            delta = [a - b for a, b in zip(on, off, strict=True)]
            print(f"  {key}: median on/off {median(on):.6f}/{median(off):.6f},"
                  f" paired change {median(delta):+.6f}, higher in {sum(d > 0 for d in delta)}/{len(delta)}")
        for mode, group in groups.items():
            print(f"  {mode}: {sum(r['stalls_ge50ms'] for r in group)} stalls >=50 ms in"
                  f" {sum(r['named_closes'] for r in group)} named closes,"
                  f" {sum(r['overlapping_sync'] for r in group)} overlapping sync")
    print(f"Verified {sum(r['verified_spans'] for r in rows)} spans in {sum(r['requests'] for r in rows)} requests")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", nargs="+")
    parser.add_argument("--output", type=Path, help="one row per trial in execution order")
    parser.add_argument("--closes", type=Path, help="individual named cursor closes lasting at least 10 ms")
    args = parser.parse_args()
    rows, slow = [], []
    for run, path in enumerate(args.reports, 1):
        trials, calls = analyze(read_report(path))
        print(f"Run {run}")
        describe(trials)
        rows.extend({"run": run, **trial} for trial in trials)
        slow.extend({"run": run, **call} for call in calls)
    if args.output:
        write_csv(rows, args.output)
    if args.closes:
        write_csv(slow, args.closes)
