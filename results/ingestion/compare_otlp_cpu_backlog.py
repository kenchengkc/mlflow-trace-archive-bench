"""Account for the extra queue growth from two to three busy CPU workers at 680 spans/s."""
import argparse
from itertools import product
from pathlib import Path
from statistics import mean, median

from bench.ingestion.otlp_cpu import RATE, SWEEP_ORDERS
from bench.ingestion.otlp_saturation import schedule
from bench.ingestion.otlp_timed_sync import CYCLES, STEPS
from results.ingestion.compare_otlp_closes import write_csv
from results.ingestion.compare_otlp_cpu import analyze
from results.ingestion.compare_otlp_recovery import MS, active_polls
from results.ingestion.compare_otlp_timed_sync import read_report


def window_counts(trial, ends):
    """Count releases and starts separately. Clip occupied client time at both boundaries."""
    start, end = ends[0] * MS, ends[-1] * MS
    released_spans = started_spans = 0
    starts = completed = occupied_ns = sql_calls = 0
    for client in trial["clients"]:
        for req in client:
            size = len(req["events"])
            left, right = req["start_ns"], req["ack_ns"]
            if start <= req["ready_ms"] * MS < end:
                released_spans += size
            if start <= left < end:
                starts += 1
                started_spans += size
            completed += start <= right < end
            occupied_ns += max(0, min(right, end) - max(left, start))
            # Match the request cohort used for service_times, including late replies.
            if ends[0] <= req["events"][0][0] < ends[-1]:
                sql_calls += req["server"]["calls"]
    if released_spans - started_spans != trial["queue_growth"]:
        raise ValueError("Releases minus starts disagree with queue growth")
    polls = active_polls(trial, start, end)
    writes = sum(any(event == "ClientWrite" for _, event in active) for active in polls)
    io = sum(any(kind == "IO" for kind, _ in active) for active in polls)
    locks = sum(any(kind in ("Lock", "LWLock") for kind, _ in active) for active in polls)
    return {
        "released_spans": released_spans, "started_spans": started_spans, "starts": starts,
        "completed": completed, "sql_calls": sql_calls, "queue_p95_ms": trial["queue_p95_ms"],
        "occupied_pct": 100 * occupied_ns / (len(trial["clients"]) * (end - start)),
        "client_write_polls": writes, "write_polls_per_100": 100 * writes / completed if completed else None,
        "io_pct": 100 * io / len(polls), "lock_pct": 100 * locks / len(polls),
    }


def compare(two, three):
    if two["released_spans"] != three["released_spans"]:
        raise ValueError("Paired trials released different span counts")

    def change(key):
        return three[key] - two[key]

    return {
        "schedule": two["schedule"], "tracking": two["tracking"],
        **{f"{key}_{n}": row[key] for n, row in ((2, two), (3, three)) for key in (
            "released_spans", "started_spans", "starts", "completed", "occupied_pct", "queue_growth",
            "queue_p95_ms", "p95_ms", "p95_blocked_ms", "busy_ms", "budget_ms", "sql_calls",
            "polls", "client_write_polls", "client_write_pct", "write_polls_per_100", "nonclient_wait_pct",
            "io_pct", "lock_pct", "extension_pct", "pg_upsert_us")},
        "extra_queue_growth": change("queue_growth"), "extra_queue_p95_ms": change("queue_p95_ms"),
        "extra_p95_ms": change("p95_ms"), "extra_p95_blocked_ms": change("p95_blocked_ms"),
        "extra_busy_ms": change("busy_ms"), "extra_server_ms": change("server_ms"),
        "extra_driver_ms": change("driver_ms"), "extra_sql_ms": change("sql_ms"),
        "extra_fetch_ms": change("fetch_ms"),
        "extra_other_driver_ms": change("driver_ms") - change("sql_ms") - change("fetch_ms"),
        "extra_other_server_ms": change("server_ms") - change("driver_ms"),
        "extra_client_ms": change("busy_ms") - change("server_ms"),
        "client_write_change_pp": change("client_write_pct"),
    }


def breakdown(report):
    if not report.get("sweep"):
        raise ValueError("Expected a CPU worker sweep")
    _, ends = schedule(STEPS, 1000, RATE, cycles=CYCLES)
    trials = {}
    # Validate the full sweep before selecting the two levels, independent of run order.
    for row, trial in zip(analyze(report), report["trials"], strict=True):
        n = row["active_workers"]
        if n in (2, 3):
            trials[row["schedule"], row["tracking"], n] = {**row, **window_counts(trial, ends)}
    return [compare(trials[i, setting, 2], trials[i, setting, 3])
            for i, setting in product(range(1, len(SWEEP_ORDERS) + 1), ("on", "off"))]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = read_report(args.report)
    pairs = breakdown(report)
    if args.output:
        write_csv(pairs, args.output)
    selected = [t for t in report["trials"] if t["active_workers"] in (2, 3)]
    print(f"Checked recorded readback and totals for {sum(t['verified_spans'] for t in selected)} spans"
          f" in {sum(t['requests'] for t in selected)} requests")
    print("Three minus two workers, times in ms and ClientWrite in percentage points")
    print("Schedule Tracking  Extra spans  Queue p95  Busy ms  Server ms  Driver ms  ClientWrite pp")
    for p in pairs:
        print("{schedule:8} {tracking:>8} {extra_queue_growth:+12} {extra_queue_p95_ms:+10.1f}"
              " {extra_busy_ms:+8.2f} {extra_server_ms:+10.2f} {extra_driver_ms:+10.2f}"
              " {client_write_change_pp:+15.2f}".format(**p))
    print("Change in milliseconds per request")
    for key in ("extra_busy_ms", "extra_server_ms", "extra_driver_ms", "extra_sql_ms", "extra_fetch_ms",
                "extra_other_driver_ms", "extra_other_server_ms", "extra_client_ms"):
        values = [p[key] for p in pairs]
        print(f"  {key} mean {mean(values):+.3f}, median {median(values):+.3f}")
