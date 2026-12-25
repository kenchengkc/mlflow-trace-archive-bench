"""Follow the client queue, service time and host activity through the 680 spans/s replays."""
import argparse
from itertools import groupby, pairwise
from math import fsum, isclose
from pathlib import Path
from statistics import mean, median

from bench.ingestion.otlp_hybrid_phases import service_times
from bench.ingestion.otlp_saturation import schedule
from bench.ingestion.otlp_timed_sync import CYCLES, LEAD_CYCLES, STEPS
from bench.ingestion.otlp_waits import correlate
from results.ingestion.compare_otlp_closes import write_csv
from results.ingestion.compare_otlp_p95 import decompose, ranked_span
from results.ingestion.compare_otlp_timed_sync import check_pair, read_report
from results.ingestion.compare_otlp_utility import analyze as check_utility_replay
from results.ingestion.compare_otlp_waits import EXTENSION, MS


def active_polls(trial, start_ns, end_ns):
    """Keep complete polls, including those with no active backend."""
    return [[(kind, event) for _, state, kind, event, *_ in rows if state == "active"]
            for a, b, rows in trial["polls"] if start_ns <= a <= b <= end_ns]


def activity(trial, start_ms, end_ms):
    """Use complete polls and host counter intervals inside the scheduled window."""
    start, end = start_ms * MS, end_ms * MS
    host = [s for s in trial["host"] if start <= s["ns"] < end]
    polls = active_polls(trial, start, end)
    if len(host) < 2 or not polls:
        raise ValueError("Missing host or PostgreSQL coverage")

    def delta(key):
        return host[-1][key] - host[0][key]

    # A backend can join or leave between readings. Only charge observed increments.
    backend = 0
    for a, b in pairwise(host):
        previous = dict(a["backends"])
        backend += fsum(cpu - previous[pid] for pid, cpu in b["backends"] if pid in previous)
    seconds = delta("ns") / 1e9
    # macOS reports CPU ticks in batches. Drop floating-point noise from subtracting
    # cumulative seconds before comparing fully busy intervals with their total.
    total, busy = (round(delta(k), 6) for k in ("total_s", "busy_s"))
    if seconds <= 0 or not 0 <= busy <= total or total <= 0:
        raise ValueError("Invalid host counter interval")

    extension = waits = client_write = 0
    for active in polls:
        extension += any(event in EXTENSION for _, event in active)
        waits += any(event and kind != "Client" for kind, event in active)
        client_write += any(event == "ClientWrite" for _, event in active)
    return {
        "cpu_pct": 100 * busy / total, "host_cpu_seconds": total,
        "replay_cores": delta("process_s") / seconds, "backend_cores": backend / seconds,
        "host_seconds": seconds, "write_mib_s": delta("write_bytes") / 2**20 / seconds,
        "polls": len(polls), "extension_pct": 100 * extension / len(polls),
        "nonclient_wait_pct": 100 * waits / len(polls), "client_write_pct": 100 * client_write / len(polls),
    }


def slow_fetches(calls, start_ms, end_ms):
    """Count recorded named fetches (at least 10 ms) and same-backend observations."""
    fetches = covered = writing = 0
    for call in calls:
        if (call["phase"] != "fetch" or call["kind"] != "named_cursor"
                or not start_ms * MS <= call["start_ns"] < end_ms * MS):
            continue
        fetches += 1
        covered += bool(call["matches"])
        writing += any(state == "active" and event == "ClientWrite"
                       for _, _, state, _, event, *_ in call["matches"])
    return {"slow_fetches": fetches, "sampled_fetches": covered, "client_write_fetches": writing}


def timing(trial, ends):
    """Use the same arrivals as end-to-end p95, even if replies arrive during drain."""
    clients = trial["clients"]
    service = service_times(clients, ends, profiled=True)
    parts = trial["service_ms"]
    # Python 3.12 changed float summation. Allow rounding below one nanosecond.
    if (service["blocked_share"] != trial["blocked_share"]
            or any(not isclose(parts[k], v, rel_tol=0, abs_tol=1e-9) for k, v in service["service_ms"].items())):
        raise ValueError("Stored service times differ from request timings")
    latency, client, index, at, _, _ = ranked_span(clients, ends[0], window_ms=ends[-1] - ends[0])
    if latency / MS != trial["p95_ms"]:
        raise ValueError("Selected span does not match p95")
    p95 = decompose(clients[client], index, at)
    servers = [r["server"] for requests in clients for r in requests
               if ends[0] <= r["events"][0][0] < ends[-1]]
    return {
        "p95_blocked_ms": p95["blocked_ms"], "p95_server_ms": p95["server_ms"],
        "p95_other_ms": p95["other_ms"], "blocked_pct": service["blocked_share"] * 100,
        "busy_ms": parts["busy"], "budget_ms": parts["budget"],
        "server_ms": parts["driver"] + parts["server_other"], "driver_ms": parts["driver"],
        "sql_ms": mean(s["sql_ns"] for s in servers) / MS, "fetch_ms": mean(s["fetch_ns"] for s in servers) / MS,
        "pg_upsert_us": trial["postgres_stats"]["upsert_ms"] * 1000 / trial["verified_spans"],
    }


def analyze(report, run, references):
    checked, _ = check_utility_replay(report)
    _, ends = schedule(STEPS, 1000, 680, cycles=CYCLES)
    trials, cycles = [], []
    for number, (trial, summary) in enumerate(zip(report["trials"], checked, strict=True), 1):
        seed = trial["round"] % 3
        check_pair(references.setdefault(seed, trial), trial)
        keys = {"run": run, "trial": number, "schedule": seed + 1, "block": summary["pair"],
                "arm": summary["arm"], "tracking": summary["tracking"]}
        trials.append({
            **keys, **{k: summary[k] for k in ("saturated", "p95_ms", "spans_per_second", "queue_growth",
                                               "requests", "verified_spans")},
            "queue_before_timer": trial["queue_depths"][LEAD_CYCLES - 1],
            **timing(trial, ends), **activity(trial, ends[0], ends[-1]),
            **slow_fetches(correlate(trial), ends[0], ends[-1]),
        })
        # Match current host activity to work dispatched now, even if it was queued in a prior cycle.
        for cycle, (start, end) in enumerate(pairwise([0, *ends]), 1):
            busy = [r["ack_ns"] - r["start_ns"] for client in trial["clients"] for r in client
                    if start * MS <= r["start_ns"] < end * MS]
            cycles.append({**keys, "cycle": cycle, "queue_depth": trial["queue_depths"][cycle - 1],
                           "dispatches": len(busy), "dispatch_busy_ms": mean(busy) / MS if busy else None,
                           **activity(trial, start, end)})
    return trials, cycles


def matched_changes(rows):
    """Give each arrival schedule, sync condition and tracking setting one vote."""
    def key(row):
        return row["schedule"], row["arm"], row["tracking"]

    for _, group in groupby(sorted(rows, key=key), key=key):
        trials = list(group)
        early = [r for r in trials if r["saturated"]]
        late = [r for r in trials if not r["saturated"]]
        if early and late:
            yield {k: median(r[k] for r in late) - median(r[k] for r in early)
                   for k in ("server_ms", "driver_ms", "cpu_pct", "client_write_pct", "extension_pct")}


def describe(rows):
    for saturated in (True, False):
        group = [r for r in rows if r["saturated"] == saturated]
        if not group:
            continue
        print(f"Run {group[0]['run']}, saturated={saturated}, {len(group)} trials")
        for key in ("p95_ms", "p95_blocked_ms", "queue_growth", "queue_before_timer", "busy_ms", "budget_ms",
                    "server_ms", "driver_ms", "fetch_ms", "client_write_pct", "extension_pct", "nonclient_wait_pct",
                    "cpu_pct", "replay_cores", "backend_cores", "write_mib_s"):
            print(f"  {key} median {median(r[key] for r in group):.3f}")
        print(f"  {sum(r['client_write_fetches'] for r in group)} of {sum(r['slow_fetches'] for r in group)}"
              " slow fetches sampled in ClientWrite")
    changes = list(matched_changes(rows))
    if changes:
        for key in changes[0]:
            print(f"  {key} lower below saturation in {sum(c[key] < 0 for c in changes)}/{len(changes)} groups")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", nargs="+", help="utility replays in recording order")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--cycles", type=Path)
    args = parser.parse_args()
    rows, cycles, references = [], [], {}
    for run, path in enumerate(args.reports, 1):
        trials, windows = analyze(read_report(path), run, references)
        describe(trials)
        rows.extend(trials)
        cycles.extend(windows)
    print(f"Verified {sum(r['verified_spans'] for r in rows)} spans in {sum(r['requests'] for r in rows)} requests")
    if args.output:
        write_csv(rows, args.output)
    if args.cycles:
        write_csv(cycles, args.cycles)
