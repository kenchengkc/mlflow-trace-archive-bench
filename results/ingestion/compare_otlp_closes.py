"""Compare individual psycopg2 cursor closes with PostgreSQL activity and Python GC."""
import argparse
from collections import Counter
import csv
from pathlib import Path
from statistics import median

from bench.ingestion.otlp_hybrid_phases import request_times
from bench.ingestion.otlp_profile import MIN_CALL_NS
from bench.ingestion.otlp_waits import correlate
from results.ingestion.compare_otlp_backlog import gc_overlap
from results.ingestion.compare_otlp_p95 import check_readback
from results.ingestion.compare_otlp_timed_sync import check_pair, matched_trials, read_report
from results.ingestion.compare_otlp_waits import EXTENSION, MS, SLOW


def close_calls(trial):
    """Match each close to its parent request in the driver's recorded order."""
    calls = iter(correlate(trial))
    for client, requests in enumerate(trial["clients"], 1):
        for request, req in enumerate(requests, 1):
            request_times(req, profiled=True)
            server = req["server"]
            count = total = 0
            for _ in server["driver_calls"]:
                call = next(calls)
                if call["phase"] != "close":
                    continue
                total += call["duration_ns"]
                count += 1
                yield {**call, "client": client, "request": request, "close": count}
            if not count or total != server["close_ns"]:
                raise ValueError("Individual cursor closes do not match the request total")


def sync_overlap(timer, start, end):
    if timer["arm"] == "control":
        return 0
    return max(0, min(end, timer["end_ns"]) - max(start, timer["start_ns"]))


def extension_pids(trial):
    return {a: {pid for pid, state, _, event, *_ in samples if state == "active" and event in EXTENSION}
            for a, _, samples in trial["polls"]}


def close_row(trial, call, extensions, window):
    """Count only complete same-backend polls. Keep other writers' waits separate."""
    start, end = call["start_ns"], call["end_ns"]
    timer = trial["timer"]
    active = idle = peer = during = 0
    waits = Counter()
    for a, b, state, _, event, _, _, is_close in call["matches"]:
        if not is_close:
            continue
        if state == "active":
            active += 1
            if event:
                waits[event] += 1
            if window["start_ns"] <= a <= b <= window["end_ns"]:
                during += 1
            if extensions[a] - {call["pid"]}:
                peer += 1
        elif state == "idle in transaction" and event == "ClientRead":
            idle += 1
    return {
        "pair": trial["round"] + 1, "arm": timer["arm"],
        "client": call["client"], "request": call["request"], "close": call["close"],
        "kind": call["kind"], "pid": call["pid"], "start_ms": (start - timer["target_ms"] * MS) / MS,
        "duration_ms": call["duration_ns"] / MS, "thread_cpu_ms": call["cpu_ns"] / MS,
        "sync_ms": sync_overlap(timer, start, end) / MS,
        "gc_ms": gc_overlap(trial["gc"], start, end) / MS, "full_gc_ms": call["gc2_ns"] / MS,
        "window_end_delta_ms": (end - window["end_ns"]) / MS,
        "polls": len(call["matches"]), "active_close": active, "active_in_window": during,
        "active_with_peer_extension": peer, "active_waits": waits.total(),
        "wait_events": " ".join(f"{k}={n}" for k, n in sorted(waits.items())), "idle_client_read": idle,
    }


def original_bounds(trial):
    """Bound old aggregate close time using only the enclosing server interval."""
    for client, requests in enumerate(trial["clients"], 1):
        for request, req in enumerate(requests, 1):
            server = req["server"]
            total = server["close_ns"]
            if total < SLOW:
                continue
            request_times(req, profiled=True)
            start, end = server["entry_ns"], server["response_ns"]
            outside = end - start - sync_overlap(trial["timer"], start, end)
            gc = gc_overlap(trial["gc"], start, end)
            yield client, request, total / MS, max(0, total - outside) / MS, min(total, gc) / MS


def write_csv(rows, path):
    with path.open("w", encoding="utf-8", newline="") as stream:
        if rows:
            writer = csv.DictWriter(stream, fieldnames=rows[0], lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)


def analyze(report, original=None):
    if not report.get("cursor_study") or report.get("storage_sampler") != "separate":
        raise ValueError("Expected a timed sync replay with --cursor-study")
    baseline = {}
    if original:
        baseline = {(i, arm): t for rate, i, pair in matched_trials(original) if rate == 680
                    for arm, t in pair.items()}
    totals = Counter()
    durations = {"buffered": [], "named_cursor": []}
    overlapping = {"sync": [], "control": []}
    rows = []
    if original:
        print("Original >=50 ms request totals (ms): pair, arm, client, request, total, min sync, max GC, replay total")
    for _, i, pair in matched_trials(report):
        window = pair["sync"]["timer"]
        for arm, trial in pair.items():
            if window["end_ns"] > max(c[-1]["ack_ns"] for c in trial["clients"]):
                raise ValueError("Matched sync window extends beyond the replay")
            check_readback(trial)
            if trial["verified_spans"] != trial["postgres_stats"]["upsert_rows"]:
                raise ValueError("Readback and PostgreSQL row counts differ")
            if original:
                if (i, arm) not in baseline:
                    raise ValueError("Missing matching original trial")
                ref = baseline[i, arm]
                check_pair(ref, trial)
                for client, req, total, sync, gc in original_bounds(ref):
                    replay = trial["clients"][client - 1][req - 1]["server"]["close_ns"] / MS
                    print(f"{i + 1} {arm} {client} {req} {total:.6f} {sync:.6f} {gc:.6f} {replay:.6f}")
            extensions = extension_pids(trial)
            totals["spans"] += trial["verified_spans"]
            totals["requests"] += sum(map(len, trial["clients"]))
            for call in close_calls(trial):
                duration = call["duration_ns"]
                durations[call["kind"]].append(duration)
                if call["kind"] == "named_cursor" and sync_overlap(window, call["start_ns"], call["end_ns"]):
                    overlapping[arm].append(duration)
                if duration >= MIN_CALL_NS:
                    rows.append(close_row(trial, call, extensions, window))
    print(f"Verified {totals['spans']} spans in {totals['requests']} requests")
    for kind, times in durations.items():
        print(f"{kind}: {len(times)} closes, median {median(times) / MS:.6f} ms, max {max(times) / MS:.6f} ms")
    for arm in ("sync", "control"):
        slow = [r for r in rows if r["arm"] == arm and r["duration_ms"] >= SLOW / MS]
        times = overlapping[arm]
        print(f"{arm}: {len(times)} named closes overlapping matched windows,"
              f" longest {max(times, default=0) / MS:.6f} ms")
        print(f"{arm}: {len(slow)} closes >=50 ms, {sum(r['active_close'] for r in slow)} active CLOSE polls,"
              f" {sum(r['active_waits'] for r in slow)} with a wait event,"
              f" {sum(r['idle_client_read'] for r in slow)} idle ClientRead polls")
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    parser.add_argument("--original", help="check schedules and bound the earlier aggregate measurements")
    parser.add_argument("--output", type=Path, help="CSV of individual closes lasting at least 10 ms")
    args = parser.parse_args()
    rows = analyze(read_report(args.report), read_report(args.original) if args.original else None)
    if args.output:
        write_csv(rows, args.output)
