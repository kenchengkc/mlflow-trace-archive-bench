"""Compare one prespecified PostgreSQL CLOSE in each paired 680 spans/s replay."""
import argparse
from collections import Counter
from pathlib import Path
from statistics import median

from bench.ingestion.otlp_sampler import POLL_NS
from results.ingestion.compare_otlp_backlog import gc_overlap
from results.ingestion.compare_otlp_closes import close_calls, close_row, extension_pids, write_csv
from results.ingestion.compare_otlp_p95 import check_readback
from results.ingestion.compare_otlp_timed_sync import matched_trials, read_report
from results.ingestion.compare_otlp_waits import MS, SLOW


def selected_close(trial):
    """Reconcile all request timers, including calls shorter than a single poll."""
    client = trial["clients"][0]
    boundary = trial["timer"]["target_ms"]
    request = next(i for i, req in enumerate(client, 1) if req["ready_ms"] > boundary)
    if not client[request - 1]["server"].get("target_close"):
        raise ValueError("Expected the first client 1 request after the cycle boundary")
    targets = [c for c in close_calls(trial) if c["client"] == 1 and c["request"] == request
               and c["kind"] == "named_cursor"]
    if len(targets) != 1 or targets[0]["pid"] != trial["timer"]["server_close"]["pid"]:
        raise ValueError("Expected one named close on the measured backend")
    return targets[0]


def peer_extending(polls, start, pid):
    """Look for the same file writer on both sides of entry, even for very short closes."""
    before = after = set()
    for a, b, rows in polls:
        if a < start - 2 * POLL_NS:
            continue
        if b > start + 2 * POLL_NS:
            break
        writers = {p for p, state, _, event, *_ in rows
                   if p != pid and state == "active" and event == "DataFileExtend"}
        if b <= start:
            before = writers
        elif a >= start:
            after = writers
            break
    return bool(before & after)


def measurement(trial, call):
    timer = trial["timer"]
    server = timer["server_close"]
    # PostgreSQL timestamps and wall_duration_ns are offsets on the wall clock.
    # Driver timestamps and the scheduled lead use the monotonic clock.
    start, end = server["start_ns"], server["end_ns"]
    driver_start = call["start_ns"] - timer["start_ns"]
    driver_end = call["end_ns"] - timer["start_ns"]
    execution = server["execution_ms"]
    if (driver_start < timer["lead_ms"] * MS or start < driver_start - MS or end > driver_end + MS
            or end <= start or (execution is not None and not 0 <= execution <= (end - start + 1000) / MS)):
        raise ValueError("Inconsistent trigger, driver or PostgreSQL timing")
    is_sync = timer["arm"] == "sync"
    duration = timer["wall_duration_ns"] if is_sync else 0
    overlap = max(0, min(duration, end) - start)
    if not is_sync:
        coverage = "control"
    elif not overlap:
        coverage = "missed"
    else:
        coverage = "full" if overlap == end - start else "partial"
    row = close_row(trial, call, extension_pids(trial), timer)
    deadline = timer["start_ns"] + timer["lead_ms"] * MS
    return {
        "lead_ms": timer["lead_ms"], "utility_tracking": "off" if execution is None else "on",
        "pair": row["pair"], "arm": row["arm"], "client": row["client"],
        "request": row["request"], "close": row["close"], "pid": row["pid"],
        "sync_ms": duration / MS, "driver_start_ms": driver_start / MS,
        "pg_start_ms": start / MS, "overlap_ms": overlap / MS, "coverage": coverage,
        "driver_ms": row["duration_ms"], "pg_ms": (end - start) / MS, "execution_ms": execution,
        "late_gc_ms": gc_overlap(trial["gc"], deadline, call["start_ns"]) / MS,
        "peer_extension_at_entry": peer_extending(trial["polls"], call["start_ns"], call["pid"]),
        **{key: row[key] for key in ("gc_ms", "thread_cpu_ms", "polls", "active_close", "active_waits",
                                    "wait_events", "active_with_peer_extension", "idle_client_read")},
    }


def checked_measurement(report, trial):
    lead = report.get("close_lead_ms")
    if not (lead and report.get("cursor_study") and report["storage_sampler"] == "separate"):
        raise ValueError("Expected a targeted cursor replay with --close-lead-ms")
    check_readback(trial)
    if trial["verified_spans"] != trial["postgres_stats"]["upsert_rows"]:
        raise ValueError("Readback and PostgreSQL row counts differ")
    if trial["timer"]["lead_ms"] != lead:
        raise ValueError("Different close lead times")
    if (trial["timer"]["server_close"]["execution_ms"] is None) != report.get("skip_close_stats", False):
        raise ValueError("Unexpected utility tracking setting")
    call = selected_close(trial)
    return measurement(trial, call), call


def analyze(report):
    pairs = []
    for _, _, trials in matched_trials(report):
        pair = {arm: checked_measurement(report, trial)[0] for arm, trial in trials.items()}
        if any(pair["sync"][key] != pair["control"][key] for key in ("client", "request", "close")):
            raise ValueError("Paired cursor identities differ")
        pairs.append(pair)
    return pairs


def describe(pairs):
    lead = pairs[0]["sync"]["lead_ms"]
    coverage = Counter(p["sync"]["coverage"] for p in pairs)
    tracking = pairs[0]["sync"]["utility_tracking"]
    print(f"{lead} ms lead, utility tracking {tracking}, {len(pairs)} pairs: {dict(coverage)}")
    for key in ("driver_ms", "pg_ms", "execution_ms"):
        if key == "execution_ms" and tracking == "off":
            continue
        sync = [p["sync"][key] for p in pairs]
        control = [p["control"][key] for p in pairs]
        diff = [a - b for a, b in zip(sync, control, strict=True)]
        print(f"  {key} medians sync/control {median(sync):.6f}/{median(control):.6f},"
              f" paired change {median(diff):+.6f}, higher in {sum(x > 0 for x in diff)}/{len(pairs)},"
              f" >=50 ms {sum(x * MS >= SLOW for x in sync)}/{sum(x * MS >= SLOW for x in control)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", nargs="+")
    parser.add_argument("--output", type=Path, help="CSV with one row per targeted close, including misses")
    args = parser.parse_args()
    rows = []
    for path in args.reports:
        pairs = analyze(read_report(path))
        describe(pairs)
        rows.extend(row for pair in pairs for row in pair.values())
    if args.output:
        write_csv(rows, args.output)
