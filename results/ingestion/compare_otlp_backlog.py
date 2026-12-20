"""Trace the earlier requests holding up the 680 spans/s p95 batch on each client."""
import argparse
from collections import Counter
import csv
from itertools import pairwise
from pathlib import Path

from bench.ingestion.otlp_hybrid_phases import request_times
from bench.ingestion.otlp_sampler import POLL_NS
from bench.ingestion.otlp_waits import correlate
from results.ingestion.compare_otlp_p95 import MS, breakdown
from results.ingestion.compare_otlp_timed_sync import read_report


def gc_overlap(collections, start, stop):
    return sum(max(0, min(stop, b) - max(start, a)) for a, b, _ in collections)


def wait_runs(matches, positions, start, collections):
    """Estimate lock and I/O time between adjacent samples inside one driver call."""
    counts = Counter()
    previous = None
    for a, b, state, kind, event, *_ in matches:
        if a < start:
            continue
        counts[event] += 1
        mid = (a + b) // 2
        position = positions[a]
        if previous is not None and state == "active" and kind in ("Lock", "IO") and event:
            last, left, identity = previous
            if (position == last + 1 and mid - left <= 2 * POLL_NS
                    and identity == (state, kind, event)):
                overlap = gc_overlap(collections, left, mid)
                counts[kind] += mid - left - overlap
                counts["overlap"] += overlap
        previous = position, mid, (state, kind, event)
    return counts


def partition(req, start, collections, calls, positions):
    """Charge only the part after release or the last acknowledgment, whichever is later."""
    parts = request_times(req, profiled=True)
    stop = req["ack_ns"]
    server = req["server"]
    left, right = max(start, server["entry_ns"]), server["response_ns"]
    waits = Counter()
    for call in server["driver_calls"]:
        matches = calls[call["pid"], call["start_ns"]]
        waits.update(wait_runs(matches, positions, start, collections))
    gc = gc_overlap(collections, start, stop)
    server_gc = gc_overlap(collections, left, right)
    pg = waits["Lock"] + waits["IO"]
    server_time = max(0, right - left)
    other = server_time - server_gc - pg
    client = stop - start - server_time - (gc - server_gc)
    if min(client, other, pg) < 0 or client + other + pg + gc != stop - start:
        raise ValueError("Overlapping blocker timings")
    return {
        "blocked_ms": (stop - start) / MS, "pg_ms": pg / MS, "gc_ms": gc / MS,
        "server_other_ms": other / MS, "client_ms": client / MS,
        "lock_ms": waits["Lock"] / MS, "io_ms": waits["IO"] / MS,
        "gc_and_pg_ms": waits["overlap"] / MS,
        "full_gc_ms": gc_overlap([g for g in collections if g[2] == 2], start, stop) / MS,
        "extend_polls": waits["extend"], "file_extend_polls": waits["DataFileExtend"],
        "file_write_polls": waits["DataFileWrite"], "client_read_polls": waits["ClientRead"],
        "request_ms": (stop - req["start_ns"]) / MS,
        "request_driver_ms": parts["driver"] / MS, "request_close_ms": server["close_ns"] / MS,
    }


def trace_client(trial, selected):
    client = selected["client"]
    requests = trial["clients"][client - 1]
    index = selected["request"] - 1
    release = requests[index]["ready_ms"] * MS
    target = trial["timer"]["target_ms"]
    if (any(a > b for a, b, _ in trial["gc"])
            or any(left[1] > right[0] for left, right in pairwise(trial["gc"]))):
        raise ValueError("Expected non-overlapping garbage collections")
    # Trace the queue back to the first batch that did not have to wait.
    first = index
    while first and requests[first - 1]["ack_ns"] > requests[first]["ready_ms"] * MS:
        first -= 1
    positions = {a: i for i, (a, _, _) in enumerate(trial["polls"])}
    calls = {(c["pid"], c["start_ns"]): c["matches"] for c in correlate(trial)}
    records = []
    start = release
    for i in range(first, index):
        req = requests[i]
        if req["ack_ns"] <= release:
            continue
        records.append({
            "client": client, "p95_request": index + 1, "request": i + 1,
            "chain_start": first + 1, "chain_ready_ms": requests[first]["ready_ms"] - target,
            "ready_ms": req["ready_ms"] - target, "p95_ready_ms": release // MS - target,
            "from_ms": (start - target * MS) / MS, "to_ms": (req["ack_ns"] - target * MS) / MS,
            **partition(req, start, trial["gc"], calls, positions),
        })
        start = req["ack_ns"]
    if (start - release) / MS != selected["blocked_ms"]:
        raise ValueError("Blocking chain differs from the p95 measurement")
    return {"client": client, "first": records[0]["request"] if records else None,
            "last": index if records else None, "blocked_ms": selected["blocked_ms"], "records": records,
            **{k: sum(row[k] for row in records) for k in ("pg_ms", "gc_ms", "server_other_ms", "client_ms")}}


def backlogs(report):
    trials = {(t["round"] + 1, t["timer"]["arm"]): t for t in report["trials"] if t["rate"] == 680}
    for pair in breakdown(report):
        number = pair["pair"]
        yield {"pair": number, **{arm: trace_client(trials[number, arm], pair[arm])
                                 for arm in ("sync", "control")}}


def write_csv(pairs, path):
    rows = [{"pair": pair["pair"], "arm": arm, **row} for pair in pairs
            for arm in ("sync", "control") for row in pair[arm]["records"]]
    if not rows:
        raise ValueError("No blocking requests")
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    parser.add_argument("--output", type=Path, help="write one CSV row per blocking request")
    args = parser.parse_args()
    pairs = list(backlogs(read_report(args.report)))
    if args.output:
        write_csv(pairs, args.output)
    print("Pair  Trial    Client  Requests   Blocked  PG est.      GC   Server*  Client/HTTP (ms)")
    for pair in pairs:
        for arm in ("control", "sync"):
            trial = pair[arm]
            ids = f"{trial['first']}–{trial['last']}" if trial["records"] else "—"
            print(f"{pair['pair']:4}  {arm:7} {trial['client']:7}  {ids:9}"
                  + "".join(f"{trial[k]:9.2f}" for k in
                            ("blocked_ms", "pg_ms", "gc_ms", "server_other_ms", "client_ms")))
    print("* Server time after subtracting GC overlap and estimated PostgreSQL waits.")
