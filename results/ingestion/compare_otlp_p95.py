"""Explain the 680 spans/s p95 by following the request at the percentile in each trial."""
import argparse
from collections import Counter
import csv
from math import ceil
from pathlib import Path

from bench.ingestion.agent_trace import expected_totals
from bench.ingestion.otlp_hybrid_phases import request_times
from bench.ingestion.otlp_saturation import CLIENTS, schedule
from bench.ingestion.otlp_timed_sync import CYCLES, STEPS
from bench.ingestion.otlp_waits import correlate
from results.ingestion.compare_otlp_timed_sync import matched_trials, read_report, window
from results.ingestion.compare_otlp_waits import MS


def ranked_span(clients, target_ms, *, window_ms=1000):
    """Rank arrivals, including late acknowledgments. Break exact ties in export order."""
    spans = [(req["ack_ns"] - at * MS, client, index, at, trace, span)
             for client, requests in enumerate(clients) for index, req in enumerate(requests)
             for at, trace, span in req["events"] if target_ms <= at < target_ms + window_ms]
    if not spans:
        raise ValueError("No arrivals in the scheduled window")
    spans.sort(key=lambda span: span[0])
    return spans[ceil(.95 * len(spans)) - 1]


def wait_samples(trial, requests, index):
    """Keep same-backend polls inside a recorded call on this client's path after release."""
    ready = requests[index]["ready_ms"] * MS
    previous = requests[index - 1]["ack_ns"] if index else 0
    gc_ns = sum(max(0, min(end, previous) - max(start, ready))
                for start, end, generation in trial["gc"] if generation == 2)
    owners = {}
    for i in range(index, -1, -1):
        request = requests[i]
        if request["ack_ns"] <= ready:
            break
        for call in request["server"]["driver_calls"]:
            owners[call["pid"], call["start_ns"]] = "own" if i == index else "prior"
    counts = Counter()
    for call in correlate(trial):
        owner = owners.get((call["pid"], call["start_ns"]))
        if owner:
            for start, _, _, _, event, *_ in call["matches"]:
                if start >= ready:
                    counts[owner, event] += 1
    return {"blocked_gc_ms": gc_ns / MS, "prior_extend": counts["prior", "extend"],
            "own_extend": counts["own", "extend"],
            "prior_file_extend": counts["prior", "DataFileExtend"],
            "own_file_extend": counts["own", "DataFileExtend"], "own_file_write": counts["own", "DataFileWrite"]}


def decompose(requests, index, arrival_ms):
    req = requests[index]
    previous = requests[index - 1]["ack_ns"] if index else 0
    ready = req["ready_ms"] * MS
    blocked = max(0, previous - ready)
    batch = ready - arrival_ms * MS
    dispatch = req["start_ns"] - max(previous, ready)
    parts = request_times(req, profiled=True)
    server = parts["driver"] + parts["server_other"]
    other = batch + dispatch + parts["encode"] + parts["http_other"]
    if min(batch, dispatch) < 0 or blocked + server + other != req["ack_ns"] - arrival_ms * MS:
        raise ValueError("Invalid p95 latency partition")
    return {"blocked_ms": blocked / MS, "server_ms": server / MS, "other_ms": other / MS,
            "driver_ms": parts["driver"] / MS, "batch_ms": batch / MS}


def check_readback(trial):
    spans = sum(len(r["events"]) for client in trial["clients"] for r in client)
    expected = expected_totals(STEPS)
    if (spans != trial["verified_spans"] or spans != CLIENTS * 4 * CYCLES * (2 * STEPS + 1)
            or any(trial[k] != v for k, v in expected.items())):
        raise ValueError("Unexpected span readback or trace totals")


def explain(trial, matched, ends, timer):
    clients = trial["clients"]
    check_readback(trial)
    stats = window(trial, ends, timer)
    target = trial["timer"]["target_ms"]
    latency, client, index, at, trace, span = ranked_span(clients, target)
    if latency / MS != stats["p95_ms"]:
        raise ValueError("Selected span differs from the published p95 calculation")
    requests = clients[client]
    counterpart = matched["clients"][client][index]
    return {"pending": stats["pending"], "polls": stats["polls"], "extend_polls": stats["extension_waits"],
            "wait_pct": stats["wait_pct"], "client": client + 1, "request": index + 1,
            "trace_index": trace, "span_index": span, "arrival_ms": at - target,
            "p95_ms": latency / MS, "same_span_other_arm_ms": (counterpart["ack_ns"] - at * MS) / MS,
            **decompose(requests, index, at), **wait_samples(trial, requests, index)}


def breakdown(report):
    if report.get("storage_sampler") != "separate":
        raise ValueError("Expected the separate storage replay")
    for rate, index, pair in matched_trials(report):
        if rate != 680:
            continue
        _, ends = schedule(STEPS, 1000, rate, cycles=CYCLES)
        sync, control = pair["sync"], pair["control"]
        yield {"pair": index + 1, "sync": explain(sync, control, ends, sync["timer"]),
               "control": explain(control, sync, ends, sync["timer"])}


def write_csv(pairs, path):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=["pair", "arm", *pairs[0]["sync"]], lineterminator="\n")
        writer.writeheader()
        for pair in pairs:
            for arm in ("sync", "control"):
                writer.writerow({"pair": pair["pair"], "arm": arm, **pair[arm]})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    parser.add_argument("--output", type=Path, help="write both arms of each pair as CSV")
    args = parser.parse_args()
    pairs = list(breakdown(read_report(args.report)))
    if args.output:
        write_csv(pairs, args.output)
    print("Pending spans and wait share show sync/control. Times are sync minus control in ms.")
    print("Driver is included in server time.")
    print("Pair   Pending   Extend polls (%)   Blocked   Server   Driver   Other     p95")
    for pair in pairs:
        s, c = pair["sync"], pair["control"]
        print(f"{pair['pair']:4}  {s['pending']:3}/{c['pending']:<3}   {s['wait_pct']:5.2f}/{c['wait_pct']:<5.2f}    "
              + " ".join(f"{s[key] - c[key]:+7.1f}" for key in
                         ("blocked_ms", "server_ms", "driver_ms", "other_ms", "p95_ms")))
