"""Check matched CPU trials and measure the change from sleeping to busy workers."""
import argparse
from math import fsum
from pathlib import Path
from statistics import median

from bench.ingestion.arrival_plan import plan_batches
from bench.ingestion.otlp_cpu import RATE, cases, check_trial
from bench.ingestion.otlp_saturation import CLIENTS, GROWTH_BYTES, WAIT_MS, schedule
from bench.ingestion.otlp_timed_sync import CYCLES, STEPS
from bench.ingestion.otlp_waits import correlate
from results.ingestion.compare_otlp_closes import write_csv
from results.ingestion.compare_otlp_recovery import activity, slow_fetches, timing
from results.ingestion.compare_otlp_timed_sync import check_pair, read_report
from results.ingestion.compare_otlp_utility import checked_metrics


def check_schedule(trial):
    if len(trial["clients"]) != CLIENTS:
        raise ValueError("Expected four clients")
    for client, requests in enumerate(trial["clients"]):
        seed = 1000 + CLIENTS * (trial["round"] % 3) + client
        events, ends = schedule(STEPS, seed, RATE, cycles=CYCLES)
        batches = plan_batches(events, "hybrid", WAIT_MS)
        for req, (ready, batch) in zip(requests, batches, strict=True):
            if req["ready_ms"] != ready or [tuple(e) for e in req["events"]] != batch:
                raise ValueError("Unexpected batch release, membership or order")
    return ends


def summarize(trial, enabled, count, ends):
    metrics = checked_metrics(trial, ends)
    check_trial(trial, count, enabled, ends[0])
    cores = fsum(s["cpu_ns"] / (s["end_ns"] - s["start_ns"]) for s in trial["workers"])
    return {
        "block": trial["round"] + 1, "schedule": trial["round"] % 3 + 1,
        "tracking": trial["postgres_stats"]["track_utility"], "load": trial["load"],
        "workers": count, "worker_cores": cores,
        **{k: metrics[k] for k in ("saturated", "p95_ms", "spans_per_second", "queue_growth",
                                  "acknowledged_spans", "measured_spans", "requests")},
        "queue_start": metrics["queue_depths"][0], "queue_end": metrics["queue_depths"][-1],
        "peak_boundary_queue": max(metrics["queue_depths"]), "verified_spans": trial["verified_spans"],
        **timing(trial, ends), **activity(trial, ends[0], ends[-1]),
        **slow_fetches(correlate(trial), ends[0], ends[-1]),
    }


def analyze(report):
    expected = {"policy": "hybrid", "clients": CLIENTS, "steps": STEPS, "cycles": CYCLES,
                "growth_bytes": GROWTH_BYTES, "wait_ms": WAIT_MS}
    count = report["worker_count"]
    if not 1 <= count < report["logical_cpus"] or any(report.get(k) != v for k, v in expected.items()):
        raise ValueError("Expected a hybrid CPU replay")
    trials = iter(report["trials"])
    rows, references = [], {}
    for index, enabled, mode in cases(report["blocks"]):
        trial = next(trials, None)
        if not trial or (trial["round"], trial["rate"], trial["load"]) != (index, RATE, mode) or "timer" in trial:
            raise ValueError("Missing or misordered CPU trial")
        seed = index % 3
        if seed not in references:
            references[seed] = trial, check_schedule(trial)
        reference, ends = references[seed]
        check_pair(reference, trial)
        rows.append(summarize(trial, enabled, count, ends))
    if not rows or next(trials, None) is not None:
        raise ValueError("Expected complete four-trial blocks")
    return rows


def describe(rows):
    for tracking in ("on", "off"):
        control, loaded = ([r for r in rows if r["tracking"] == tracking and r["load"] == mode]
                           for mode in ("control", "loaded"))
        print(f"Tracking {tracking}, {len(control)} pairs. Saturated control/loaded:"
              f" {sum(r['saturated'] for r in control)}/{sum(r['saturated'] for r in loaded)}")
        for key in ("worker_cores", "cpu_pct", "p95_ms", "p95_blocked_ms", "spans_per_second", "queue_growth",
                    "busy_ms", "budget_ms", "server_ms", "client_write_pct", "extension_pct"):
            changes = [b[key] - a[key] for a, b in zip(control, loaded, strict=True)]
            print(f"  {key} medians {median(r[key] for r in control):.3f}/{median(r[key] for r in loaded):.3f}"
                  f", paired change {median(changes):+.3f}, higher in {sum(d > 0 for d in changes)}/{len(changes)}")
    print(f"Verified {sum(r['verified_spans'] for r in rows)} spans in {sum(r['requests'] for r in rows)} requests")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    rows = analyze(read_report(args.report))
    describe(rows)
    if args.output:
        write_csv(rows, args.output)
