"""Sweep the rate of repeated OTLP bursts through stock MLflow on PostgreSQL."""
import argparse
import gzip
from itertools import count, pairwise
import json
from pathlib import Path
from statistics import median

from bench.ingestion.agent_trace import build_trace
from bench.ingestion.arrival_plan import arrivals, plan_batches
from bench.ingestion.otlp_arrivals import NS_PER_MS, POLICIES, environment, replay, summarize
from bench.shared.cli import positive_int
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import open_store


RATES = (100, 140, 180, 220, 260, 320, 400, 480, 560, 680, 840, 1040)
CLIENTS = 4
CYCLES = 4
WAIT_MS = 50
GROWTH_BYTES = 8192


def schedule(steps, seed, rate, *, cycles=CYCLES):
    """Repeat the same bursts with fresh traces and change only the time between bursts."""
    events = arrivals(steps, seed, "bursty")
    slots = events[-1][0] // 1000 + 1
    cycle_ms = CLIENTS * len(events) * 1000 / rate
    if cycle_ms < slots * (WAIT_MS + 1):
        raise ValueError("Leave more than 50 ms between bursts to preserve batch membership")
    ends = [round(i * cycle_ms) for i in range(1, cycles + 1)]
    stream = [(round((cycle * slots + ms // 1000) * cycle_ms / slots), 4 * cycle + trace, index)
              for cycle in range(cycles) for ms, trace, index in events]
    return stream, ends


def measure(clients, ends):
    """Use cycle one to build load. Sample waiting spans just before each next cycle."""
    stats = summarize(clients, window_ms=(ends[0], ends[-1]))
    depths = [sum(len(r["events"]) for client in clients for r in client
                  if r["ready_ms"] < end and r["start_ns"] >= end * NS_PER_MS) for end in ends]
    growth = depths[-1] - depths[0]
    growing = 3 * sum(b > a for a, b in pairwise(depths)) >= 2 * (len(depths) - 1)
    shortfall = 100 * stats["acknowledged_spans"] < 95 * stats["measured_spans"]
    return {**stats, "queue_depths": depths, "queue_growth": growth,
            "saturated": shortfall and growing and growth > 0}


def saturation_point(cases, *, level_key="rate"):
    """First tested level that stays saturated through the rest of the ascending sweep."""
    point = None
    for case in reversed(cases):
        if not case["saturated"]:
            break
        point = case[level_key]
    return point


def run(rates=RATES, steps=32):
    if not rates or min(rates) < 1 or sorted(set(rates)) != list(rates):
        raise ValueError("Use positive, strictly increasing rates")
    orders = [POLICIES[i:] + POLICIES[:i] for i in range(len(POLICIES))]
    seeds = range(1000, 1000 + CLIENTS * len(orders))
    for seed in seeds:
        schedule(steps, seed, rates[-1])
    report = {**environment(), "clients": CLIENTS, "steps": steps, "cycles": CYCLES,
              "growth_bytes": GROWTH_BYTES, "wait_ms": WAIT_MS, "policy_order": orders, "cases": []}
    for rate in rates:
        # Bound the on-disk span history and give each rate the same empty starting store.
        with local_database() as (sql, uri), open_store(uri) as store:
            report["postgres"] = sql("SHOW server_version")
            experiment = store.create_experiment("otlp-saturation")
            series = count(1)
            cases = {p: {"rate": rate, "policy": p, "trials": []} for p in POLICIES}
            for i, order in enumerate(orders):
                streams = []
                for seed in seeds[i * CLIENTS:(i + 1) * CLIENTS]:
                    stream, ends = schedule(steps, seed, rate)
                    streams.append(stream)
                for policy in order:
                    plans = [plan_batches(events, policy, WAIT_MS) for events in streams]
                    groups = [[build_trace(next(series), steps, GROWTH_BYTES) for _ in range(4 * CYCLES)]
                              for _ in streams]
                    warmups = [build_trace(next(series), 1, 0) for _ in streams]
                    trial = replay(store, experiment, groups, plans, warmups)
                    trial.update(measure(trial["clients"], ends))
                    cases[policy]["trials"].append(trial)
                    del groups
        for case in cases.values():
            for key in ("requests", "p95_ms", "spans_per_second", "queue_p95_ms", "queue_growth"):
                case[key] = median(t[key] for t in case["trials"])
            case["saturated"] = sum(t["saturated"] for t in case["trials"]) >= 2
            report["cases"].append(case)
    report["saturation"] = {p: saturation_point([c for c in report["cases"] if c["policy"] == p])
                            for p in POLICIES}
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rates", type=positive_int, nargs="+", default=RATES, help="offered spans per second")
    parser.add_argument("--steps", type=positive_int, default=32)
    parser.add_argument("--output", type=Path, required=True, help="write gzip-compressed JSON")
    args = parser.parse_args()
    report = run(args.rates, args.steps)
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, separators=(",", ":"))
    print("| Offered spans/s | Policy | p95 ms | Delivered spans/s | Queue growth (spans) | Saturated |")
    print("| ---: | --- | ---: | ---: | ---: | --- |")
    for c in report["cases"]:
        print(f"| {c['rate']} | {c['policy']} | {c['p95_ms']:.1f} | {c['spans_per_second']:.1f} | "
              f"{c['queue_growth']} | {c['saturated']} |")
