"""Test CPU contention at 680 spans/s with PostgreSQL utility tracking on and off."""
import argparse
import gzip
import json
import os
from pathlib import Path
import platform

from bench.ingestion.cpu_load import workers
from bench.ingestion.otlp_arrivals import environment
from bench.ingestion.otlp_hybrid_phases import _trial
from bench.ingestion.otlp_saturation import CLIENTS, GROWTH_BYTES, WAIT_MS, schedule
from bench.ingestion.otlp_timed_sync import CYCLES, STEPS, check_utility
from bench.ingestion.otlp_waits import driver_calls
from bench.shared.cli import positive_int


RATE = 680
SWEEP_WORKERS = 4
# Each level has mean position three across the three arrival schedules.
SWEEP_ORDERS = ((0, 4, 3, 2, 1), (3, 2, 1, 0, 4), (1, 4, 2, 0, 3))


def cases(blocks):
    """Reverse the four-trial order on the second visit to each arrival schedule."""
    control, loaded = "control", "loaded"
    orders = (
        ((True, control), (True, loaded), (False, loaded), (False, control)),
        ((False, loaded), (False, control), (True, control), (True, loaded)),
        ((True, control), (True, loaded), (False, control), (False, loaded)),
    )
    for index in range(blocks):
        order = orders[index % 3]
        if index // 3 % 2:
            order = order[::-1]
        for enabled, mode in order:
            yield index, enabled, mode


def trial_plan(blocks, count, sweep, *, trace_sql=False):
    if (sweep or trace_sql) and (blocks != len(SWEEP_ORDERS) or count != SWEEP_WORKERS):
        raise ValueError("Expected three schedules and four available workers")
    if trace_sql:
        # Keep each worker comparison adjacent. Reverse load order across settings.
        for index in range(blocks):
            first = index % 2 == 0
            for enabled, levels in ((first, (2, 3)), (not first, (3, 2))):
                for active in levels:
                    yield index, enabled, active
    elif sweep:
        # Pair tracking settings at each level and reverse their order on the next schedule.
        for index, levels in enumerate(SWEEP_ORDERS):
            for active in levels:
                first = (index + active) % 2 == 0
                yield index, first, active
                yield index, not first, active
    else:
        for index, enabled, mode in cases(blocks):
            yield index, enabled, count if mode == "loaded" else 0


def check_workers(samples, count, warmup_ms, last_ack):
    if len(samples) != count or count < 1:
        raise ValueError("Wrong number of CPU workers")
    for s in samples:
        if not (0 <= s["start_ns"] < warmup_ms * 10**6 < last_ack <= s["end_ns"] and s["cpu_ns"] >= 0):
            raise ValueError("Worker did not cover the ingestion window")


def check_trial(trial, count, enabled, warmup_ms):
    last_ack = max(c[-1]["ack_ns"] for c in trial["clients"])
    check_workers(trial["workers"], count, warmup_ms, last_ack)
    if "active_workers" in trial:
        actual = sum(s["batches"] > 0 for s in trial["workers"])
        if actual != trial["active_workers"]:
            raise ValueError("Measured worker activity differs from the requested CPU load")
    named = sum(c["kind"] == "named_cursor" and c["phase"] == "close" for c in driver_calls(trial))
    check_utility(trial["postgres_stats"], enabled, named)


def run(blocks=None, count=None, *, sweep=False, trace_sql=False):
    if sweep and trace_sql:
        raise ValueError("Choose either the worker sweep or SQL profiling")
    if sweep or trace_sql:
        if blocks is not None or count is not None:
            raise ValueError("The sweep and SQL comparison fix three schedules and four available workers")
        blocks, count = len(SWEEP_ORDERS), SWEEP_WORKERS
    else:
        blocks = 6 if blocks is None else blocks
        count = 4 if count is None else count
    cpus = os.cpu_count()
    if platform.system() != "Darwin" or not cpus or not 1 <= count < cpus:
        raise ValueError("Use macOS with fewer workers than logical CPUs")
    _, ends = schedule(STEPS, 1000, RATE, cycles=CYCLES)
    trials = []
    for index, enabled, active in trial_plan(blocks, count, sweep, trace_sql=trace_sql):
        with workers(count, active) as load:
            trial = _trial(RATE, "sampled", index, STEPS, CYCLES, storage=True, max_wal_size_mb=4096,
                           disk_io="pages", separate_storage=True, trace_closes=True, track_utility=enabled,
                           on_start=load.start, on_finish=load.finish, trace_sql=trace_sql)
        del trial["storage"]["start_ns"]
        trial.update(load="loaded" if active else "control", active_workers=active, workers=load.samples)
        check_trial(trial, count, enabled, ends[0])
        tracking = trial["postgres_stats"]["track_utility"]
        print(f"Block {index + 1}, tracking {tracking}, {active} active workers, p95 {trial['p95_ms']:.1f} ms,"
              f" growth {trial['queue_growth']}, {trial['verified_spans']} verified spans", flush=True)
        trials.append(json.dumps(trial, separators=(",", ":")))
        del trial
    return {**environment(), "macos": platform.mac_ver()[0], "logical_cpus": cpus,
            "policy": "hybrid", "steps": STEPS, "cycles": CYCLES, "clients": CLIENTS,
            "growth_bytes": GROWTH_BYTES, "wait_ms": WAIT_MS, "blocks": blocks, "worker_count": count, "sweep": sweep,
            "trace_sql": trace_sql, "trials": [json.loads(t) for t in trials]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=positive_int, help="worker pool size for paired trials (default 4)")
    parser.add_argument("--blocks", type=positive_int, help="paired blocks (default 6)")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--sweep", action="store_true", help="test 0–4 busy workers on each of three schedules")
    modes.add_argument("--sql", action="store_true", help="trace every SQL execute with two and three busy workers")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = run(args.blocks, args.workers, sweep=args.sweep, trace_sql=args.sql)
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, separators=(",", ":"))
