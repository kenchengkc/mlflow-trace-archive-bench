"""Repeat hybrid batching at 560 and 680 spans/s with matched request timing controls."""
import argparse
from collections import Counter
from contextlib import nullcontext
import gzip
from itertools import count
import json
from pathlib import Path
from statistics import median

from bench.ingestion.agent_trace import build_trace
from bench.ingestion.arrival_plan import plan_batches
from bench.ingestion.otlp_arrivals import NS_PER_MS, environment, replay
from bench.ingestion.otlp_profile import DRIVER_PHASES, capture
from bench.ingestion.otlp_saturation import CLIENTS, GROWTH_BYTES, WAIT_MS, measure, schedule
from bench.ingestion.upsert_server import prepare_server_stats
from bench.shared.cli import positive_int
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import open_store


RATES = (560, 680)
MODES = ("control", "profile")
WAIT_MODES = ("timed", "sampled")


def request_times(req, profiled):
    """Partition the interval from encoding through acknowledgment into exclusive times."""
    start, sent, ack = req["start_ns"], req["sent_ns"], req["ack_ns"]
    if profiled:
        sample = req["server"]
        entry, response = sample["entry_ns"], sample["response_ns"]
        driver = sum(sample[k] for k in DRIVER_PHASES)
        server = response - entry
        if not (sent <= entry <= response <= ack and sample["calls"] > 0
                and 0 < driver <= sample["worker_ns"] <= server):
            raise RuntimeError("Request, server, worker and driver timings must nest")
        parts = {"encode": sent - start, "http_other": ack - sent - server,
                 "server_other": server - driver, "driver": driver}
    else:
        parts = {"encode": sent - start, "http": ack - sent}
    if sum(parts.values()) != ack - start or min(parts.values()) < 0:
        raise RuntimeError("Invalid request timing breakdown")
    return parts


def service_times(clients, ends, profiled):
    """Account for each request arriving in the window, including late responses."""
    times = Counter()
    requests = blocked = queued = 0
    for client in clients:
        previous = 0
        for req in client:
            parts = request_times(req, profiled)
            start, ack = req["start_ns"], req["ack_ns"]
            ready = req["ready_ms"] * NS_PER_MS
            if ends[0] <= req["events"][0][0] < ends[-1]:
                times.update(parts)
                requests += 1
                queued += len(req["events"]) * (start - ready)
                blocked += len(req["events"]) * max(0, previous - ready)
            previous = ack

    result = {k: v / requests / NS_PER_MS for k, v in times.items()}
    result["busy"] = sum(result.values())
    result["budget"] = len(clients) * (ends[-1] - ends[0]) / requests
    return {"service_ms": result, "blocked_share": blocked / queued if queued else 0}


def _trial(rate, mode, index, steps, cycles, *, storage=False, max_wal_size_mb=None, disk_io=None,
           on_start=None, on_finish=None, separate_storage=False, trace_closes=False, close_probe=None,
           track_utility=None, trace_sql=False):
    if disk_io and mode != "sampled":
        raise ValueError("Disk I/O requires a sampled replay")
    profiled = mode != "control"
    plans = []
    # Replay the three original seeds in both rate orders.
    for client in range(CLIENTS):
        events, ends = schedule(steps, 1000 + CLIENTS * (index % 3) + client, rate, cycles=cycles)
        plans.append(plan_batches(events, "hybrid", WAIT_MS))
    if close_probe:
        close_probe.select(plans[0])
    series = count(1)
    groups = [[build_trace(next(series), steps, GROWTH_BYTES) for _ in range(4 * cycles)] for _ in plans]
    warmups = [build_trace(next(series), 1, 0) for _ in plans]
    with (
        local_database(preload_pg_stat_statements=profiled, max_wal_size_mb=max_wal_size_mb,
                       log_checkpoints=bool(disk_io), track_utility=track_utility) as (sql, uri),
        open_store(uri) as store,
    ):
        experiment = store.create_experiment("otlp-hybrid-phases")
        version = sql("SHOW server_version")
        if profiled:
            prepare_server_stats(sql)
        if mode in WAIT_MODES:
            from bench.ingestion.otlp_waits import record_activity

            activity = record_activity(uri, sampled=mode == "sampled", storage=storage, disk_io=disk_io,
                                       separate_storage=separate_storage, trace_closes=trace_closes)
        else:
            activity = nullcontext()
        with activity as observations, (
            capture(store, sql, trace_calls=mode in WAIT_MODES, trace_closes=trace_closes, close_probe=close_probe,
                    trace_sql=trace_sql)
            if profiled else nullcontext()
        ) as profile:
            trial = replay(store, experiment, groups, plans, warmups, profile=profile,
                           on_start=on_start, on_finish=on_finish)
        if profiled:
            trial["postgres_stats"] = profile.postgres
        if observations is not None:
            elapsed = max(c[-1]["ack_ns"] for c in trial["clients"])
            trial.update(observations.window(profile.epoch, elapsed))
            if disk_io:
                from bench.ingestion.otlp_disk_io import checkpoint_events

                sql("CHECKPOINT")
                storage_data = trial["storage"]
                if disk_io == "pages":
                    storage_data["start_ns"] = profile.epoch
                log = sql("SELECT pg_read_file('../server.log')")
                storage_data.update(checkpoint_events(log, profile.epoch, elapsed, storage_data.pop("clock_samples")))
    clients = trial["clients"]
    return {"round": index, "rate": rate, "mode": mode, "postgres": version, **trial,
            **measure(clients, ends), **service_times(clients, ends, profiled)}


def run(steps=32, cycles=16, rounds=6, *, sample_waits=False, pack_history=False):
    if cycles < 4 or rounds < 2 or rounds % 2:
        raise ValueError("Use at least four cycles and a positive even number of rounds")
    modes = WAIT_MODES if sample_waits else MODES
    report = environment()
    if sample_waits:
        from importlib.metadata import version
        from os import cpu_count

        from bench.ingestion.otlp_profile import MIN_CALL_NS
        from bench.ingestion.otlp_sampler import HOST_NS, POLL_NS

        report["logical_cpus"] = cpu_count()
        report["packages"]["psutil"] = version("psutil")
        report["sampling"] = {"min_call_ns": MIN_CALL_NS, "poll_ns": POLL_NS, "host_ns": HOST_NS}
    trials = []
    for i in range(rounds):
        for rate in (RATES[::-1] if i % 2 else RATES):
            for mode in (modes[::-1] if i % 2 else modes):
                trials.append(_trial(rate, mode, i, steps, cycles))
                if pack_history:
                    # Keep completed request graphs out of the next trial's cyclic GC scans.
                    trials[-1] = json.dumps(trials[-1], separators=(",", ":"))
    if pack_history:
        trials = [json.loads(row) for row in trials]
        report["packed_history"] = True
    return {**report, "policy": "hybrid", "steps": steps, "cycles": cycles, "rounds": rounds,
            "clients": CLIENTS, "growth_bytes": GROWTH_BYTES, "wait_ms": WAIT_MS, "trials": trials}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", type=positive_int, default=32)
    parser.add_argument("--cycles", type=positive_int, default=16)
    parser.add_argument("--rounds", type=positive_int, default=6)
    parser.add_argument("--sample-waits", action="store_true",
                        help="compare per-call timers with and without PostgreSQL and host sampling")
    parser.add_argument("--pack-history", action="store_true",
                        help="hold completed trials as JSON strings until the replay finishes")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = run(args.steps, args.cycles, args.rounds, sample_waits=args.sample_waits,
                 pack_history=args.pack_history)
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, separators=(",", ":"))
    print("| Offered spans/s | Mode | p95 ms | Delivered spans/s | Queue growth | Overloaded |")
    print("| ---: | --- | ---: | ---: | ---: | ---: |")
    for rate in RATES:
        for mode in (WAIT_MODES if args.sample_waits else MODES):
            trials = [t for t in report["trials"] if t["rate"] == rate and t["mode"] == mode]
            metrics = [median(t[k] for t in trials) for k in ("p95_ms", "spans_per_second", "queue_growth")]
            print(f"| {rate} | {mode} | {metrics[0]:.1f} | {metrics[1]:.1f} | {metrics[2]:g} | "
                  f"{sum(t['saturated'] for t in trials)}/{len(trials)} |")
