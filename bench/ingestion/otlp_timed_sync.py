"""Compare one scheduled system-wide sync with a matched no-op on macOS."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os
from pathlib import Path
import platform
from random import Random
from threading import Event
from time import perf_counter_ns

from bench.ingestion.otlp_arrivals import NS_PER_MS, environment
from bench.ingestion.otlp_hybrid_phases import RATES, _trial
from bench.ingestion.otlp_saturation import CLIENTS, GROWTH_BYTES, WAIT_MS, schedule
from bench.shared.cli import positive_int


STEPS = 32
CYCLES = 8
LEAD_CYCLES = 6
PAIRS = 12


def assignments(pairs, *, cursor_study=False):
    """Counterbalance the two execution orders separately for each rate and arrival seed."""
    rng = Random(560680)
    for index in range(pairs):
        if index % 6 == 0:
            first = {rate: [rng.choice((("sync", "control"), ("control", "sync"))) for _ in range(3)]
                     for rate in RATES}
        for rate in (RATES if index % 2 == 0 else RATES[::-1]):
            if cursor_study and rate != 680:
                continue
            order = first[rate][index % 3]
            yield rate, index, order if index % 6 < 3 else order[::-1]


def fire(epoch, target_ms, arm, cancelled):
    deadline = epoch + target_ms * NS_PER_MS
    if cancelled.wait(max(0, deadline - perf_counter_ns()) / 1e9):
        return
    start = perf_counter_ns()
    if arm == "sync":
        os.sync()
    stop = perf_counter_ns()
    return {"arm": arm, "target_ms": target_ms, "start_ns": start - epoch, "end_ns": stop - epoch}


def timed_trial(rate, index, arm, *, separate_storage=False, trace_closes=False):
    _, ends = schedule(STEPS, 1000, rate, cycles=LEAD_CYCLES)
    target_ms = ends[-1]
    cancelled = Event()
    with ThreadPoolExecutor(max_workers=1) as timer:
        future = None

        def start(epoch):
            nonlocal future
            future = timer.submit(fire, epoch, target_ms, arm, cancelled)

        try:
            trial = _trial(rate, "sampled", index, STEPS, CYCLES, storage=True, max_wal_size_mb=4096,
                           disk_io="pages", on_start=start, separate_storage=separate_storage,
                           trace_closes=trace_closes)
        finally:
            cancelled.set()
        event = future.result()
    last_ack = max(client[-1]["ack_ns"] for client in trial["clients"])
    if not event or not target_ms * NS_PER_MS <= event["start_ns"] <= event["end_ns"] <= last_ack:
        raise RuntimeError("Timer did not complete during ingestion")
    del trial["storage"]["start_ns"]
    return {**trial, "timer": event}


def run(pairs, *, separate_storage=False, cursor_study=False):
    if platform.system() != "Darwin":
        raise RuntimeError("The page and process counters require macOS")
    separate_storage = separate_storage or cursor_study
    trials = []
    for rate, index, order in assignments(pairs, cursor_study=cursor_study):
        for arm in order:
            trial = timed_trial(rate, index, arm, separate_storage=separate_storage, trace_closes=cursor_study)
            # Keep earlier request graphs out of the next trial's cyclic GC scans.
            trials.append(json.dumps(trial, separators=(",", ":")))
            event = trial["timer"]
            print(f"{rate} pair {index + 1} {arm} {(event['end_ns'] - event['start_ns']) / NS_PER_MS:.3f} ms, "
                  f"p95 {trial['p95_ms']:.1f} ms, {trial['verified_spans']} verified spans", flush=True)
            del trial
    return {**environment(), "macos": platform.mac_ver()[0], "policy": "hybrid", "steps": STEPS,
            "cycles": CYCLES, "clients": CLIENTS, "growth_bytes": GROWTH_BYTES, "wait_ms": WAIT_MS,
            "storage_sampler": "separate" if separate_storage else "inline",
            "cursor_study": cursor_study, "pairs_per_rate": pairs, "trials": [json.loads(trial) for trial in trials]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pairs", type=positive_int, default=PAIRS, help="matched pairs per rate")
    parser.add_argument("--separate-storage", action="store_true",
                        help="sample storage and host counters on a dedicated worker and database connection")
    parser.add_argument("--cursor-study", action="store_true",
                        help="time every cursor close at 680 spans/s with separate storage sampling")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = run(args.pairs, separate_storage=args.separate_storage, cursor_study=args.cursor_study)
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, separators=(",", ":"))
