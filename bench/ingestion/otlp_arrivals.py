"""Replay scheduled arrivals through mixed, per-trace and hybrid OTLP batches."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
from importlib.metadata import version
from itertools import count, permutations, product
import json
from math import ceil
from pathlib import Path
import platform
from statistics import median
from threading import Barrier
from time import perf_counter_ns, sleep

from bench.ingestion.agent_trace import build_trace, verify_trace
from bench.ingestion.arrival_plan import arrivals, plan_batches
from bench.ingestion.otlp_transport import encode_batch, otlp_client, otlp_server
from bench.ingestion.usage_projection import replay_stores
from bench.shared.cli import positive_int
from bench.shared.local_postgres import local_database


PATTERNS = ("staggered", "bursty")
POLICIES = ("mixed", "trace", "hybrid")
WAITS = (50, 750)
NS_PER_MS = 1_000_000


def policy_orders(hybrid):
    return tuple(permutations(POLICIES if hybrid else POLICIES[:2]))


def _p95(values):
    return sorted(values)[ceil(.95 * len(values)) - 1] / NS_PER_MS


def summarize(clients, *, window_ms=None):
    """Weight each latency by spans. All timestamps share the scheduled first arrival."""
    latency, buffering, queue = [], [], []
    elapsed = acknowledged = 0
    for requests in clients:
        previous = 0
        for req in requests:
            ready = req["ready_ms"] * NS_PER_MS
            start, sent, ack = req["start_ns"], req["sent_ns"], req["ack_ns"]
            if not max(ready, previous) <= start <= sent <= ack:
                raise ValueError("Request started early, overlapped a prior request or ended out of order")
            if window_ms is None or window_ms[0] * NS_PER_MS <= ack < window_ms[1] * NS_PER_MS:
                acknowledged += len(req["events"])
            for ms, _, _ in req["events"]:
                arrival = ms * NS_PER_MS
                if not 0 <= arrival <= ready:
                    raise ValueError("Batch includes a span that has not arrived yet")
                # Include late acknowledgments in the latency of the spans that arrived in the window.
                if window_ms is not None and not window_ms[0] <= ms < window_ms[1]:
                    continue
                latency.append(ack - arrival)
                buffering.append(ready - arrival)
                queue.append(start - ready)
            previous = ack
        elapsed = max(elapsed, previous)
    if window_ms is not None:
        elapsed = (window_ms[1] - window_ms[0]) * NS_PER_MS
    return {
        "requests": sum(map(len, clients)), "elapsed_ns": elapsed,
        "spans_per_second": acknowledged * 1e9 / elapsed,
        "acknowledged_spans": acknowledged, "measured_spans": len(latency),
        "p50_ms": median(latency) / NS_PER_MS, "p95_ms": _p95(latency),
        "buffer_p95_ms": _p95(buffering), "queue_p95_ms": _p95(queue),
    }


def keep_alive_seconds(plans):
    """Keep idle connections open between scheduled releases, including after warmup."""
    longest = 0
    for plan in plans:
        previous = 0
        for release, _ in plan:
            longest = max(longest, release - previous)
            previous = release
    return max(5, ceil(longest / 1000) + 2)


def replay(store, experiment, groups, plans, warmups, *, profile=None, on_start=None, on_finish=None):
    def start_clock():
        nonlocal epoch
        if profile is not None:
            profile.start()
        epoch = perf_counter_ns()
        if on_start is not None:
            on_start(epoch)

    epoch = 0
    ready = Barrier(len(groups), action=start_clock, timeout=60)

    def export(client, traces, batches, warmup):
        requests = []
        with otlp_client(endpoint, experiment) as send:
            send(encode_batch(warmup))
            ready.wait()
            for release, events in batches:
                # Use the original release even if a previous HTTP call ran past it.
                remaining = epoch + release * NS_PER_MS - perf_counter_ns()
                if remaining > 0:
                    sleep(remaining / 1e9)
                start = perf_counter_ns() - epoch
                body = encode_batch([traces[t][i] for _, t, i in events])
                sent = perf_counter_ns() - epoch
                if profile is None:
                    send(body)
                else:
                    send(body, request_id=f"{client}-{len(requests)}")
                ack = perf_counter_ns() - epoch
                requests.append({"events": events, "ready_ms": release, "start_ns": start,
                                 "sent_ns": sent, "ack_ns": ack, "body_bytes": len(body)})
        return requests

    with (
        otlp_server(store, keep_alive=keep_alive_seconds(plans), profile=profile) as endpoint,
        ThreadPoolExecutor(max_workers=len(groups)) as pool,
    ):
        clients = list(pool.map(export, range(len(groups)), groups, plans, warmups))
    if on_finish is not None:
        on_finish()
    if profile is not None:
        profile.finish(clients, epoch)
    for trace in warmups:
        verify_trace(store, trace)
    totals = [verify_trace(store, trace) for group in groups for trace in group]
    if any(t != totals[0] for t in totals):
        raise RuntimeError("Trace totals differ between clients")
    verified = sum(t["spans_read_back"] for t in totals)
    if sum(len(req["events"]) for client in clients for req in client) != verified:
        raise RuntimeError("Acknowledged span count differs from full readback")
    return {"clients": clients, "verified_spans": verified, "token_usage": totals[0]["token_usage"],
            "cost": totals[0]["cost"]}


def environment():
    packages = ("mlflow", "SQLAlchemy", "psycopg2-binary", "fastapi", "uvicorn", "opentelemetry-proto", "protobuf")
    return {"system": platform.system(), "python": platform.python_version(),
            "packages": {p: version(p) for p in packages}}


def run(steps=32, clients=4, rounds=6, waits=WAITS, growth_bytes=8192, *, hybrid=False):
    if min(steps, clients, rounds) < 1 or rounds % 2 or growth_bytes < 0:
        raise ValueError("Use positive steps and clients, positive even rounds and nonnegative input growth")
    if not waits or min(waits) < 1 or len(set(waits)) != len(waits):
        raise ValueError("Use distinct positive buffering limits")
    report = {**environment(), "steps": steps, "clients": clients, "rounds": rounds,
              "growth_bytes": growth_bytes, "cases": []}
    orders = policy_orders(hybrid)
    policies = orders[0]
    report["policy_order"] = [orders[i % len(orders)] for i in range(rounds)]
    series = count(1)
    with local_database() as (sql, uri), replay_stores(sql, uri) as stores:
        report["postgres"] = sql("SHOW server_version")
        experiments = {name: store.create_experiment("otlp-arrivals") for name, store in stores.items()}
        cases = {(pattern, wait, policy, reader): {"pattern": pattern, "wait_ms": wait, "policy": policy,
                                                  "reader": reader, "trials": []}
                 for pattern, wait, policy, reader in product(PATTERNS, waits, policies, stores)}
        conditions = list(product(PATTERNS, waits))
        for index, order in enumerate(report["policy_order"]):
            offset = index % len(conditions)
            for pattern, wait in conditions[offset:] + conditions[:offset]:
                streams = [arrivals(steps, 1000 + index * clients + i, pattern) for i in range(clients)]
                for policy in order:
                    plans = [plan_batches(events, policy, wait) for events in streams]
                    groups = [[build_trace(next(series), steps, growth_bytes) for _ in range(4)]
                              for _ in range(clients)]
                    warmups = [build_trace(next(series), 1, 0) for _ in groups]
                    for reader in (reversed(stores) if (index + policies.index(policy)) % 2 else stores):
                        trial = replay(stores[reader], experiments[reader], groups, plans, warmups)
                        trial.update(summarize(trial["clients"]))
                        cases[pattern, wait, policy, reader]["trials"].append(trial)
                    del groups
        for case in cases.values():
            for key in ("requests", "p50_ms", "p95_ms", "buffer_p95_ms", "queue_p95_ms", "spans_per_second"):
                case[key] = median(t[key] for t in case["trials"])
        report["cases"] = list(cases.values())
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", type=positive_int, default=32)
    parser.add_argument("--clients", type=positive_int, default=4)
    parser.add_argument("--rounds", type=positive_int, default=6)
    parser.add_argument("--wait-ms", nargs="+", type=positive_int, default=WAITS)
    parser.add_argument("--hybrid", action="store_true", help="include per-trace queues that mix at the deadline")
    parser.add_argument("--output", type=Path, required=True, help="write gzip-compressed JSON")
    args = parser.parse_args()
    report = run(args.steps, args.clients, args.rounds, args.wait_ms, hybrid=args.hybrid)
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, separators=(",", ":"))
    print("| Arrivals | Wait ms | Batch | Reader | Requests | p50 ms | p95 ms | Spans/s |")
    print("| --- | ---: | --- | --- | ---: | ---: | ---: | ---: |")
    for c in report["cases"]:
        print(f"| {c['pattern']} | {c['wait_ms']} | {c['policy']} | {c['reader']} | {c['requests']:g} | "
              f"{c['p50_ms']:.1f} | {c['p95_ms']:.1f} | {c['spans_per_second']:.1f} |")
