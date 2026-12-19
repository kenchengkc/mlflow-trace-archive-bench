"""Replay eight-span OTLP requests from one trace or four through MLflow's HTTP router."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
from importlib.metadata import version
from itertools import count
import json
from math import ceil
from pathlib import Path
import platform
from statistics import median
from threading import Barrier
from time import perf_counter_ns

from bench.ingestion.agent_reads_study import replay_order
from bench.ingestion.agent_trace import build_trace, verify_trace
from bench.ingestion.otlp_diagnostics import observe_reads
from bench.ingestion.otlp_transport import encode_batch, otlp_client, otlp_server
from bench.ingestion.usage_projection import replay_stores
from bench.shared.cli import positive_int
from bench.shared.local_postgres import local_database


MODES = ("grouped", "mixed")


def export_batches(traces, mode):
    """Repack the same four steps on four traces into four requests. Send roots last."""
    if mode not in MODES or len(traces) != 4 or len({len(t) for t in traces}) != 1:
        raise ValueError("Expected a known mode and four matching traces")
    if len(traces[0]) <= 1 or (len(traces[0]) - 1) % 8:
        raise ValueError("Each trace needs a multiple of four model and tool pairs")
    batches = []
    for start in range(1, len(traces[0]), 8):
        if mode == "grouped":
            batches.extend(t[start:start + 8] for t in traces)
        else:
            for i in range(start, start + 8, 2):
                batches.append([span for t in traces for span in t[i:i + 2]])
    return [*batches, [t[0] for t in traces]]


def summarize_requests(clients, spans):
    first = min(start for start, _, _ in clients)
    elapsed = max(end for _, end, _ in clients) - first
    times = [ns for _, _, samples in clients for ns in samples]
    return {
        "client_windows_ns": [[start - first, end - first] for start, end, _ in clients],
        "elapsed_ns": elapsed,
        "request_ns": times,
        "p95_ms": sorted(times)[ceil(.95 * len(times)) - 1] / 1e6,
        "spans_per_second": spans * 1e9 / elapsed,
    }


def _replay(store, experiment, groups, payloads, warmups):
    ready = Barrier(len(groups), timeout=60)

    def export(bodies, warmup):
        with otlp_client(endpoint, experiment) as send:
            try:
                send(encode_batch(warmup))
                ready.wait()
            except Exception:
                ready.abort()
                raise
            times = []
            start = perf_counter_ns()
            for body in bodies:
                before = perf_counter_ns()
                send(body)
                times.append(perf_counter_ns() - before)
            return start, perf_counter_ns(), times

    with otlp_server(store) as endpoint, ThreadPoolExecutor(max_workers=len(groups)) as pool:
        samples = list(pool.map(export, payloads, warmups))
    if max(start for start, _, _ in samples) >= min(end for _, end, _ in samples):
        raise RuntimeError("The client write windows did not overlap")
    for warmup in warmups:
        verify_trace(store, warmup)
    verified = sum(verify_trace(store, t)["spans_read_back"] for group in groups for t in group)
    return {"verified_spans": verified, "request_bytes": [len(b) for group in payloads for b in group],
            **summarize_requests(samples, verified)}


def _measure_length(steps, clients, growth_bytes, rounds):
    series = count(1)

    def group():
        return [build_trace(next(series), steps, growth_bytes) for _ in range(4)]

    with local_database() as (sql, uri), replay_stores(sql, uri) as stores:
        experiments = {name: store.create_experiment("otlp-mix") for name, store in stores.items()}
        cases = {}
        for mode in MODES:
            diagnostic = group()
            batches = export_batches(diagnostic, mode)
            for name, store in stores.items():
                with otlp_server(store) as endpoint, otlp_client(endpoint, experiments[name]) as send:
                    reads = observe_reads(store, batches, lambda batch: send(encode_batch(batch)))
                checks = [verify_trace(store, trace) for trace in diagnostic]
                if any(check != checks[0] for check in checks):
                    raise RuntimeError("Diagnostic traces returned different totals")
                cases[mode, name] = {"steps": steps, "mode": mode, "reader": name,
                                     "reads": reads, **checks[0], "trials": []}

        for index in range(rounds):
            for mode, projected_first in replay_order(MODES, index):
                groups = [group() for _ in range(clients)]
                warmups = [build_trace(next(series), 1, 0) for _ in groups]
                payloads = [[encode_batch(b) for b in export_batches(g, mode)] for g in groups]
                for name in (reversed(stores) if projected_first else stores):
                    trial = _replay(stores[name], experiments[name], groups, payloads, warmups)
                    cases[mode, name]["trials"].append(trial)
                del payloads, groups

        for case in cases.values():
            for key in ("p95_ms", "spans_per_second"):
                case[key] = median(t[key] for t in case["trials"])
        return sql("SHOW server_version"), list(cases.values())


def run(sizes=(16, 32, 48), clients=4, growth_bytes=8192, rounds=6):
    if not sizes or len(set(sizes)) != len(sizes) or any(n <= 0 or n % 4 for n in sizes):
        raise ValueError("Use distinct positive step counts divisible by four")
    if clients < 1 or growth_bytes < 0 or rounds < 2 or rounds % 2:
        raise ValueError("Use positive clients, nonnegative growth and a positive even round count")
    packages = ("mlflow", "SQLAlchemy", "psycopg2-binary", "fastapi", "uvicorn", "opentelemetry-proto", "protobuf")
    report = {"system": platform.system(), "python": platform.python_version(),
              "packages": {p: version(p) for p in packages}, "clients": clients,
              "growth_bytes": growth_bytes, "rounds": rounds, "cases": []}
    for steps in sizes:
        report["postgres"], cases = _measure_length(steps, clients, growth_bytes, rounds)
        report["cases"].extend(cases)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", nargs="+", type=positive_int, default=[16, 32, 48])
    parser.add_argument("--clients", type=positive_int, default=4)
    parser.add_argument("--rounds", type=positive_int, default=6)
    parser.add_argument("--output", type=Path, required=True, help="write gzip-compressed JSON")
    args = parser.parse_args()
    report = run(args.steps, args.clients, rounds=args.rounds)
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, separators=(",", ":"))
    print("| Steps | Packing | Reader | Prior MiB per client | Spans/s | Request p95 ms |")
    print("| ---: | --- | --- | ---: | ---: | ---: |")
    for case in report["cases"]:
        print(f"| {case['steps']} | {case['mode']} | {case['reader']} | "
              f"{case['reads']['historical_bytes']/2**20:.3f} | {case['spans_per_second']:.1f} | "
              f"{case['p95_ms']:.2f} |")
