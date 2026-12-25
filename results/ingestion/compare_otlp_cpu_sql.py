"""Compare SQL execute calls from matched two- and three-worker hybrid replays."""
import argparse
from collections import Counter, defaultdict
from itertools import product
from math import isclose, isfinite
from pathlib import Path
from statistics import mean

from bench.ingestion.otlp_cpu import RATE, SWEEP_ORDERS
from bench.ingestion.otlp_profile import MIN_CALL_NS, SQL_KINDS
from bench.ingestion.otlp_saturation import schedule
from bench.ingestion.otlp_timed_sync import CYCLES, STEPS
from bench.ingestion.otlp_waits import correlate
from results.ingestion.compare_otlp_closes import write_csv
from results.ingestion.compare_otlp_cpu import analyze
from results.ingestion.compare_otlp_timed_sync import check_pair, read_report
from results.ingestion.compare_otlp_waits import EXTENSION, MS


def statement_counts(trial, ends):
    """Reconcile all executes before selecting the same arrivals as the request-time study."""
    counts = defaultdict(Counter)
    window = set()
    requests = 0
    for client in trial["clients"]:
        for req in client:
            server = req["server"]
            calls = [c for c in server["driver_calls"] if c["phase"] == "sql"]
            elapsed = sum(c["end_ns"] - c["start_ns"] for c in calls)
            if len(calls) != server["calls"] or elapsed != server["sql_ns"]:
                raise ValueError("SQL events must account for every execute and nanosecond")
            if ends[0] <= req["events"][0][0] < ends[-1]:
                requests += 1
                window.update((c["pid"], c["start_ns"]) for c in calls)
    for call in correlate(trial):
        if call["phase"] != "sql":
            continue
        group = counts[call["kind"]]
        group["full_calls"] += 1
        group["full_ns"] += call["duration_ns"]
        if (call["pid"], call["start_ns"]) not in window:
            continue
        group["calls"] += 1
        group["ns"] += call["duration_ns"]
        group["cpu_ns"] += call["cpu_ns"]
        group["sampled"] += bool(call["matches"])
        active = [(kind, event) for _, _, state, kind, event, *_ in call["matches"] if state == "active"]
        group["nonclient"] += any(event and kind != "Client" for kind, event in active)
        group["io"] += any(kind == "IO" for kind, _ in active)
        group["lock"] += any(kind in ("Lock", "LWLock") for kind, _ in active)
        group["extension"] += any(event in EXTENSION for _, event in active)
        group["client_write"] += any(event == "ClientWrite" for _, event in active)
    stats = trial["postgres_stats"]
    pg = stats["statements"]
    expected = {k: v["full_calls"] for k, v in counts.items()}
    if stats["track_utility"] == "off":
        expected.pop("named_cursor", None)
    if {k: v["calls"] for k, v in pg.items()} != expected:
        raise ValueError("PostgreSQL and driver statement counts disagree")
    if any(not isfinite(v["ms"]) or v["ms"] < 0 for v in pg.values()) or not isclose(
            pg["span_upsert"]["ms"], stats["upsert_ms"]):
        raise ValueError("Invalid PostgreSQL execution totals")
    return {
        kind: {
            "requests": requests, "calls": c["calls"], "driver_ms": c["ns"] / MS / requests,
            "thread_cpu_ms": c["cpu_ns"] / MS / requests, "sampled": c["sampled"],
            "nonclient": c["nonclient"], "io": c["io"], "lock": c["lock"],
            "extension": c["extension"], "client_write": c["client_write"],
            "full_requests": trial["requests"], "full_calls": c["full_calls"],
            "full_driver_ms": c["full_ns"] / MS / trial["requests"],
            "pg_ms": pg[kind]["ms"] / trial["requests"] if kind in pg else None,
        } for kind, c in counts.items()
    }


def original_costs(trial, ends):
    """The earlier sweep saved individual SQL timings only at or above 10 ms."""
    parts = Counter()
    requests = 0
    for client in trial["clients"]:
        for req in client:
            if not ends[0] <= req["events"][0][0] < ends[-1]:
                continue
            requests += 1
            server = req["server"]
            rest = server["sql_ns"]
            for call in server["driver_calls"]:
                if call["phase"] == "sql":
                    duration = call["end_ns"] - call["start_ns"]
                    if duration < MIN_CALL_NS:
                        raise ValueError("Expected the original slow-call cutoff")
                    rest -= duration
                    parts["slow_upsert" if call["kind"] == "span_upsert" else "slow_other"] += duration
            if rest < 0:
                raise ValueError("Recorded calls exceeded SQL time")
            parts["short"] += rest
    return {"slow_upsert": parts["slow_upsert"] / MS / requests, "slow_other": parts["slow_other"] / MS / requests,
            "short": parts["short"] / MS / requests,
            "full_pg_upsert": trial["postgres_stats"]["upsert_ms"] / trial["requests"]}


def paired_rows(report, original=None):
    _, ends = schedule(STEPS, 1000, RATE, cycles=CYCLES)
    trials = {}
    if original is not None:
        if not original.get("sweep"):
            raise ValueError("Expected the original worker sweep")
        for row, trial in zip(analyze(original), original["trials"], strict=True):
            if row["active_workers"] in (2, 3):
                trials[row["schedule"], row["tracking"], row["active_workers"]] = trial
    measures = {}
    for row, trial in zip(analyze(report, trace_sql=True), report["trials"], strict=True):
        key = row["schedule"], row["tracking"], row["active_workers"]
        if original is not None:
            check_pair(trials[key], trial)
        measures[key] = statement_counts(trial, ends)
        if measures[key].keys() != set(SQL_KINDS.values()):
            raise ValueError("Unexpected set of SQL kinds")
    rows, prior = [], []
    for i, tracking in product(range(1, len(SWEEP_ORDERS) + 1), ("on", "off")):
        if original is not None:
            a, b = (original_costs(trials[i, tracking, n], ends) for n in (2, 3))
            prior.append({k: b[k] - a[k] for k in a})
        for kind in SQL_KINDS.values():
            two, three = (measures[i, tracking, n][kind] for n in (2, 3))
            if any(two[k] != three[k] for k in ("calls", "full_calls", "requests", "full_requests")):
                raise ValueError("SQL workload differs within a matched pair")
            rows.append({
                "schedule": i, "tracking": tracking, "kind": kind,
                **{f"{k}_{n}": v for n, item in ((2, two), (3, three)) for k, v in item.items()},
                "driver_change_ms": three["driver_ms"] - two["driver_ms"],
                "full_driver_change_ms": three["full_driver_ms"] - two["full_driver_ms"],
                "pg_change_ms": three["pg_ms"] - two["pg_ms"] if two["pg_ms"] is not None else None,
            })
    return rows, prior


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    parser.add_argument("--original", help="also check the slow-call breakdown against the original worker sweep")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = read_report(args.report)
    rows, prior = paired_rows(report, read_report(args.original) if args.original else None)
    if args.output:
        write_csv(rows, args.output)
    if prior:
        parts = ("slow_upsert", "slow_other", "short")
        print("Original cycles 2-8 in ms/request, " + ", ".join(
            f"{k} {mean(p[k] for p in prior):+.4f}" for k in parts))
        print(f"Original full replay PostgreSQL upsert change {mean(p['full_pg_upsert'] for p in prior):+.4f} ms/request")
    print("Mean change in ms/request, three minus two busy workers")
    print("Query type             Driver (cycles 2-8)   Driver (all)   PostgreSQL (all)")
    for kind in SQL_KINDS.values():
        group = [r for r in rows if r["kind"] == kind]
        pg = [r["pg_change_ms"] for r in group]
        pg_label = "unavailable" if None in pg else f"{mean(pg):+.4f}"
        print(f"{kind:22} {mean(r['driver_change_ms'] for r in group):+18.4f}"
              f" {mean(r['full_driver_change_ms'] for r in group):+14.4f} {pg_label:>18}")
    pairs = len(rows) // len(SQL_KINDS)
    matched = [r for r in rows if r["kind"] != "named_cursor"]
    print(f"All executes in cycles 2-8: {sum(r['driver_change_ms'] for r in rows) / pairs:+.4f} ms/request")
    print(f"Full replay excluding cursor declarations: "
          f"driver {sum(r['full_driver_change_ms'] for r in matched) / pairs:+.4f}, "
          f"PostgreSQL {sum(r['pg_change_ms'] for r in matched) / pairs:+.4f} ms/request")
    for n in (2, 3):
        print(f"{n} workers, cycles 2-8: " + ", ".join(
            f"{k} {sum(r[f'{k}_{n}'] for r in rows)}" for k in ("calls", "sampled", "nonclient", "client_write")))
    print(f"Verified {sum(t['verified_spans'] for t in report['trials'])} spans and"
          f" {sum(r['full_calls_2'] + r['full_calls_3'] for r in rows)} SQL calls")
