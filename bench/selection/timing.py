"""Measure PostgreSQL plans in balanced order after verifying candidate identity and order."""

import hashlib
import json
from itertools import permutations
from statistics import median

from bench.shared.local_postgres import Sql

EXPLAIN_PREFIX = "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) "


def summarize_plans(plans: list[dict]) -> dict:
    times = [plan["Execution Time"] for plan in plans]
    middle = median(times)
    return {
        "median_ms": middle,
        "samples_ms": times,
        "planning_samples_ms": [plan["Planning Time"] for plan in plans],
        "representative_plan": min(plans, key=lambda p: abs(p["Execution Time"] - middle)),
    }


def measured_rounds(sql: Sql, explain: dict[str, str], values: dict[str, int], samples: int) -> dict:
    plans = {name: [] for name in explain}
    for statement in explain.values():
        sql(statement, variables=values)
    # Six orders balance three strategies; two orders balance the optional JIT control.
    orders = list(permutations(explain))
    for sample in range(samples):
        for name in orders[sample % len(orders)]:
            plans[name].append(json.loads(sql(explain[name], variables=values))[0])
    return {name: summarize_plans(group) for name, group in plans.items()}


def compare(sql: Sql, queries: dict[str, str], batch_size: int, expected_count: int, samples: int,
            *, expected_rows: str | None = None) -> dict:
    values = {"batch_size": batch_size}
    expected = sql(queries["global"], variables=values)
    if expected_rows is not None and expected != expected_rows:
        raise RuntimeError("Global query returned different ordered rows than the fixture oracle")
    returned = len(expected.splitlines())
    if returned != expected_count:
        raise RuntimeError(f"Expected {expected_count} candidates, got {returned}")
    for name, query in queries.items():
        if name != "global" and sql(query, variables=values) != expected:
            raise RuntimeError(f"{name} returned different ordered rows than the global query")
    explain = {name: EXPLAIN_PREFIX + query for name, query in queries.items()}
    return {
        "batch_size": batch_size, "returned": returned,
        "result_sha256": hashlib.sha256(expected.encode()).hexdigest(),
        "strategies": measured_rounds(sql, explain, values, samples),
    }
