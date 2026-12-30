"""Build synthetic trace queues and verify their contents independently of the timed queries."""

import argparse
import hashlib
import json
from pathlib import Path

from bench.shared.local_postgres import Sql

SQL_DIR = Path(__file__).resolve().parents[2] / "sql"
INDEX = "index_trace_info_timestamp_ms_request_id"
CREATE_INDEX = f"CREATE INDEX {INDEX} ON trace_info (timestamp_ms, request_id);"
ALL_EXPERIMENTS = tuple(range(1, 9))
MLFLOW_REVISION = "3128eb46928fab08500124e9e0cde6791cf845aa"


def scoped_query(filename: str, experiment_ids: tuple[int, ...]) -> str:
    if not experiment_ids or any(type(i) is not int or not 0 <= i <= 2147483647 for i in experiment_ids):
        raise ValueError("specify one or more nonnegative PostgreSQL integer experiment IDs")
    ids = ", ".join(str(i) for i in sorted(set(experiment_ids)))
    return (SQL_DIR / filename).read_text().strip().removesuffix(";").replace(":experiment_ids", ids)


QUERY = scoped_query("candidates.sql", ALL_EXPERIMENTS)


def strategy_queries(experiment_ids: tuple[int, ...]) -> dict[str, str]:
    return {
        "global": scoped_query("candidates.sql", experiment_ids),
        "per_experiment": scoped_query("per_experiment.sql", experiment_ids),
        "bounded_probe": scoped_query("bounded_probe.sql", experiment_ids),
    }


def parse_scope(value: str) -> tuple[int, ...]:
    try:
        ids = sorted({int(item) for item in value.split(",")})
    except ValueError:
        ids = []
    if not ids or not set(ids).issubset(ALL_EXPERIMENTS):
        raise argparse.ArgumentTypeError("use comma-separated fixture experiment IDs from 1 through 8")
    return tuple(ids)


def archive_sql(layout: str = "oldest_first") -> str:
    if layout not in ("oldest_first", "scattered"):
        raise ValueError(f"unknown archive layout: {layout}")
    # The scattered layout takes its per-group quotas from the same oldest-first IDs.
    prefix_table = "archive_prefix" if layout == "oldest_first" else "oldest_prefix"
    scatter = (SQL_DIR / "scatter_archive.sql").read_text() if layout == "scattered" else ""
    return f"""
        CREATE TEMP TABLE eligible AS {QUERY};
        CREATE TEMP TABLE {prefix_table} AS
            SELECT * FROM eligible ORDER BY timestamp_ms, request_id
            LIMIT (SELECT count(*) * :archived_pct / 100 FROM eligible);
        {scatter}{(SQL_DIR / 'set_archived.sql').read_text()}
        SELECT json_build_object('eligible_before', (SELECT count(*) FROM eligible),
                                 'archived', (SELECT count(*) FROM archive_prefix));
    """


def prepare(sql: Sql, rows: int, archived_pct: int, *, layout: str = "oldest_first", seed: int = 0) -> dict:
    sql((SQL_DIR / "schema.sql").read_text())
    sql((SQL_DIR / "seed.sql").read_text(), variables={"rows": rows})
    return archive_fixture(sql, rows, archived_pct, layout=layout, seed=seed)


def archive_fixture(sql: Sql, rows: int, archived_pct: int, *, layout: str, seed: int) -> dict:
    counts = json.loads(sql(archive_sql(layout), variables={
        "archived_pct": archived_pct, "batch_size": rows, "seed": seed,
    }))
    # Refresh the visibility maps and planner statistics after archiving.
    sql("VACUUM (ANALYZE) trace_info;\nVACUUM (ANALYZE) trace_tags;\nVACUUM (ANALYZE) spans;")
    return counts


# Inspect the committed fixture independently of all three timed queries. Aggregate
# the two one-to-many tables separately so extra tags never multiply the span count.
TRACE_STATE = """
    WITH span_state AS (
        SELECT trace_id, count(*) AS span_count, bool_or(content <> '') AS has_content
        FROM spans GROUP BY trace_id
    ), tag_state AS (
        SELECT request_id,
               bool_or(key = 'mlflow.trace.spansLocation' AND value = 'ARCHIVE_REPO') AS archived,
               bool_or(key = 'mlflow.trace.archivalFailure' OR
                       (key = 'mlflow.trace.spansLocation' AND value <> 'TRACKING_STORE')) AS blocked
        FROM trace_tags GROUP BY request_id
    )
    SELECT t.request_id, t.experiment_id, t.timestamp_ms, t.status,
           coalesce(s.span_count, 0), coalesce(s.has_content, false),
           coalesce(g.archived, false), coalesce(g.blocked, false)
    FROM trace_info AS t
    LEFT JOIN span_state AS s ON s.trace_id = t.request_id
    LEFT JOIN tag_state AS g ON g.request_id = t.request_id
    ORDER BY t.timestamp_ms, t.request_id
"""


def inspect_queue(sql: Sql, batch_size: int, experiment_ids=ALL_EXPERIMENTS, *,
                  eligible_positions: list[int] | None = None) -> dict:
    """Check a queue and optionally collect the header position of every eligible trace."""
    header_hash = hashlib.sha256()
    strata = {}
    expected_rows = []
    headers = prefix_hits = 0
    kth_position = None
    prefix_limit = min(2 * batch_size, 4096)
    for line in sql(TRACE_STATE).splitlines():
        trace, experiment, millis, status, spans, live, archived, blocked = line.split("|")
        header_hash.update(f"{trace}|{experiment}|{millis}|{status}\n".encode())
        if int(experiment) not in experiment_ids or int(millis) > 1700000000000 or status == "IN_PROGRESS":
            continue
        headers += 1
        eligible = live == "t" and blocked == "f"
        if archived == "f" and not eligible:
            continue

        key = int(experiment), int(spans)
        if key not in strata:
            strata[key] = {"experiment_id": key[0], "span_count": key[1], "archived": 0, "remaining": 0}
        if archived == "t":
            strata[key]["archived"] += 1
            continue
        strata[key]["remaining"] += 1
        if eligible_positions is not None:
            eligible_positions.append(headers)
        if headers <= prefix_limit:
            prefix_hits += 1
        if len(expected_rows) < batch_size:
            expected_rows.append(f"{trace}|{experiment}|{millis}")
            if len(expected_rows) == batch_size:
                kth_position = headers

    return {
        "header_sha256": header_hash.hexdigest(),
        "strata": [strata[key] for key in sorted(strata)],
        "matching_headers": headers, "kth_eligible_header_position": kth_position,
        "probe_limit": prefix_limit, "eligible_in_prefix": prefix_hits, "expected_rows": expected_rows,
    }
