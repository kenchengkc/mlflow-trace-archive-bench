"""Correlate each loopback HTTP request with its MLflow worker and psycopg2 calls."""
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
import json
from time import perf_counter_ns, thread_time_ns
from unittest.mock import patch


DRIVER_PHASES = ("ping_ns", "sql_ns", "fetch_ns", "close_ns", "commit_ns", "rollback_ns")

# MLflow's asyncio.to_thread copies this context into the log_spans worker.
_current = ContextVar("otlp_request", default=None)


MIN_CALL_NS = 10_000_000


# Both psycopg2 and pg_stat_statements retain these prefixes after parameter substitution.
SQL_KINDS = {
    "INSERT INTO spans ": "span_upsert",
    "UPDATE trace_info SET db_payload_generation": "generation_update",
    "UPDATE trace_info SET timestamp_ms": "timestamp_update",
    "SELECT trace_info.": "trace_read",
    "SELECT trace_tags.": "tag_read",
    "SELECT trace_request_metadata.": "metadata_read",
    "INSERT INTO trace_info ": "trace_insert",
    "INSERT INTO trace_tags ": "tag_insert",
    "SELECT experiments.": "experiment_read",
    "SELECT experiment_tags.": "experiment_tags",
    "UPDATE assessments ": "assessment_update",
    "DECLARE ": "named_cursor",
}


def sql_kind(statement):
    for prefix, kind in SQL_KINDS.items():
        if statement.startswith(prefix):
            return kind
    raise ValueError("Unknown SQL statement in the hybrid replay")


def statement_stats(sql):
    """Collect execute counters only. A server-side cursor executes DECLARE before later FETCHes."""
    rows = json.loads(sql("""
        SELECT json_agg(s) FROM (
            SELECT CASE WHEN starts_with(query, 'DECLARE ') THEN 'DECLARE '
                        ELSE left(query, 64) END AS prefix,
                   sum(calls) AS calls, sum(total_exec_time) AS ms
            FROM pg_stat_statements
            WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
              AND toplevel AND query NOT LIKE '%pg_stat_statements%'
              AND query ~ '^(SELECT |INSERT |UPDATE |DELETE |DECLARE )'
              AND query <> 'SELECT $1'
            GROUP BY 1
        ) s
    """))
    counters = {}
    for row in rows:
        entry = counters.setdefault(sql_kind(row["prefix"]), {"calls": 0, "ms": 0})
        entry["calls"] += row["calls"]
        entry["ms"] += row["ms"]
    return counters


def _kind(cursor, args, *, detailed=False):
    if cursor.name:
        return "named_cursor"
    if not args:
        return "buffered"
    sql = args[0].lstrip()
    if detailed:
        return sql_kind(sql)
    if sql.startswith("INSERT INTO spans "):
        return "span_upsert"
    return next((op.lower() for op in ("SELECT", "INSERT", "UPDATE", "DELETE") if sql.startswith(op)), "other")


def _timed(method, key, *, record_all=False):
    def call(*args, **kwargs):
        sample = _current.get()
        if sample is None:
            return method(*args, **kwargs)
        trace = (record_all or key in ("sql_ns", "fetch_ns")) and "driver_calls" in sample
        if trace:
            pid = args[0].connection.get_backend_pid()
            cpu = thread_time_ns()
        start = perf_counter_ns()
        try:
            return method(*args, **kwargs)
        finally:
            end = perf_counter_ns()
            sample[key] += end - start
            if trace and (record_all or end - start >= MIN_CALL_NS):
                sample["driver_calls"].append({
                    "phase": key.removesuffix("_ns"), "pid": pid, "start_ns": start, "end_ns": end,
                    "cpu_ns": thread_time_ns() - cpu,
                    "kind": _kind(args[0], args[1:] if key == "sql_ns" else (), detailed=record_all),
                })
            if key == "sql_ns":
                sample["calls"] += 1
    return call


class RequestProfile:
    def __init__(self, sql, trace_calls, target=None, *, trace_sql=False):
        self.target = target
        self.trace_calls = trace_calls or trace_sql
        self.trace_sql = trace_sql
        self.sql = sql
        self.samples = {}

    def middleware(self, app):
        async def handle(scope, receive, send):
            entry = perf_counter_ns()
            key = dict(scope.get("headers", ())).get(b"x-bench-id")
            if key is None:  # Lifespan and untimed connection warmup.
                return await app(scope, receive, send)
            sample = dict.fromkeys((*DRIVER_PHASES, "worker_ns", "calls"), 0)
            if self.trace_calls:
                sample["driver_calls"] = []
            if key == self.target:
                sample["target_close"] = True
            sample["entry_ns"] = entry

            async def respond(message):
                if message["type"] == "http.response.start":
                    sample["response_ns"] = perf_counter_ns()
                    self.samples[key.decode("ascii")] = sample
                await send(message)

            token = _current.set(sample)
            try:
                await app(scope, receive, respond)
            finally:
                _current.reset(token)
        return handle

    def start(self):
        # All four warmup transactions have finished at the replay barrier.
        self.sql("SELECT pg_stat_statements_reset()")

    def finish(self, clients, epoch):
        self.epoch = epoch
        for i, requests in enumerate(clients):
            for j, req in enumerate(requests):
                sample = self.samples.pop(f"{i}-{j}")
                sample["entry_ns"] -= epoch
                sample["response_ns"] -= epoch
                for call in sample.get("driver_calls", ()):
                    call["start_ns"] -= epoch
                    call["end_ns"] -= epoch
                req["server"] = sample
        if self.samples:
            raise RuntimeError("Unmatched OTLP request timings")
        self.postgres = json.loads(self.sql("""
            SELECT json_build_object(
                'track_utility', current_setting('pg_stat_statements.track_utility'),
                'close_calls', coalesce(sum(calls) FILTER (WHERE starts_with(query, 'CLOSE "')), 0),
                'close_statements', count(*) FILTER (WHERE starts_with(query, 'CLOSE "')),
                'execution_ms', sum(total_exec_time),
                'commit_ms', sum(total_exec_time) FILTER (WHERE query = 'COMMIT'),
                'upsert_ms', sum(total_exec_time) FILTER (WHERE starts_with(query, 'INSERT INTO spans ')),
                'upsert_rows', sum(rows) FILTER (WHERE starts_with(query, 'INSERT INTO spans ')),
                'wal_bytes', sum(wal_bytes))
            FROM pg_stat_statements
            WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
              AND toplevel AND query NOT LIKE '%pg_stat_statements%'
        """))
        count = sum(len(r["events"]) for client in clients for r in client)
        if self.postgres["upsert_rows"] != count:
            raise RuntimeError("PostgreSQL upsert rows differ from the exported span count")
        if self.trace_sql:
            self.postgres["statements"] = statement_stats(self.sql)


@contextmanager
def capture(store, sql, *, trace_calls=False, trace_closes=False, close_probe=None, trace_sql=False):
    """Profile only this disposable store. Include server-side cursor fetches."""
    from psycopg2.extensions import cursor
    from sqlalchemy import event

    timed_close = _timed(cursor.close, "close_ns", record_all=trace_closes)

    def targeted_close(cur):
        sample = _current.get()
        if sample and sample.get("target_close") and cur.name:
            return close_probe.measure(cur, timed_close, sql)
        return timed_close(cur)

    class TimedCursor(cursor):
        close = targeted_close if close_probe else timed_close
        execute = _timed(cursor.execute, "sql_ns", record_all=trace_sql)
        executemany = _timed(cursor.executemany, "sql_ns", record_all=trace_sql)
        fetchone = _timed(cursor.fetchone, "fetch_ns")
        fetchmany = _timed(cursor.fetchmany, "fetch_ns")
        fetchall = _timed(cursor.fetchall, "fetch_ns")

    def checkout(connection, record, proxy):
        record.info["original_cursor"] = connection.cursor_factory
        connection.cursor_factory = TimedCursor

    def checkin(connection, record):
        if connection is not None:
            connection.cursor_factory = record.info.pop("original_cursor")

    engine = store.engine
    with ExitStack() as stack:
        for name, hook in (("checkout", checkout), ("checkin", checkin)):
            event.listen(engine, name, hook)
            stack.callback(event.remove, engine, name, hook)
        # Pool pre-ping runs before checkout installs the instrumented cursor.
        for target, method, key in ((store, "log_spans", "worker_ns"),
                                    (engine.dialect, "do_ping", "ping_ns"),
                                    (engine.dialect, "do_commit", "commit_ns"),
                                    (engine.dialect, "do_rollback", "rollback_ns")):
            stack.enter_context(patch.object(target, method, _timed(getattr(target, method), key)))
        yield RequestProfile(sql, trace_calls, close_probe.key if close_probe else None, trace_sql=trace_sql)
