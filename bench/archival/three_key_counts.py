"""Count driver statements and rows returned by the finalizer's eager tag SELECT."""

from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from unittest.mock import patch

from bench.archival.finalize_probe import _sql_operation


@contextmanager
def count_pass_sql(store, *, count_tag_writes=False):
    """Collect per-pass counts on a separate diagnostic drain using PostgreSQL/psycopg2."""
    from sqlalchemy import event

    passes = []
    active_pass = ContextVar("active_archive_pass", default=None)
    in_finalizer = ContextVar("inside_archive_finalizer", default=False)
    archive = store.archive_traces
    finalize = store.trace_store._finalize_archived_trace

    def count_archive(*args, **kwargs):
        counts = dict.fromkeys(("sql_statements", "finalizer_sql_statements",
                                "tag_selects", "tag_rows", "tag_lookups"), 0)
        if count_tag_writes:
            counts.update(tag_inserts=0, tag_updates=0, tag_upserts=0, tag_upsert_rows=0)
        token = active_pass.set(counts)
        try:
            result = archive(*args, **kwargs)
            passes.append(counts)
            return result
        finally:
            active_pass.reset(token)

    def count_finalize(*args, **kwargs):
        token = in_finalizer.set(True)
        try:
            return finalize(*args, **kwargs)
        finally:
            in_finalizer.reset(token)

    def executed(conn, cursor, statement, parameters, context, executemany):
        counts = active_pass.get()
        if counts is None:
            return
        counts["sql_statements"] += 1
        if in_finalizer.get():
            counts["finalizer_sql_statements"] += 1
            operation = _sql_operation(statement)
            if operation == "read_trace_tags":
                # psycopg2's buffered SELECT reports its returned rows immediately after execute.
                if cursor.rowcount < 0:
                    raise RuntimeError("The tag SELECT cursor did not report its result row count")
                counts["tag_selects"] += 1
                counts["tag_rows"] += cursor.rowcount
            elif operation == "lookup_tag":
                counts["tag_lookups"] += 1
            elif count_tag_writes and operation == "insert_tag":
                if " ON CONFLICT " in statement and " DO UPDATE SET " in statement:
                    if cursor.rowcount < 0:
                        raise RuntimeError("The tag upsert cursor did not report its affected row count")
                    counts["tag_upserts"] += 1
                    counts["tag_upsert_rows"] += cursor.rowcount
                else:
                    counts["tag_inserts"] += 1
            elif count_tag_writes and operation == "update_tag":
                counts["tag_updates"] += 1

    with ExitStack() as stack:
        event.listen(store.engine, "after_cursor_execute", executed)
        stack.callback(event.remove, store.engine, "after_cursor_execute", executed)
        stack.enter_context(patch.object(store, "archive_traces", new=count_archive))
        stack.enter_context(patch.object(store.trace_store, "_finalize_archived_trace", new=count_finalize))
        yield passes
