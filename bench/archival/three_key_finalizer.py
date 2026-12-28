"""Run MLflow's archival finalizer with a three-key eager tag query."""

from contextlib import contextmanager
from inspect import getsourcelines
from textwrap import dedent
from types import MethodType
from unittest.mock import patch


@contextmanager
def three_key_finalizer(store):
    """Change one loader expression in the pinned finalizer on this store instance."""
    from mlflow.tracing.constant import TraceTagKey

    store = store.trace_store
    original = store._finalize_archived_trace.__func__
    lines, first_line = getsourcelines(original)
    source = dedent("".join(lines))
    stock = "selectinload(SqlTraceInfo.tags)"
    candidate = "selectinload(SqlTraceInfo.tags.and_(SqlTraceTag.key.in_(_archival_tag_keys)))"
    if source.count(stock) != 1:
        raise RuntimeError("Unrecognized MLflow finalizer tag loader")

    # Eligibility reads span location and failure. Loading an existing archive
    # location also lets session.merge reuse it when publishing the new URI.
    keys = (TraceTagKey.SPANS_LOCATION, TraceTagKey.ARCHIVAL_FAILURE, TraceTagKey.ARCHIVE_LOCATION)
    namespace = dict(original.__globals__, _archival_tag_keys=keys)
    source = "\n" * (first_line - 1) + source.replace(stock, candidate)
    exec(compile(source, original.__code__.co_filename, "exec"), namespace)
    replacement = MethodType(namespace[original.__name__], store)
    with patch.object(store, "_finalize_archived_trace", new=replacement):
        yield
