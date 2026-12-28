"""Apply the proposed MLflow tag-write patch to one benchmark store."""

from contextlib import contextmanager
from inspect import getsourcelines
from pathlib import Path
from textwrap import dedent
from types import MethodType
from unittest.mock import patch


PATCH = Path(__file__).resolve().parents[2] / "upstream" / "trace-archive-tag-upsert.patch"


@contextmanager
def tag_upsert_finalizer(store):
    """Install the same single-hunk change that contributors can apply with git."""
    store = store.trace_store
    original = store._finalize_archived_trace.__func__
    lines, first_line = getsourcelines(original)
    source = "".join(lines)
    # Match the surrounding statements as well as the lines the patch removes.
    _, hunk = PATCH.read_text(encoding="utf-8").split("\n@@ ")
    hunk_lines = hunk.splitlines(keepends=True)[1:]
    before = "".join(line[1:] for line in hunk_lines if line[0] in " -")
    after = "".join(line[1:] for line in hunk_lines if line[0] in " +")
    if not before or source.count(before) != 1:
        raise RuntimeError("The tag upsert patch does not match the installed MLflow finalizer")
    source = "\n" * (first_line - 1) + dedent(source.replace(before, after, 1))
    namespace = dict(original.__globals__)
    exec(compile(source, original.__code__.co_filename, "exec"), namespace)
    replacement = MethodType(namespace[original.__name__], store)
    with patch.object(store, "_finalize_archived_trace", new=replacement):
        yield
