"""Ingest two matched trace batches and verify their storage through stock MLflow."""
from hashlib import sha256
import json
from pathlib import Path

from chunk_ingest import build_span, payload_text


def _spans(batch: int, traces: int, padding_bytes: int):
    if batch not in (1, 2) or traces < 1:
        raise ValueError("Expected batch 1 or 2 and a positive number of traces")
    for index in range((batch - 1) * traces, batch * traces):
        yield build_span(batch, index, payload_text(batch, index, padding_bytes))


def ingest_batch(store, experiment_id: str, batch: int, traces: int, padding_bytes: int) -> None:
    """Commit each completed root span separately, with unique IDs across batches."""
    for span in _spans(batch, traces, padding_bytes):
        store.log_spans(experiment_id, [span])


def archive_first_batch(store, archive_root: Path, traces: int) -> int:
    """Archive the original batch before any second-batch traces are present."""
    count = store.archive_traces(
        resolved_trace_archival_location=archive_root.as_uri(),
        broader_retention="1d",
        max_traces_per_pass=traces,
    )
    if count != traces:
        raise RuntimeError(f"Expected {traces} archived traces, observed {count}")
    return count


def verify_readback(store, sql, experiment_id: str, archive_root: Path, traces: int,
                    padding_bytes: int, archived: bool) -> dict:
    """Check each stored location and every field of the span returned by MLflow."""
    from mlflow.tracing.constant import SpansLocation, TraceTagKey
    from mlflow.tracing.otel.otel_archival import TRACE_ARCHIVAL_FILENAME

    rows = sql("SELECT trace_id, content = '' FROM spans").splitlines()
    cleared = dict(row.split("|") for row in rows)
    if len(rows) != 2 * traces or len(cleared) != len(rows):
        raise RuntimeError("Expected one database span row per input trace")
    archives = set()
    digest = sha256()
    for batch in (1, 2):
        in_archive = archived and batch == 1
        location = SpansLocation.ARCHIVE_REPO if in_archive else SpansLocation.TRACKING_STORE
        for original in _spans(batch, traces, padding_bytes):
            trace_id = original.trace_id
            trace = store.get_trace(trace_id)
            if (trace.info.trace_id != trace_id or trace.info.experiment_id != experiment_id
                    or trace.info.request_time != original.start_time_ns // 1_000_000
                    or trace.info.tags.get(TraceTagKey.SPANS_LOCATION) != location.value
                    or cleared.get(trace_id) != ("t" if in_archive else "f")):
                raise RuntimeError(f"Incorrect trace metadata or database payload location for {trace_id}")
            uri = trace.info.tags.get(TraceTagKey.ARCHIVE_LOCATION)
            if in_archive:
                directory = archive_root / experiment_id / "traces" / trace_id / "artifacts"
                if uri != directory.as_uri():
                    raise RuntimeError(f"Incorrect archive URI for {trace_id}")
                archives.add(directory / TRACE_ARCHIVAL_FILENAME)
            elif uri is not None:
                raise RuntimeError(f"Unexpected archive URI for {trace_id}")
            if len(trace.data.spans) != 1:
                raise RuntimeError(f"Expected one span for {trace_id}")
            doc = trace.data.spans[0].to_dict()
            if doc != original.to_dict():
                raise RuntimeError(f"Span readback differs from the original for {trace_id}")
            digest.update(json.dumps(doc, sort_keys=True, separators=(",", ":")).encode("utf-8"))
            digest.update(b"\n")
    if archives != {path for path in archive_root.rglob("*") if path.is_file()}:
        raise RuntimeError("Archive file inventory differs from the expected trace IDs")
    return {
        "traces_read_back": len(rows),
        "spans_read_back": len(rows),
        "database_span_payloads_cleared": len(archives),
        "tracking_store_traces": len(rows) - len(archives),
        "archive_files_verified": len(archives),
        "span_readback_sha256": digest.hexdigest(),
    }
