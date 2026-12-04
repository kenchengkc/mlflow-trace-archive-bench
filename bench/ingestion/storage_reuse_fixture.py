"""Ingest matched trace cohorts and verify their storage through stock MLflow."""
from hashlib import sha256
import json
from pathlib import Path
from unittest.mock import patch

from bench.ingestion.chunk_ingest import build_span, payload_text
from bench.selection.chunk_fixture import CUTOFF


def batch_spans(batch: int, traces: int, padding_bytes: int):
    if batch < 1 or traces < 1:
        raise ValueError("Expected a positive batch number and trace count")
    for index in range((batch - 1) * traces, batch * traces):
        yield build_span(batch, index, payload_text(batch, index, padding_bytes))


def ingest_batch(store, experiment_id: str, batch: int, traces: int, padding_bytes: int) -> None:
    """Commit each completed root span separately, with unique IDs across batches."""
    for span in batch_spans(batch, traces, padding_bytes):
        store.log_spans(experiment_id, [span])


def ingest_interleaved_seed(store, experiment_id: str, traces: int, padding_bytes: int) -> None:
    """Commit one span from each of the oldest two cohorts in turn."""
    for older, newer in zip(batch_spans(1, traces, padding_bytes), batch_spans(2, traces, padding_bytes), strict=True):
        store.log_spans(experiment_id, [older])
        store.log_spans(experiment_id, [newer])


def archive_cohort(store, archive_root: Path, cohort: int, traces: int) -> int:
    """Advance the scheduler clock so its one-day retention ends at this cohort's last trace."""
    cutoff_ms = CUTOFF + cohort * traces
    with patch.object(store, "_get_archive_traces_now_millis", return_value=cutoff_ms + 86_400_000):
        count = store.archive_traces(resolved_trace_archival_location=archive_root.as_uri(),
                                     broader_retention="1d")
    if count != traces:
        raise RuntimeError(f"Expected to archive {traces} traces in cohort {cohort}, observed {count}")
    return count


def verify_cohort_routes(sql, batches: int, traces: int, archived_through: int) -> None:
    """Check the route tags and presence of DB span content on both sides of the retention cutoff."""
    rows = sql("""
        WITH routes AS (
            SELECT h.timestamp_ms <= :cutoff AS archived, s.content = '' AS cleared,
                   loc.value AS location, uri.value IS NOT NULL AS has_uri
            FROM trace_info h
            JOIN spans s ON s.trace_id = h.request_id
            LEFT JOIN trace_tags loc ON loc.request_id = h.request_id AND loc.key = 'mlflow.trace.spansLocation'
            LEFT JOIN trace_tags uri ON uri.request_id = h.request_id AND uri.key = 'mlflow.trace.archiveLocation'
        )
        SELECT count(*), count(*) FILTER (WHERE archived), count(*) FILTER (
            WHERE cleared IS DISTINCT FROM archived OR has_uri <> archived
               OR location IS DISTINCT FROM CASE WHEN archived THEN 'ARCHIVE_REPO' ELSE 'TRACKING_STORE' END
        ) FROM routes
    """, variables={"cutoff": CUTOFF + archived_through * traces})
    if rows != f"{batches * traces}|{archived_through * traces}|0":
        raise RuntimeError(f"Incorrect cohort routes through cohort {archived_through}: total|old|misrouted={rows}")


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
                    padding_bytes: int, archived: int, *, batches: int = 2) -> dict:
    """Verify the oldest archived batches and every live span against the original inputs."""
    from mlflow.tracing.constant import SpansLocation, TraceTagKey
    from mlflow.tracing.otel.otel_archival import TRACE_ARCHIVAL_FILENAME

    rows = sql("SELECT trace_id, content = '' FROM spans").splitlines()
    cleared = dict(row.split("|") for row in rows)
    if len(rows) != batches * traces or len(cleared) != len(rows):
        raise RuntimeError("Expected one database span row per input trace")
    if not 0 <= archived <= batches:
        raise ValueError("Archived batches must be between zero and the total number of batches")
    archives = set()
    digest = sha256()
    for batch in range(1, batches + 1):
        in_archive = batch <= archived
        location = SpansLocation.ARCHIVE_REPO if in_archive else SpansLocation.TRACKING_STORE
        for original in batch_spans(batch, traces, padding_bytes):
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
