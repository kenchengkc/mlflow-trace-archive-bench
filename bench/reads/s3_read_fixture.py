"""Seed identical trace fixtures and verify PostgreSQL and S3 archive reads."""
from collections import Counter
from contextlib import contextmanager
import json
from time import perf_counter_ns, sleep
from urllib.parse import unquote, urlsplit
from unittest.mock import patch

from bench.ingestion.storage_reuse_fixture import batch_spans
from bench.shared.mlflow_driver import capture_statements


def _header(info):
    """Return the public header fields common to both storage paths."""
    from mlflow.tracing.constant import TraceTagKey

    header = info.to_dict()
    header["tags"] = {k: v for k, v in info.tags.items()
                      if k not in (TraceTagKey.SPANS_LOCATION, TraceTagKey.ARCHIVE_LOCATION)}
    return header


def boundary_padding_bytes(object_bytes):
    """Measure protobuf framing with the same span shape and ASCII attribute as the fixture."""
    from bench.ingestion.chunk_ingest import build_span
    from mlflow.tracing.otel.otel_archival import spans_to_traces_data_pb

    probe = build_span(1, 0, "A" * object_bytes)
    overhead = len(spans_to_traces_data_pb([probe])) - object_bytes
    return object_bytes - overhead


def seed_read_fixture(store, traces, padding_bytes):
    """Save the input spans and stock MLflow headers before cloning the fixture."""
    experiment_id = store.create_experiment("read-latency")
    expected = {}
    for span in batch_spans(1, traces, padding_bytes):
        store.log_spans(experiment_id, [span])
        info = store.get_trace_info(span.trace_id)
        if info.trace_id != span.trace_id or info.experiment_id != experiment_id:
            raise RuntimeError(f"Seed trace identity differs from input for {span.trace_id}")
        expected[span.trace_id] = {"span": span.to_dict(), "header": _header(info),
                                   "experiment_id": experiment_id}
    return experiment_id, expected


def archive_read_fixture(store, archive_uri, traces):
    count = store.archive_traces(resolved_trace_archival_location=archive_uri,
                                 broader_retention="1d", max_traces_per_pass=traces)
    if count != traces:
        raise RuntimeError(f"Expected {traces} archived traces, observed {count}")


def _archive_directory(archive_uri, experiment_id, trace_id):
    return f"{archive_uri.rstrip('/')}/{experiment_id}/traces/{trace_id}/artifacts"


def archive_object_key(archive_uri, experiment_id, trace_id):
    from mlflow.tracing.otel.otel_archival import TRACE_ARCHIVAL_FILENAME

    directory = _archive_directory(archive_uri, experiment_id, trace_id)
    return f"{urlsplit(directory).path.lstrip('/')}/{TRACE_ARCHIVAL_FILENAME}"


def verify_storage_routes(sql, expected, experiment_id, archive_uri=None, *, spans_per_trace=1):
    """Check each trace's SQL payload, source tag and exact archive directory."""
    from mlflow.tracing.constant import SpansLocation

    rows = json.loads(sql("""
        SELECT coalesce(json_agg(json_build_array(s.trace_id, octet_length(s.content),
                                                  location.value, archive.value)), '[]'::json)
        FROM spans s
        LEFT JOIN trace_tags location ON location.request_id = s.trace_id
            AND location.key = 'mlflow.trace.spansLocation'
        LEFT JOIN trace_tags archive ON archive.request_id = s.trace_id
            AND archive.key = 'mlflow.trace.archiveLocation'
    """))
    counts = Counter(row[0] for row in rows)
    if counts.keys() != set(expected) or any(n != spans_per_trace for n in counts.values()):
        raise RuntimeError("Database span rows differ from the expected traces")
    source = SpansLocation.ARCHIVE_REPO if archive_uri else SpansLocation.TRACKING_STORE
    for trace_id, size, stored_source, stored_uri in rows:
        uri = _archive_directory(archive_uri, experiment_id, trace_id) if archive_uri else None
        if (size is None or (size == 0) != bool(archive_uri)
                or stored_source != source.value or stored_uri != uri):
            raise RuntimeError(f"Unexpected database content or storage route for {trace_id}")
    return {"traces": len(counts), "cleared_span_rows": sum(row[1] == 0 for row in rows),
            "database_span_bytes": sum(row[1] for row in rows)}


def verify_s3_objects(client, expected, experiment_id, archive_uri, *, expected_size_bytes=None):
    """Verify the protobuf keys, their total bytes and any exact per-object size."""
    uri = urlsplit(archive_uri)
    prefix = uri.path.strip("/")
    prefix = prefix + "/" if prefix else ""
    keys = {archive_object_key(archive_uri, experiment_id, trace_id) for trace_id in expected}
    found = {}
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=uri.netloc, Prefix=prefix):
        for obj in page.get("Contents", ()):
            found[obj["Key"]] = obj["Size"]
    if keys != found.keys() or any(size <= 0 for size in found.values()):
        raise RuntimeError("Stored S3 objects differ from expected nonempty trace archives")
    if expected_size_bytes is not None and any(size != expected_size_bytes for size in found.values()):
        raise RuntimeError(f"Expected every archived protobuf to occupy {expected_size_bytes} bytes")
    return {"object_count": len(found), "object_bytes": sum(found.values())}


def verify_trace_read(trace, trace_id, expected, archive_uri=None, *, missing=False):
    """Compare every span field, public trace header and route outside the timer."""
    from mlflow.tracing.constant import SpansLocation, TraceTagKey

    original = expected[trace_id]
    source = SpansLocation.ARCHIVE_REPO if archive_uri else SpansLocation.TRACKING_STORE
    uri = _archive_directory(archive_uri, original["experiment_id"], trace_id) if archive_uri else None
    if (trace.info.trace_id != trace_id or trace.info.experiment_id != original["experiment_id"]
            or trace.info.tags.get(TraceTagKey.SPANS_LOCATION) != source.value
            or trace.info.tags.get(TraceTagKey.ARCHIVE_LOCATION) != uri
            or _header(trace.info) != original["header"]):
        raise RuntimeError(f"Trace header or storage route differs for {trace_id}")
    if missing:
        if trace.data.spans:
            raise RuntimeError(f"Missing archived object unexpectedly returned spans for {trace_id}")
    elif len(trace.data.spans) != 1 or trace.data.spans[0].to_dict() != original["span"]:
        raise RuntimeError(f"Span readback differs from the input for {trace_id}")


@contextmanager
def s3_transport(endpoint_url, delay_ms, *, record=None, waits_ns=None):
    """Add one fixed wait before each real S3 HTTP attempt, including worker-thread calls."""
    from botocore.httpsession import URLLib3Session

    if delay_ms < 0:
        raise ValueError("S3 request delay must be nonnegative")
    endpoint = urlsplit(endpoint_url)
    send = URLLib3Session.send
    seconds = delay_ms / 1000
    attempts = Counter()

    def send_to_endpoint(session, request):
        url = urlsplit(request.url)
        if (url.scheme, url.netloc) != (endpoint.scheme, endpoint.netloc):
            raise RuntimeError("S3 read used an unexpected endpoint")
        if seconds:
            start = perf_counter_ns()
            sleep(seconds)
            if waits_ns is not None:
                waits_ns.append(perf_counter_ns() - start)
        attempts[request.method] += 1
        response = send(session, request)
        if record is not None:
            record.append({"method": request.method, "path": unquote(url.path), "status": response.status_code})
        return response

    with patch.object(URLLib3Session, "send", send_to_endpoint):
        yield attempts


def audit_archive_read(store, trace_id, expected, endpoint_url, archive_uri=None, *, missing=False):
    """Verify the returned trace, SQL activity, and HTTP responses for one untimed read."""
    requests = []
    with s3_transport(endpoint_url, 0, record=requests), capture_statements(store.engine) as statements:
        trace = store.get_trace(trace_id)
    verify_trace_read(trace, trace_id, expected, archive_uri, missing=missing)
    if archive_uri:
        key = archive_object_key(archive_uri, expected[trace_id]["experiment_id"], trace_id)
        object_path = f"/{urlsplit(archive_uri).netloc}/{key}"
        if not requests or any(r["path"] != object_path for r in requests):
            raise RuntimeError(f"Unexpected S3 object request for {trace_id}: {requests}")
        if missing:
            if any(r["status"] != 404 for r in requests):
                raise RuntimeError(f"Expected a missing-object response for {trace_id}: {requests}")
        elif not any(r["method"] == "GET" and r["status"] in (200, 206) for r in requests):
            raise RuntimeError(f"Missing successful S3 object GET for {trace_id}")
    elif requests:
        raise RuntimeError("PostgreSQL read unexpectedly sent an S3 request")
    return {"sql_statements": len(statements), "requests": requests, "span_count": len(trace.data.spans)}


def count_read_io(store, trace_id, expected, endpoint_url, archive_uri=None):
    """Summarize observed SQL and HTTP calls for the PostgreSQL versus S3 study."""
    audit = audit_archive_read(store, trace_id, expected, endpoint_url, archive_uri)
    return {"sql_statements": audit["sql_statements"],
            "s3_http_methods": dict(Counter(r["method"] for r in audit["requests"]))}
