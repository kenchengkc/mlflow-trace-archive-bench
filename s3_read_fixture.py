"""Seed identical trace fixtures and verify PostgreSQL and S3 archive reads."""
from collections import Counter
import json
from urllib.parse import unquote, urlsplit
from unittest.mock import patch

from mlflow_driver import capture_statements
from storage_reuse_fixture import batch_spans


def _header(info):
    """Return the public header fields common to both storage paths."""
    from mlflow.tracing.constant import TraceTagKey

    header = info.to_dict()
    header["tags"] = {k: v for k, v in info.tags.items()
                      if k not in (TraceTagKey.SPANS_LOCATION, TraceTagKey.ARCHIVE_LOCATION)}
    return header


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


def verify_storage_routes(sql, expected, experiment_id, archive_uri=None):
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
    if len(rows) != len(expected) or {row[0] for row in rows} != expected.keys():
        raise RuntimeError("Database span rows differ from the seeded one-span traces")
    source = SpansLocation.ARCHIVE_REPO if archive_uri else SpansLocation.TRACKING_STORE
    for trace_id, size, stored_source, stored_uri in rows:
        uri = _archive_directory(archive_uri, experiment_id, trace_id) if archive_uri else None
        if (size is None or (size == 0) != bool(archive_uri)
                or stored_source != source.value or stored_uri != uri):
            raise RuntimeError(f"Unexpected database content or storage route for {trace_id}")
    return {"traces": len(rows), "cleared_span_rows": sum(row[1] == 0 for row in rows),
            "database_span_bytes": sum(row[1] for row in rows)}


def verify_s3_objects(client, expected, experiment_id, archive_uri):
    """Verify every protobuf key under this trial's prefix and count its stored bytes."""
    from mlflow.tracing.otel.otel_archival import TRACE_ARCHIVAL_FILENAME

    uri = urlsplit(archive_uri)
    prefix = uri.path.strip("/")
    prefix = prefix + "/" if prefix else ""
    keys = {f"{prefix}{experiment_id}/traces/{trace_id}/artifacts/{TRACE_ARCHIVAL_FILENAME}"
            for trace_id in expected}
    found = {}
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=uri.netloc, Prefix=prefix):
        for obj in page.get("Contents", ()):
            found[obj["Key"]] = obj["Size"]
    if keys != found.keys() or any(size <= 0 for size in found.values()):
        raise RuntimeError("Stored S3 objects differ from expected nonempty trace archives")
    return {"object_count": len(found), "object_bytes": sum(found.values())}


def verify_trace_read(trace, trace_id, expected, archive_uri=None):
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
    if len(trace.data.spans) != 1 or trace.data.spans[0].to_dict() != original["span"]:
        raise RuntimeError(f"Span readback differs from the input for {trace_id}")


def count_read_io(store, trace_id, expected, endpoint_url, archive_uri=None):
    """Observe SQL and actual botocore HTTP sends during one separate, verified read."""
    from botocore.httpsession import URLLib3Session
    from mlflow.tracing.otel.otel_archival import TRACE_ARCHIVAL_FILENAME

    endpoint = urlsplit(endpoint_url)
    send = URLLib3Session.send
    requests = []

    def capture(session, request):
        url = urlsplit(request.url)
        if (url.scheme, url.netloc) != (endpoint.scheme, endpoint.netloc):
            raise RuntimeError("Diagnostic read used an unexpected endpoint")
        response = send(session, request)
        requests.append((request.method, unquote(url.path), response.status_code))
        return response

    with patch.object(URLLib3Session, "send", capture), capture_statements(store.engine) as statements:
        trace = store.get_trace(trace_id)
    verify_trace_read(trace, trace_id, expected, archive_uri)
    if archive_uri:
        directory = _archive_directory(archive_uri, expected[trace_id]["experiment_id"], trace_id)
        uri = urlsplit(directory)
        object_path = f"/{uri.netloc}{uri.path}/{TRACE_ARCHIVAL_FILENAME}"
        if not any(method == "GET" and path == object_path and status in (200, 206)
                   for method, path, status in requests):
            raise RuntimeError(f"Missing successful S3 object GET for {trace_id}")
    elif requests:
        raise RuntimeError("PostgreSQL read unexpectedly sent an S3 request")
    return {"sql_statements": len(statements),
            "s3_http_methods": dict(Counter(method for method, _, _ in requests))}
