"""Check MLflow readback when a stored span byte changes under its original S3 checksum."""
from base64 import b64encode
from contextlib import closing, nullcontext
from tempfile import TemporaryDirectory
from zlib import crc32

from bench.reads.multipart_fault import download_proxy
from bench.reads.s3_read_fixture import archive_object_key, archive_read_fixture, seed_read_fixture, verify_trace_read
from bench.reads.sdk_read_mode import sdk_read_modes
from bench.shared.mlflow_driver import open_store


def _crc32_base64(data):
    return b64encode(crc32(data).to_bytes(4, "big")).decode("ascii")


def check_integrity(endpoint):
    """Change one byte in the disposable rclone backing file, leaving S3 metadata intact."""
    from botocore.exceptions import FlexibleChecksumError
    from bench.reads.single_get import managed_fallback

    with TemporaryDirectory() as tmp, open_store(f"sqlite:///{tmp}/traces.db") as store:
        experiment, expected = seed_read_fixture(store, 1, 0)
        trace_id, = expected
        uri = f"s3://{endpoint.bucket}/checksum-study"
        archive_read_fixture(store, uri, 1)
        key = archive_object_key(uri, experiment, trace_id)
        path = endpoint.objects_dir / endpoint.bucket / key
        original = path.read_bytes()
        before = expected[trace_id]["span"]["name"]
        if before != "ingestion-root" or original.count(before.encode()) != 1:
            raise RuntimeError("Expected one identifiable span name in the archived protobuf")
        after = "Ingestion-root"
        changed = original.replace(before.encode(), after.encode())
        changed_expected = {trace_id: {**expected[trace_id], "span": {**expected[trace_id]["span"], "name": after}}}
        checksum = _crc32_base64(original)

        with download_proxy(endpoint.url) as proxy, sdk_read_modes(proxy.url) as readers:
            def read_all(state):
                results = {}
                for mode in (*readers, "managed_fallback"):
                    fallback = mode == "managed_fallback"
                    with (readers["when_supported" if fallback else mode](),
                          managed_fallback() if fallback else nullcontext(),
                          proxy.observe(f"/{endpoint.bucket}/{key}") as requests):
                        trace = store.get_trace(trace_id)
                    empty = state == "missing" or (state == "changed" and mode != "when_required")
                    oracle = changed_expected if state == "changed" and not empty else expected
                    verify_trace_read(trace, trace_id, oracle, uri, missing=empty)
                    if state == "missing":
                        methods = ["HEAD"] if mode == "when_supported" else ["GET"]
                        if [r["method"] for r in requests] != methods or requests[0]["status"] != 404:
                            raise RuntimeError(f"Unexpected {mode} missing-object requests: {requests}")
                    elif fallback and [r["method"] for r in requests] != ["GET"]:
                        raise RuntimeError(f"Unexpected fallback on {state} control: {requests}")
                    results[mode] = {"span_count": len(trace.data.spans),
                                     "span_name": trace.data.spans[0].name if trace.data.spans else None,
                                     "requests": requests}
                return results

            clean = read_all("clean")
            try:
                path.write_bytes(changed)
                # Read with stock botocore directly to identify the error MLflow maps to empty spans.
                response = endpoint.client.get_object(Bucket=endpoint.bucket, Key=key)
                with closing(response["Body"]) as body:
                    if response.get("ChecksumCRC32") != checksum:
                        raise RuntimeError("The S3 response did not preserve the original CRC32")
                    try:
                        body.read()
                    except FlexibleChecksumError:
                        pass
                    else:
                        raise RuntimeError("Expected botocore to reject the changed object")
                altered = read_all("changed")
            finally:
                path.write_bytes(original)
            restored = read_all("restored")
            endpoint.client.delete_object(Bucket=endpoint.bucket, Key=key)
            missing = read_all("missing")
        return {"tracking_store": "SQLite", "object_bytes": len(original),
                "stored_crc32": checksum, "changed_crc32": _crc32_base64(changed),
                "direct_sdk_error": "FlexibleChecksumError", "clean": clean, "changed": altered,
                "restored": restored, "missing": missing}
