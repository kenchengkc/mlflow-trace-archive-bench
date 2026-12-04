"""Exercise real object states on the disposable rclone archive used by the study."""
from contextlib import closing

from bench.reads.s3_read_fixture import archive_object_key
from bench.reads.sdk_integrity import _crc32_base64


def archive_states(endpoint, archive_uri, experiment_id, trace_id):
    """Yield checked storage evidence for one archived span, then restore its original bytes."""
    from botocore.exceptions import ClientError, FlexibleChecksumError
    from google.protobuf.message import DecodeError
    from opentelemetry.proto.trace.v1.trace_pb2 import TracesData

    key = archive_object_key(archive_uri, experiment_id, trace_id)
    obj = {"Bucket": endpoint.bucket, "Key": key}
    path = endpoint.objects_dir / endpoint.bucket / key
    original = path.read_bytes()
    if original.count(b"ingestion-root") != 1:
        raise ValueError("Expected one identifiable span name in the archived fixture")
    changed = original.replace(b"ingestion-root", b"Ingestion-root")
    malformed = b"\xff"

    def inspect(state, stored_bytes):
        try:
            response = endpoint.client.get_object(**obj, ChecksumMode="ENABLED")
        except ClientError as error:
            status = error.response["ResponseMetadata"]["HTTPStatusCode"]
            if state != "missing" or status != 404:
                raise
            return {"http_status": status, "s3_error_code": error.response["Error"]["Code"]}

        status = response["ResponseMetadata"]["HTTPStatusCode"]
        with closing(response["Body"]) as body:
            if state == "missing" or status != 200 or path.read_bytes() != stored_bytes:
                raise RuntimeError(f"Unexpected stored object in {state}")
            crc = _crc32_base64(stored_bytes)
            advertised = response.get("ChecksumCRC32")
            expected_crc = _crc32_base64(original) if state == "checksum_mismatch" else crc
            if response["ContentLength"] != len(stored_bytes) or advertised != expected_crc:
                raise RuntimeError(f"Unexpected object length or CRC32 in {state}")
            evidence = {"http_status": status, "content_length": response["ContentLength"],
                        "stored_crc32": advertised, "actual_crc32": crc}
            try:
                payload = body.read()
            except FlexibleChecksumError as error:
                if state != "checksum_mismatch" or advertised == crc:
                    raise
                evidence["sdk_error"] = type(error).__name__
                return evidence
            if state == "checksum_mismatch" or payload != stored_bytes:
                raise RuntimeError(f"Unexpected S3 body in {state}")
            try:
                TracesData.FromString(payload)
            except DecodeError as error:
                if state != "invalid_protobuf":
                    raise
                evidence["protobuf_error"] = type(error).__name__
            else:
                if state == "invalid_protobuf":
                    raise RuntimeError("Malformed fixture unexpectedly parsed as a protobuf")
            return evidence

    yield "clean", inspect("clean", original)
    try:
        # A disk mutation preserves rclone's original checksum metadata.
        path.write_bytes(changed)
        yield "checksum_mismatch", inspect("checksum_mismatch", changed)
        endpoint.client.put_object(**obj, Body=malformed, ChecksumAlgorithm="CRC32")
        yield "invalid_protobuf", inspect("invalid_protobuf", malformed)
        endpoint.client.delete_object(**obj)
        yield "missing", inspect("missing", None)
    finally:
        endpoint.client.put_object(**obj, Body=original, ChecksumAlgorithm="CRC32")
    yield "restored", inspect("restored", original)
