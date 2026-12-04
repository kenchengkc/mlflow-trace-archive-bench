from importlib.util import find_spec
from shutil import which
import unittest
from unittest.mock import call, patch

from bench.reads.s3_read_fixture import (
    archive_read_fixture, audit_archive_read, count_read_io, s3_transport, seed_read_fixture, verify_s3_objects,
    verify_storage_routes, verify_trace_read,
)
from bench.shared.local_postgres import local_database
from bench.shared.local_s3 import local_s3
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2")
                     and find_spec("boto3") and which("rclone"),
                     "requires the S3 study dependencies and rclone")
class ReadFixtureTest(unittest.TestCase):
    def test_archive_reads_use_s3_and_missing_payload_cannot_pass(self):
        from mlflow.tracing.otel.otel_archival import TRACE_ARCHIVAL_FILENAME

        with local_database() as (sql, uri), open_store(uri) as store, local_s3() as endpoint:
            experiment, expected = seed_read_fixture(store, 1, 65536)
            trace_id, = expected
            before = verify_storage_routes(sql, expected, experiment)
            self.assertGreater(before["database_span_bytes"], 65536)
            db = count_read_io(store, trace_id, expected, endpoint.url)
            self.assertEqual(db["s3_http_methods"], {})
            self.assertGreater(db["sql_statements"], 0)

            archive_uri = f"s3://{endpoint.bucket}/reads"
            archive_read_fixture(store, archive_uri, 1)
            after = verify_storage_routes(sql, expected, experiment, archive_uri)
            self.assertEqual(after, {"traces": 1, "cleared_span_rows": 1, "database_span_bytes": 0})
            inventory = verify_s3_objects(endpoint.client, expected, experiment, archive_uri)
            self.assertEqual(inventory["object_count"], 1)
            self.assertGreater(inventory["object_bytes"], 65536)
            archive = count_read_io(store, trace_id, expected, endpoint.url, archive_uri)
            self.assertGreater(archive["s3_http_methods"]["GET"], 0)

            with patch("bench.reads.s3_read_fixture.sleep") as wait, s3_transport(endpoint.url, 5) as attempts:
                trace = store.get_trace(trace_id)
            self.assertEqual(attempts, {"HEAD": 1, "GET": 1})
            self.assertEqual(wait.call_args_list, [call(0.005), call(0.005)])
            verify_trace_read(trace, trace_id, expected, archive_uri)

            # MLflow returns an empty span list when the archived object is missing.
            endpoint.client.delete_object(Bucket=endpoint.bucket,
                                          Key=f"reads/{experiment}/traces/{trace_id}/artifacts/{TRACE_ARCHIVAL_FILENAME}")
            with self.assertRaisesRegex(RuntimeError, "S3 objects differ"):
                verify_s3_objects(endpoint.client, expected, experiment, archive_uri)
            with self.assertRaisesRegex(RuntimeError, "Span readback differs"):
                verify_trace_read(store.get_trace(trace_id), trace_id, expected, archive_uri)
            audit = audit_archive_read(store, trace_id, expected, endpoint.url, archive_uri, missing=True)
            self.assertEqual(audit["span_count"], 0)
            self.assertEqual(audit["requests"], [{
                "method": "HEAD", "status": 404,
                "path": f"/{endpoint.bucket}/reads/{experiment}/traces/{trace_id}/artifacts/{TRACE_ARCHIVAL_FILENAME}",
            }])
