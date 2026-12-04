from importlib.util import find_spec
from pathlib import Path
from shutil import which
from tempfile import TemporaryDirectory
import unittest

from bench.reads.batch_recovery_study import malformed_archive
from bench.reads.s3_read_fixture import archive_object_key, archive_read_fixture, s3_transport, seed_read_fixture, verify_trace_read
from bench.shared.local_postgres import local_database
from bench.shared.local_s3 import local_s3
from bench.shared.mlflow_driver import MLFLOW_VERSION, capture_statements, open_store
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(
    installed_mlflow == MLFLOW_VERSION and find_spec("boto3") and find_spec("psycopg2")
    and which("rclone") and which("initdb"), "requires the S3 and PostgreSQL study dependencies",
)
class MixedStorageBatchTest(unittest.TestCase):
    def test_partial_results_preserve_batched_sql_and_live_spans_after_archive_error(self):
        from mlflow.tracing.constant import TraceTagKey
        from sqlalchemy.engine import Engine

        from bench.reads.partial_batch_api import partial_api

        with local_database() as (_, uri), local_s3() as endpoint, TemporaryDirectory() as tmp:
            archive_uri = f"s3://{endpoint.bucket}/mixed"
            with open_store(uri) as store:
                experiment, expected = seed_read_fixture(store, 4, 128)
                archive_read_fixture(store, archive_uri, 2)
                archived = [i for i in expected if TraceTagKey.ARCHIVE_LOCATION in store.get_trace_info(i).tags]
            live = [i for i in expected if i not in archived]
            self.assertEqual((len(archived), len(live)), (2, 2))
            bad, good = archived
            ids = [live[1], bad, live[0], good]
            keys = {i: archive_object_key(archive_uri, experiment, i) for i in archived}
            with partial_api(uri, Path(tmp).as_uri()) as api:
                with capture_statements(Engine) as stock_sql:
                    status, _, records = api.fetch("batch", ids)
                self.assertEqual(status, 200)
                self.assertEqual(list(records), ids)
                with capture_statements(Engine) as partial_sql:
                    traces, errors = api.fetch_partial(ids)
                self.assertTrue(stock_sql)
                self.assertEqual(stock_sql, partial_sql)
                self.assertEqual([t.info.trace_id for t in traces], ids)
                self.assertEqual(errors, {})

                with malformed_archive(endpoint.client, endpoint.bucket, keys[bad]):
                    self.assertEqual(api.fetch("batch", ids), (500, "INVALID_STATE", None))
                    events = []
                    with s3_transport(endpoint.url, 0, record=events):
                        traces, errors = api.fetch_partial(ids)
                    self.assertEqual(errors, {bad: "INVALID_STATE"})
                    self.assertEqual([t.info.trace_id for t in traces], [live[1], live[0], good])
                    for t in traces:
                        i = t.info.trace_id
                        verify_trace_read(t, i, expected, archive_uri if i == good else None)
                    self.assertEqual(
                        [(e["method"], e["status"], e["path"]) for e in events],
                        [(method, 200, f"/{endpoint.bucket}/{keys[i]}")
                         for i in (bad, good) for method in ("HEAD", "GET")],
                    )
