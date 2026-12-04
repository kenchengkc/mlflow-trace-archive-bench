from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from bench.ingestion.storage_reuse_fixture import (
    archive_cohort, ingest_batch, ingest_interleaved_seed, verify_cohort_routes, verify_readback,
)
from bench.selection.chunk_fixture import CUTOFF
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                     "requires the driver study's MLflow and psycopg2 dependencies")
class RollingFixtureTest(unittest.TestCase):
    def test_interleaved_rows_archive_at_their_own_retention_boundary(self):
        with local_database() as (sql, uri), open_store(uri) as store, TemporaryDirectory() as tmp:
            root = Path(tmp)
            experiment = store.create_experiment("rolling")
            ingest_interleaved_seed(store, experiment, 3, 0)
            times = sql("""
                SELECT h.timestamp_ms FROM spans s JOIN trace_info h ON h.request_id = s.trace_id
                ORDER BY s.ctid
            """).splitlines()
            self.assertEqual([int(t) - CUTOFF for t in times], [1, 4, 2, 5, 3, 6])
            verify_cohort_routes(sql, 2, 3, 0)
            for cycle in (1, 2):
                self.assertEqual(archive_cohort(store, root, cycle, 3), 3)
                ingest_batch(store, experiment, cycle + 2, 3, 0)
                verify_cohort_routes(sql, cycle + 2, 3, cycle)
            result = verify_readback(store, sql, experiment, root, 3, 0, archived=2, batches=4)
            self.assertEqual((result["spans_read_back"], result["archive_files_verified"]), (12, 6))

            old_id = sql("SELECT request_id FROM trace_info ORDER BY timestamp_ms LIMIT 1")
            store.set_trace_tag(old_id, "mlflow.trace.spansLocation", "TRACKING_STORE")
            with self.assertRaisesRegex(RuntimeError, "misrouted=12\\|6\\|1"):
                verify_cohort_routes(sql, 4, 3, 2)
