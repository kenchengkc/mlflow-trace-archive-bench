import unittest
from contextlib import nullcontext
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory

from bench.archival.drain_fixture import seed_queue, verify_readback
from bench.archival.drain_measure import measure_drain
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, capture_statements, open_store
from tests.selection.test_driver_fixture import installed_mlflow
from bench.archival.three_key_counts import count_pass_sql


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                     "requires the driver study's MLflow and psycopg2 dependencies")
class ThreeKeyCountsTest(unittest.TestCase):
    def test_actual_rows_and_lookups_for_uneven_tags_and_existing_archive_location(self):
        from mlflow.store.tracking.dbmodels.models import SqlTraceTag
        from mlflow.tracing.constant import TraceTagKey
        from bench.archival.three_key_finalizer import three_key_finalizer

        for filtered in (False, True):
            with self.subTest(filtered=filtered), local_database() as (sql, uri), open_store(uri) as store:
                traces = seed_queue(store, 4)
                ids = list(traces)
                with store.ManagedSessionMaker() as session:
                    session.add_all(SqlTraceTag(request_id=trace_id, key=f"extra-{n}", value="kept")
                                    for i, trace_id in enumerate(ids) for n in range(i))
                    session.add(SqlTraceTag(request_id=ids[0], key=TraceTagKey.ARCHIVE_LOCATION,
                                            value="previous-archive-location"))

                with TemporaryDirectory() as tmp, three_key_finalizer(store) if filtered else nullcontext():
                    root = Path(tmp).resolve()
                    with count_pass_sql(store) as counts:
                        with capture_statements(store.engine) as statements:
                            passes = measure_drain(store, root.as_uri(), traces)
                        readback = verify_readback(store, sql, traces, root)

                self.assertEqual([p["archived_count"] for p in passes], [3, 1, 0])
                self.assertEqual(readback["spans_read_back"], 8)
                self.assertEqual(sum(row["sql_statements"] for row in counts), len(statements))
                self.assertTrue(all(row["sql_statements"] > row["finalizer_sql_statements"] for row in counts))
                self.assertEqual([row["tag_selects"] for row in counts], [3, 1, 0])
                # The location already loaded for the first trace avoids its merge lookup.
                self.assertEqual([row["tag_lookups"] for row in counts], [2, 1, 0])
                self.assertEqual([row["finalizer_sql_statements"] for row in counts], [23, 8, 0])
                self.assertEqual([row["tag_rows"] for row in counts], [4, 1, 0] if filtered else [10, 5, 0])
