import unittest
from collections import Counter
from contextlib import nullcontext
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory

from bench.archival.drain_fixture import seed_queue, verify_readback
from bench.archival.tag_upsert_finalizer import tag_upsert_finalizer
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, capture_statements, open_store
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                     "requires the driver study's MLflow and psycopg2 dependencies")
class TagUpsertFinalizerTest(unittest.TestCase):
    def test_two_conflicting_rows_use_one_native_upsert_on_postgres_and_sqlite(self):
        from mlflow.tracing.constant import SpansLocation, TraceTagKey

        for dialect in ("postgresql", "sqlite"):
            with self.subTest(dialect=dialect), TemporaryDirectory() as tmp:
                archive = Path(tmp).resolve() / "archive"
                db = local_database() if dialect == "postgresql" else nullcontext((None, f"sqlite:///{tmp}/test.db"))
                with db as (_, uri), open_store(uri) as store:
                    expected = seed_queue(store, 1)
                    (trace_id, trace), = expected.items()
                    store.set_trace_tag(trace_id, TraceTagKey.ARCHIVE_LOCATION, "file:///previous")
                    store.set_trace_tag(trace_id, "user.capture", "unchanged")
                    with tag_upsert_finalizer(store), capture_statements(store.engine) as statements:
                        count = store.archive_traces(resolved_trace_archival_location=archive.as_uri(),
                                                     broader_retention="1d", max_traces_per_pass=3)
                    self.assertEqual(count, 1)
                    writes = [(sql, params) for sql, params in statements
                              if sql.startswith(("INSERT INTO trace_tags ", "UPDATE trace_tags "))]
                    (sql, params), = writes
                    self.assertIn("ON CONFLICT", sql)
                    self.assertIn("DO UPDATE", sql)
                    values = params.values() if isinstance(params, dict) else params
                    target = archive / trace.experiment_id / "traces" / trace_id / "artifacts"
                    self.assertEqual(Counter(values), Counter((trace_id, trace_id, TraceTagKey.SPANS_LOCATION,
                                     TraceTagKey.ARCHIVE_LOCATION, SpansLocation.ARCHIVE_REPO.value, target.as_uri())))
                    actual = store.get_trace(trace_id)
                    self.assertEqual(actual.info.tags[TraceTagKey.ARCHIVE_LOCATION], target.as_uri())
                    self.assertEqual(actual.info.tags[TraceTagKey.SPANS_LOCATION], SpansLocation.ARCHIVE_REPO.value)
                    self.assertEqual(actual.info.tags["user.capture"], "unchanged")
                    self.assertEqual(sorted((s.to_dict() for s in actual.data.spans), key=lambda doc: doc["span_id"]),
                                     trace.spans)
                    with store.engine.connect() as connection:
                        self.assertEqual(connection.exec_driver_sql("SELECT count(*) FROM spans WHERE content = ''")
                                         .scalar_one(), 2)

    def test_rejected_archive_location_rolls_back_span_clearing_and_both_tags(self):
        from mlflow.tracing.constant import TraceTagKey
        from mlflow.tracing.otel.otel_archival import TRACE_ARCHIVAL_FILENAME

        for candidate in (False, True):
            with (self.subTest(candidate=candidate), local_database() as (sql, uri),
                  open_store(uri) as store, TemporaryDirectory() as tmp):
                expected = seed_queue(store, 1)
                (trace_id, trace), = expected.items()
                archive = Path(tmp).resolve()
                arguments = dict(resolved_trace_archival_location=archive.as_uri(), broader_retention="1d",
                                 max_traces_per_pass=3)
                store.set_trace_tag(trace_id, "user.keep", "unchanged")
                original_tags = store.get_trace_info(trace_id).tags
                # The tracking-store tag may be updated; reject publishing only the archive URI.
                sql(f"ALTER TABLE trace_tags ADD CONSTRAINT refuse_archive_uri "
                    f"CHECK (key <> '{TraceTagKey.ARCHIVE_LOCATION}')")
                with tag_upsert_finalizer(store) if candidate else nullcontext():
                    with capture_statements(store.engine) as statements:
                        with self.assertLogs("mlflow.store.tracking.sqlalchemy_store", level="WARNING") as messages:
                            self.assertEqual(store.archive_traces(**arguments), 0)
                    self.assertTrue(any("refuse_archive_uri" in line for line in messages.output))
                    sql_text = [statement for statement, _ in statements]
                    clear = next(i for i, s in enumerate(sql_text) if s.startswith("UPDATE spans SET content="))
                    publish = next(i for i, s in enumerate(sql_text) if s.startswith("INSERT INTO trace_tags "))
                    self.assertLess(clear, publish)
                    self.assertEqual(list(archive.rglob(TRACE_ARCHIVAL_FILENAME)), [])
                    actual = store.get_trace(trace_id)
                    self.assertEqual(actual.info.tags, original_tags)
                    self.assertEqual(sorted((s.to_dict() for s in actual.data.spans), key=lambda doc: doc["span_id"]),
                                     trace.spans)
                    self.assertEqual(sql("SELECT count(*) FROM spans WHERE content != ''"), "2")

                    sql("ALTER TABLE trace_tags DROP CONSTRAINT refuse_archive_uri")
                    self.assertEqual(store.archive_traces(**arguments), 1)
                    self.assertEqual(verify_readback(store, sql, expected, archive)["spans_read_back"], 2)
                    self.assertEqual(store.get_trace_info(trace_id).tags["user.keep"], "unchanged")
