from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import replace
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

from bench.archival.drain_fixture import seed_queue, verify_readback
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, capture_statements, open_store
from bench.archival.tag_upsert_finalizer import tag_upsert_finalizer
from tests.selection.test_driver_fixture import installed_mlflow
from bench.archival.three_key_finalizer import three_key_finalizer


FINALIZERS = {"stock": lambda store: nullcontext(), "three-key": three_key_finalizer,
              "tag-upsert": tag_upsert_finalizer}


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                     "requires the driver study's MLflow and psycopg2 dependencies")
class ThreeKeyFinalizerTest(unittest.TestCase):
    def test_committed_span_update_after_upload_survives_stale_finalize_and_retry(self):
        from mlflow.entities import Span
        from mlflow.tracing.constant import SpansLocation, TraceTagKey
        from mlflow.tracing.otel.otel_archival import TRACE_ARCHIVAL_FILENAME

        for mode, install in FINALIZERS.items():
            with (self.subTest(mode=mode), local_database() as (sql, uri),
                  open_store(uri) as store, TemporaryDirectory() as tmp):
                expected = seed_queue(store, 1)
                (trace_id, trace), = expected.items()
                root, child = trace.spans
                newer_child = Span.from_dict(dict(child, name="child-updated-after-upload"))
                store.set_trace_tag(trace_id, "user.before", "preserve")
                archive_root = Path(tmp).resolve()
                archive = dict(resolved_trace_archival_location=archive_root.as_uri(),
                               broader_retention="1d", max_traces_per_pass=3)
                with install(store):
                    finalize = store.trace_store._finalize_archived_trace
                    uploaded, writer_done = Event(), Event()

                    def wait_for_writer(**kwargs):
                        uploaded.set()
                        if not writer_done.wait(30):
                            raise TimeoutError("Writer did not release archival finalization")
                        return finalize(**kwargs)

                    with (patch.object(store.trace_store, "_finalize_archived_trace", new=wait_for_writer),
                          ThreadPoolExecutor(1) as pool):
                        attempt = pool.submit(store.archive_traces, **archive)
                        try:
                            self.assertTrue(uploaded.wait(30), "Archiver did not reach finalization")
                            stale_file, = archive_root.rglob(TRACE_ARCHIVAL_FILENAME)
                            self.assertTrue(stale_file.is_file())
                            generation_query = "SELECT db_payload_generation FROM trace_info"
                            before_write = int(sql(generation_query))
                            store.log_spans(trace.experiment_id, [newer_child])
                            store.set_trace_tag(trace_id, "user.during", "committed")
                            self.assertEqual(int(sql(generation_query)), before_write + 1)
                        finally:
                            writer_done.set()
                        self.assertEqual(attempt.result(timeout=30), 0)

                    self.assertFalse(stale_file.exists())
                    self.assertEqual(sql("SELECT count(*) FROM spans WHERE content != ''"), "2")
                    expected_spans = [root, newer_child.to_dict()]
                    before_retry = store.get_trace(trace_id)
                    self.assertEqual(before_retry.info.tags[TraceTagKey.SPANS_LOCATION],
                                     SpansLocation.TRACKING_STORE.value)
                    self.assertEqual(before_retry.info.tags["user.during"], "committed")
                    self.assertEqual(sorted((s.to_dict() for s in before_retry.data.spans), key=lambda d: d["span_id"]),
                                     expected_spans)
                    self.assertEqual(store.archive_traces(**archive), 1)
                    expected[trace_id] = replace(trace, spans=expected_spans)
                    self.assertEqual(verify_readback(store, sql, expected, archive_root)["spans_read_back"], 2)
                    tags = store.get_trace_info(trace_id).tags
                    self.assertEqual((tags["user.before"], tags["user.during"]), ("preserve", "committed"))

    def test_locked_checks_and_update_of_preexisting_archive_location(self):
        from mlflow.entities import TraceState
        from mlflow.store.tracking.dbmodels.models import SqlTraceInfo
        from mlflow.tracing.constant import SpansLocation, TraceTagKey

        for mode, install in FINALIZERS.items():
            with (self.subTest(mode=mode), local_database() as (sql, uri),
                  open_store(uri) as store, TemporaryDirectory() as tmp):
                expected = seed_queue(store, 1)
                trace_id, = expected
                archive_root = Path(tmp).resolve()
                store.set_trace_tag(trace_id, "user.keep", "original")
                store.set_trace_tag(trace_id, TraceTagKey.ARCHIVE_LOCATION, "file:///superseded")
                arguments = dict(trace_id=trace_id, artifact_uri="file:///unused",
                                 db_payload_generation=int(sql("SELECT db_payload_generation FROM trace_info")))

                def set_status(status):
                    with store.ManagedSessionMaker(read_only=False) as session:
                        session.get(SqlTraceInfo, trace_id).status = status.value

                with install(store):
                    store.set_trace_tag(trace_id, TraceTagKey.ARCHIVAL_FAILURE, "")
                    with capture_statements(store.engine) as statements:
                        self.assertFalse(store.trace_store._finalize_archived_trace(**arguments))
                    self.assertTrue(any("FOR UPDATE" in s for s, _ in statements))
                    eager_params, = [params for s, params in statements if "FROM trace_tags " in " ".join(s.split())]
                    bound = {trace_id}
                    if mode == "three-key":
                        bound.update((TraceTagKey.SPANS_LOCATION, TraceTagKey.ARCHIVAL_FAILURE,
                                      TraceTagKey.ARCHIVE_LOCATION))
                    self.assertEqual(set(eager_params.values()), bound)
                    self.assertEqual(store.get_trace_info(trace_id).tags[TraceTagKey.ARCHIVAL_FAILURE], "")
                    store.delete_trace_tag(trace_id, TraceTagKey.ARCHIVAL_FAILURE)
                    set_status(TraceState.IN_PROGRESS)
                    self.assertFalse(store.trace_store._finalize_archived_trace(**arguments))
                    set_status(TraceState.OK)
                    store.set_trace_tag(trace_id, TraceTagKey.SPANS_LOCATION, SpansLocation.ARCHIVE_REPO.value)
                    self.assertFalse(store.trace_store._finalize_archived_trace(**arguments))
                    self.assertEqual(sql("SELECT count(*) FROM spans WHERE content != ''"), "2")
                    self.assertEqual(store.get_trace_info(trace_id).tags[TraceTagKey.ARCHIVE_LOCATION],
                                     "file:///superseded")
                    # Legacy DB-backed traces can omit the span-location tag.
                    store.delete_trace_tag(trace_id, TraceTagKey.SPANS_LOCATION)
                    self.assertEqual(store.archive_traces(resolved_trace_archival_location=archive_root.as_uri(),
                                                          broader_retention="1d", max_traces_per_pass=3), 1)
                    self.assertEqual(verify_readback(store, sql, expected, archive_root)["spans_read_back"], 2)
                    self.assertEqual(store.get_trace_info(trace_id).tags["user.keep"], "original")
