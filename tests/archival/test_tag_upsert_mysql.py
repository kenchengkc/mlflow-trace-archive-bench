"""Opt-in compatibility check against a disposable MySQL database."""

import json
import os
import unittest
from base64 import b64encode
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from bench.archival.tag_upsert_finalizer import tag_upsert_finalizer
from bench.shared.mlflow_driver import capture_statements, open_store


@unittest.skipUnless(os.environ.get("MLFLOW_BENCH_MYSQL_URI"), "set MLFLOW_BENCH_MYSQL_URI to run the MySQL smoke")
class MySQLTagUpsertTest(unittest.TestCase):
    def test_native_insert_and_update_publish_and_restore_archived_spans(self):
        from mlflow.entities import Span
        from mlflow.store.tracking.dbmodels.models import SqlSpan
        from mlflow.tracing.constant import SpanAttributeKey, SpansLocation, TraceTagKey
        from sqlalchemy.engine import make_url

        uri = os.environ["MLFLOW_BENCH_MYSQL_URI"]
        self.assertEqual(make_url(uri).get_backend_name(), "mysql")
        with open_store(uri) as store, TemporaryDirectory() as tmp, tag_upsert_finalizer(store):
            experiment = store.create_experiment(f"tag-upsert-{uuid4().hex}")
            root = Path(tmp).resolve()
            for existing_location in (False, True):
                with self.subTest(existing_location=existing_location):
                    trace_uuid = uuid4()
                    trace_id = f"tr-{trace_uuid.hex}"
                    span = Span.from_dict({
                        "trace_id": b64encode(trace_uuid.bytes).decode("ascii"),
                        "span_id": b64encode((1).to_bytes(8, "big")).decode("ascii"),
                        "parent_span_id": None,
                        "name": "mysql-upsert",
                        "start_time_unix_nano": 1_000_000,
                        "end_time_unix_nano": 2_000_000,
                        "attributes": {SpanAttributeKey.REQUEST_ID: json.dumps(trace_id),
                                       "fixture.payload": json.dumps(f"payload-{trace_id}")},
                        "status": {"code": "STATUS_CODE_OK"},
                    })
                    store.log_spans(experiment, [span])
                    store.set_trace_tag(trace_id, "user.keep", trace_id)
                    if existing_location:
                        store.set_trace_tag(trace_id, TraceTagKey.ARCHIVE_LOCATION, "file:///previous")
                    before = store.get_trace_info(trace_id).tags
                    with capture_statements(store.engine) as emitted:
                        self.assertTrue(store._archive_trace_candidate(
                            trace_id=trace_id, resolved_trace_archival_location=root.as_uri()))

                    statements = [(" ".join(sql.replace("`", "").split()), params) for sql, params in emitted]
                    (write, params), = [(s, p) for s, p in statements
                                        if s.startswith(("INSERT INTO trace_tags ", "UPDATE trace_tags "))]
                    self.assertIn("ON DUPLICATE KEY UPDATE", write)
                    target = (root / experiment / "traces" / trace_id / "artifacts").as_uri()
                    values = params.values() if isinstance(params, dict) else params
                    self.assertEqual(Counter(values), Counter((trace_id, trace_id, TraceTagKey.SPANS_LOCATION,
                                     TraceTagKey.ARCHIVE_LOCATION, SpansLocation.ARCHIVE_REPO.value, target)))
                    reads = [s for s, _ in statements if s.startswith("SELECT ") and " FROM trace_tags WHERE " in s]
                    # One collection read during span loading, another after the header lock.
                    self.assertEqual(len(reads), 2)
                    self.assertTrue(all("WHERE trace_tags.request_id IN (" in s for s in reads))
                    with store.ManagedSessionMaker() as session:
                        self.assertEqual(session.query(SqlSpan.content).filter_by(trace_id=trace_id).scalar(), "")
                    restored = store.get_trace(trace_id)
                    self.assertEqual(restored.info.tags, {**before, TraceTagKey.ARCHIVE_LOCATION: target,
                                     TraceTagKey.SPANS_LOCATION: SpansLocation.ARCHIVE_REPO.value})
                    self.assertEqual([s.to_dict() for s in restored.data.spans], [span.to_dict()])
