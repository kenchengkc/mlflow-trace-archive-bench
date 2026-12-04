from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

from bench.reads.s3_read_fixture import archive_read_fixture, seed_read_fixture, verify_trace_read
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store
from tests.selection.test_driver_fixture import installed_mlflow


BATCH_PATH = "/api/3.0/mlflow/traces/batchGet"
OPT_IN = {"X-MLflow-Bench-Partial-Results": "1"}


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION, "requires pinned MLflow")
class PartialBatchAPITest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from bench.reads.partial_batch_api import partial_api

        stack = ExitStack()
        cls.addClassCleanup(stack.close)
        tmp = Path(stack.enter_context(TemporaryDirectory()))
        db_uri = f"sqlite:///{tmp}/db"
        archives = tmp / "archives"
        cls.archive_uri = archives.as_uri()
        with open_store(db_uri) as store:
            cls.experiment, cls.expected = seed_read_fixture(store, 6, 0)
            archive_read_fixture(store, cls.archive_uri, 6)
        cls.ids = list(cls.expected)
        _, bad, _, missing, empty, wrong_shape = cls.ids
        paths = {i: next(archives.glob(f"*/traces/{i}/artifacts/traces.pb")) for i in cls.ids}
        paths[bad].write_bytes(b"\xff")
        paths[missing].unlink()
        paths[empty].write_bytes(b"")
        # Valid protobuf with a ResourceSpans group that contains no ScopeSpans.
        paths[wrong_shape].write_bytes(b"\x0a\x00")
        cls.api = stack.enter_context(partial_api(db_uri, (tmp / "artifacts").as_uri()))

    def request(self, ids, *, headers=None, **params):
        return self.api.session.get(self.api.url + BATCH_PATH, params={"trace_ids": ids, **params},
                                    headers=headers, timeout=10)

    def test_reports_only_decode_errors_and_preserves_stock_empty_spans_and_order(self):
        first, bad, last, missing, *_ = self.ids
        ids = [last, bad, "tr-" + "f" * 32, first, missing]
        with self.request(ids, headers=OPT_IN) as response:
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()["trace_errors"], {bad: "INVALID_STATE"})
        traces, errors = self.api.fetch_partial(ids)
        self.assertEqual(errors, {bad: "INVALID_STATE"})
        self.assertEqual([t.info.trace_id for t in traces], [last, first, missing])
        for t in traces:
            ident = t.info.trace_id
            verify_trace_read(t, ident, self.expected, self.archive_uri, missing=ident == missing)

    def test_legacy_and_other_routes_keep_stock_status_and_body(self):
        first, bad, *_ = self.ids
        for headers in (None, {"X-MLflow-Bench-Partial-Results": "0"}):
            with self.request([first, bad], headers=headers) as response:
                self.assertEqual(response.status_code, 500)
                self.assertEqual(response.json()["error_code"], "INVALID_STATE")
                self.assertNotIn("trace_errors", response.json())
        with self.request([first]) as clean:
            self.assertEqual(clean.status_code, 200)
            self.assertNotIn("trace_errors", clean.json())
        with self.api.session.get(self.api.url + BATCH_PATH.replace("batchGet", "get"),
                                  params={"trace_id": bad}, headers=OPT_IN, timeout=10) as single:
            self.assertEqual(single.status_code, 500)
            self.assertNotIn("trace_errors", single.json())

    def test_out_of_scope_trace_ids_are_absent_from_errors_and_results(self):
        first, bad, *_ = self.ids
        with self.request([first, bad], headers=OPT_IN, experiment_ids=["0"]) as response:
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json().get("traces", []), [])
            self.assertEqual(response.json()["trace_errors"], {})
            self.assertNotIn(bad, response.text)
        with self.request([first, bad], headers=OPT_IN, experiment_ids=[self.experiment]) as response:
            self.assertEqual(response.json()["trace_errors"], {bad: "INVALID_STATE"})

    def test_other_invalid_state_aborts_even_after_a_per_trace_decode_error(self):
        first, bad, _, _, empty, wrong_shape = self.ids
        for other_failure in (empty, wrong_shape):
            with self.subTest(id=other_failure), self.request([first, bad, other_failure], headers=OPT_IN) as response:
                self.assertEqual(response.status_code, 500)
                self.assertEqual(response.json()["error_code"], "INVALID_STATE")
                self.assertNotIn("trace_errors", response.json())
                self.assertNotIn("traces", response.json())
        with self.request([first], headers=OPT_IN) as clean:
            self.assertEqual(clean.json()["trace_errors"], {})

    def test_overlapping_requests_keep_each_errors_map_private(self):
        from mlflow.server import app
        from mlflow.store.tracking.sqlalchemy_store import SqlAlchemyStore

        first, bad, *_ = self.ids
        barrier = Barrier(2, timeout=10)
        original = SqlAlchemyStore._get_spans_with_trace_info

        def synchronized(store, info, spans, allow_partial=True):
            if info.trace_id == first:
                barrier.wait()
            return original(store, info, spans, allow_partial)

        def read(ids):
            with app.test_client() as client:
                response = client.get(BATCH_PATH, query_string={"trace_ids": ids}, headers=OPT_IN)
                self.assertEqual(response.status_code, 200)
                return response.get_json()["trace_errors"]

        with patch.object(SqlAlchemyStore, "_get_spans_with_trace_info", synchronized), ThreadPoolExecutor(2) as pool:
            dirty = pool.submit(read, [bad, first])
            clean = pool.submit(read, [first])
            self.assertEqual(dirty.result(), {bad: "INVALID_STATE"})
            self.assertEqual(clean.result(), {})
