from contextlib import contextmanager
from importlib.util import find_spec
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from bench.reads.partial_batch_study import ROUTE, observe


@unittest.skipUnless(find_spec("mlflow") and find_spec("flask"), "requires MLflow server")
class ClockRepairTest(unittest.TestCase):
    def run_search(self, search, restore):
        @contextmanager
        def transport(url, delay, *, record):
            self.storage = record
            yield

        client = SimpleNamespace(search_traces=lambda **kwargs: search())
        with patch("bench.reads.partial_batch_study.s3_transport", transport):
            return observe("stock", client, None, "1", {}, "", SimpleNamespace(url=""),
                           {"/archive": "id"}, (7, 2, 1), "id", restore, repair_seconds=0.05)

    def record(self, method):
        self.storage.append({"method": method, "status": 200, "path": "/archive"})

    def test_early_exit_waits_for_repair_without_extending_search_time(self):
        result = self.run_search(list, lambda: self.record("PUT"))
        self.assertLess(result["elapsed_ns"], result["repair_started_ns"])
        self.assertGreaterEqual(result["repair_started_ns"], 50_000_000)
        self.assertGreaterEqual(result["repair_finished_ns"], result["repair_started_ns"])

    def test_overlapping_repair_preserves_download_count(self):
        from flask import request_finished, request_started
        from mlflow.server import app

        started, repaired = Event(), Event()

        def search():
            with app.test_request_context(ROUTE + "batchGet?trace_ids=id"):
                request_started.send(app)
                self.record("HEAD")
                started.set()
                self.assertTrue(repaired.wait(2))
                self.record("GET")
                request_finished.send(app, response=app.response_class())
            return []

        def restore():
            self.assertTrue(started.wait(2))
            self.record("PUT")
            repaired.set()

        result = self.run_search(search, restore)
        row, = result["wire"]
        self.assertEqual(row["s3_get_ids"], ["id"])
        self.assertLessEqual(row["started_ns"], row["finished_ns"])
        self.assertLessEqual(row["finished_ns"], result["elapsed_ns"])
        self.assertGreaterEqual(row["finished_ns"], result["repair_started_ns"])

    def test_failed_repair_propagates_to_caller(self):
        def restore():
            raise OSError("repair failed")

        with self.assertRaisesRegex(OSError, "repair failed"):
            self.run_search(list, restore)
