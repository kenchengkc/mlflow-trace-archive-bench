from concurrent.futures import ThreadPoolExecutor
import json
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from bench.ingestion import otlp_timed_sync as study
from results.ingestion.compare_otlp_close_sync import MS, measurement, peer_extending, selected_close
from tests.ingestion.test_otlp_closes import trial


class TargetedCloseTest(unittest.TestCase):
    def test_extension_check_uses_adjacent_complete_polls_and_same_peer(self):
        def poll(at, pid):
            return at * MS, (at + 1) * MS, [[pid, "active", "IO", "DataFileExtend"]]

        polls = [poll(4, 2), poll(7, 3), poll(11, 2)]
        self.assertFalse(peer_extending(polls, 10 * MS, 1))
        polls[1] = poll(7, 2)
        self.assertTrue(peer_extending(polls, 10 * MS, 1))
        self.assertFalse(peer_extending(polls, 10 * MS, 2))
        polls[2] = poll(25, 2)
        self.assertFalse(peer_extending(polls, 10 * MS, 1))

    def test_measurement_holds_before_close_and_reads_stats_afterwards(self):
        released = Event()
        order = []
        cur = SimpleNamespace(name="target", connection=SimpleNamespace(get_backend_pid=lambda: 17))

        def sync():
            self.assertTrue(released.wait(3))

        def close(cursor):
            order.append("close")
            released.set()

        def read_stats(statement):
            self.assertIn("a.pid = 17", statement)
            order.append("inspect")
            return json.dumps({"query": 'CLOSE "target"', "calls": 1, "execution_ms": .02,
                               "start_us": 13000, "end_us": 13100})

        with ThreadPoolExecutor(max_workers=1) as pool, patch.object(study.os, "sync", sync), \
                patch.object(study, "time_ns", side_effect=[10 * MS, 15 * MS]), \
                patch.object(study, "perf_counter_ns", side_effect=[MS, 2 * MS, 6 * MS]), \
                patch.object(study, "sleep", side_effect=lambda seconds: order.append(seconds)):
            probe = study.CloseSync(pool, "sync", 100, 3)
            probe.select([(100, []), (100, []), (150, [])])
            self.assertEqual(probe.key, b"0-2")
            probe.measure(cur, close, read_stats)
            data = probe.event(0)
        self.assertEqual(order, [.002, "close", "inspect"])
        self.assertEqual(data["server_close"], {"pid": 17, "start_ns": 3 * MS,
                                                "end_ns": 3.1 * MS, "execution_ms": .02})

    @patch.object(study.os, "sync")
    def test_control_rejects_aggregated_or_wrong_cursor_counters(self, sync):
        cur = SimpleNamespace(name="target", connection=SimpleNamespace(get_backend_pid=lambda: 5))
        with ThreadPoolExecutor(max_workers=1) as pool:
            for query, calls in [('CLOSE "target"', 2), ('CLOSE "other"', 1)]:
                probe = study.CloseSync(pool, "control", 10, 1)
                with self.assertRaisesRegex(RuntimeError, "statement count"):
                    probe.measure(cur, lambda c: None, lambda _: json.dumps({"query": query, "calls": calls}))
        sync.assert_not_called()

    def test_untracked_close_keeps_activity_timing_and_restores_tracking(self):
        cur = SimpleNamespace(name="test", connection=SimpleNamespace(get_backend_pid=lambda: 5))
        steps = []

        def read_stats(statement):
            steps.append("inspect")
            return json.dumps({"query": 'CLOSE "test"', "calls": None, "execution_ms": None,
                               "start_us": 4010, "end_us": 4025})

        with ThreadPoolExecutor(max_workers=1) as pool:
            probe = study.CloseSync(pool, "control", 10, 1, skip_close_stats=True)
            with patch.object(probe, "utility_tracking", side_effect=lambda c, on: steps.append(on)):
                probe.measure(cur, lambda c: steps.append("close"), read_stats)
            server = probe.event(0)["server_close"]
        self.assertEqual([False, "close", "inspect", True], steps)
        self.assertIsNone(server["execution_ms"])
        self.assertEqual(server["end_ns"] - server["start_ns"], 15000)

    def test_coverage_uses_server_interval_and_includes_misses(self):
        t = trial()
        req = t["clients"][0][0]
        req["ready_ms"] = 1
        req["server"]["driver_calls"][0]["kind"] = "buffered"
        req["server"]["target_close"] = True
        timer = t["timer"]
        timer.update(target_ms=0, start_ns=0, lead_ms=20,
                     server_close={"pid": 7, "start_ns": 21 * MS, "end_ns": 79 * MS, "execution_ms": .06})
        call = selected_close(t)
        for arm, end, status, overlap in [("sync", 80, "full", 58), ("sync", 50, "partial", 29),
                                          ("sync", 21, "missed", 0), ("control", 0, "control", 0)]:
            timer.update(arm=arm, end_ns=end * MS, wall_duration_ns=end * MS)
            row = measurement(t, call)
            self.assertEqual((row["coverage"], row["overlap_ms"]), (status, overlap))
            self.assertEqual((row["pg_ms"], row["driver_ms"], row["execution_ms"]), (58, 60, .06))
        timer["lead_ms"] = 21
        with self.assertRaisesRegex(ValueError, "timing"):
            measurement(t, call)
        timer["server_close"]["pid"] = 3
        with self.assertRaisesRegex(ValueError, "backend"):
            selected_close(t)
