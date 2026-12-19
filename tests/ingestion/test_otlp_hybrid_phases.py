from importlib.util import find_spec
import unittest

from bench.ingestion.otlp_hybrid_phases import _trial, run, service_times
from bench.ingestion.otlp_profile import DRIVER_PHASES
from bench.ingestion.otlp_saturation import measure, schedule
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


class HybridPhasesTest(unittest.TestCase):
    def test_request_time_excludes_queue_and_attributes_driver_once(self):
        warm = {"events": [(0, 0, 0)], "ready_ms": 50, "start_ns": 50_000_000,
                "sent_ns": 51_000_000, "ack_ns": 160_000_000}
        timed = {"events": [(100, 1, 1)], "ready_ms": 150, "start_ns": 162_000_000,
                 "sent_ns": 163_000_000, "ack_ns": 203_000_000}
        for request in (warm, timed):
            request["server"] = {**dict.fromkeys(DRIVER_PHASES, 2_000_000), "calls": 2,
                                 "entry_ns": request["sent_ns"] + 1_000_000,
                                 "worker_ns": 30_000_000, "response_ns": request["sent_ns"] + 36_000_000}
        clients = [[warm, timed]]
        stats = service_times(clients, [100, 200], True)
        self.assertEqual(stats["service_ms"], {"encode": 1, "driver": 12, "server_other": 23,
                                               "http_other": 5, "busy": 41, "budget": 100})
        self.assertAlmostEqual(stats["blocked_share"], 10 / 12)
        self.assertEqual(service_times(clients, [100, 200], False)["service_ms"]["http"], 40)
        timed["server"]["worker_ns"] = 11_000_000
        with self.assertRaisesRegex(RuntimeError, "nest"):
            service_times(clients, [100, 200], True)

    def test_long_replay_requires_growth_in_two_thirds_of_intervals(self):
        _, ends = schedule(32, 1000, 560, cycles=16)
        self.assertEqual(len(ends), 16)
        # A late sender leaves a queued span at every new arrival.
        requests = [{"events": [(end, 0, i)], "ready_ms": end + 50, "start_ns": 40_000_000_000 + i,
                     "sent_ns": 40_000_000_000 + i, "ack_ns": 40_000_000_000 + i}
                    for i, end in enumerate(ends[:-1])]
        self.assertFalse(measure([requests[:9]], ends)["saturated"])
        self.assertTrue(measure([requests[:10]], ends)["saturated"])

    def test_requires_balanced_orders_and_at_least_the_original_length(self):
        with self.assertRaises(ValueError):
            run(cycles=3)
        with self.assertRaises(ValueError):
            run(rounds=3)

    @unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                         "requires the driver study's MLflow and psycopg2 dependencies")
    def test_profile_correlates_each_write_and_excludes_warmups_and_readback(self):
        trial = _trial(560, "profile", 0, steps=4, cycles=4)
        self.assertEqual(trial["verified_spans"], 576)
        self.assertEqual(trial["postgres_stats"]["upsert_rows"], 576)
        self.assertEqual(trial["measured_spans"], 432)
        self.assertEqual(trial["token_usage"]["total_tokens"], 176)
        self.assertEqual(trial["cost"]["total_cost"], 44 / 4096)
        samples = [r["server"] for client in trial["clients"] for r in client]
        self.assertEqual(len(samples), trial["requests"])
        self.assertTrue(all(s["calls"] > 0 and s["commit_ns"] > 0 for s in samples))
        for phase in ("ping_ns", "fetch_ns", "close_ns"):
            self.assertGreater(sum(s[phase] for s in samples), 0)
