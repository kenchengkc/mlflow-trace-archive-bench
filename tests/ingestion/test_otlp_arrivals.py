from importlib.util import find_spec
import unittest

from bench.ingestion.arrival_plan import arrivals, plan_batches
from bench.ingestion.otlp_arrivals import keep_alive_seconds, policy_orders, run, summarize
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


class ArrivalStudyTest(unittest.TestCase):
    def test_all_six_orders_are_replayed_for_the_hybrid_comparison(self):
        orders = policy_orders(hybrid=True)
        self.assertEqual(len(set(orders)), 6)
        for order in orders:
            self.assertCountEqual(order, ("mixed", "trace", "hybrid"))
        self.assertEqual(policy_orders(hybrid=False), (("mixed", "trace"), ("trace", "mixed")))

    def test_connection_survives_long_tail_and_initial_buffering_delays(self):
        plans = [plan_batches(arrivals(32, 1000, "staggered"), "mixed", 6000)]
        self.assertGreater(keep_alive_seconds(plans), 6.029)
        self.assertGreater(keep_alive_seconds([[(9000, [])]]), 9)
        self.assertEqual(keep_alive_seconds([[(750, []), (1750, [])]]), 5)

    def test_latency_is_span_weighted_and_includes_export_backlog(self):
        # The next batch is ready at 60 ms, but this client is busy until 80 ms.
        first = {"ready_ms": 50, "events": [(0, 0, 1), (10, 0, 2), (20, 1, 1)],
                 "start_ns": 50_000_000, "sent_ns": 55_000_000, "ack_ns": 80_000_000}
        last = {"ready_ms": 60, "events": [(55, 1, 2)],
                "start_ns": 81_000_000, "sent_ns": 82_000_000, "ack_ns": 100_000_000}
        stats = summarize([[first, last]])
        self.assertEqual(stats["p50_ms"], 65)
        self.assertEqual(stats["p95_ms"], 80)
        self.assertEqual(stats["buffer_p95_ms"], 50)
        self.assertEqual(stats["queue_p95_ms"], 21)
        self.assertEqual(stats["spans_per_second"], 40)
        self.assertEqual(stats["requests"], 2)
        with self.assertRaises(ValueError):
            summarize([[first, {**last, "start_ns": 70_000_000}]])

    def test_rejects_unbalanced_rounds_and_repeated_deadlines(self):
        with self.assertRaises(ValueError):
            run(rounds=1)
        with self.assertRaises(ValueError):
            run(waits=(50, 50))

    @unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                         "requires the driver study's MLflow and psycopg2 dependencies")
    def test_all_policies_keep_identical_arrivals_and_totals_over_http(self):
        report = run(steps=2, clients=2, rounds=2, waits=(20,), growth_bytes=256, hybrid=True)
        self.assertEqual(len(report["cases"]), 12)
        schedules = {}
        for case in report["cases"]:
            self.assertEqual(len(case["trials"]), 2)
            for index, trial in enumerate(case["trials"]):
                self.assertEqual(trial["verified_spans"], 40)
                self.assertEqual(trial["token_usage"]["total_tokens"], 56)
                self.assertEqual(trial["cost"]["total_cost"], 14 / 4096)
                for client, requests in enumerate(trial["clients"]):
                    key = case["pattern"], index, client
                    events = sorted(e for r in requests for e in r["events"])
                    self.assertEqual(schedules.setdefault(key, events), events)
                    self.assertEqual(len(events), 20)
                    for req in requests:
                        self.assertLessEqual(len(req["events"]), 8)
                        if case["policy"] == "trace":
                            self.assertEqual(len({e[1] for e in req["events"]}), 1)
                        self.assertLessEqual(req["ready_ms"] - req["events"][0][0], 20)
