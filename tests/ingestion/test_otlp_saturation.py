from importlib.util import find_spec
import unittest

from bench.ingestion.arrival_plan import plan_batches
from bench.ingestion.otlp_saturation import POLICIES, measure, run, schedule, saturation_point
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


class SaturationTest(unittest.TestCase):
    def test_rate_changes_spacing_without_changing_batches_or_trace_order(self):
        slow, ends = schedule(32, 1000, 100)
        fast, fast_ends = schedule(32, 1000, 1040)
        self.assertEqual(ends, [10400, 20800, 31200, 41600])
        self.assertEqual(fast_ends, [1000, 2000, 3000, 4000])
        for policy in POLICIES:
            def batches(events):
                return [[(t, i) for _, t, i in batch] for _, batch in plan_batches(events, policy, 50)]
            fast_batches = batches(fast)
            self.assertEqual(batches(slow), fast_batches)
            for trace in range(16):
                self.assertEqual([i for batch in fast_batches for t, i in batch if t == trace],
                                 [*range(1, 65), 0])

    def test_window_distinguishes_arrival_acknowledgment_and_dispatch(self):
        def request(ms, start, ack, n):
            return {"events": [(ms, 0, i) for i in range(n)], "ready_ms": ms + 50,
                    "start_ns": start * 10**6, "sent_ns": start * 10**6, "ack_ns": ack * 10**6}

        # Include the first ack at the opening boundary. Exclude the ack at the closing
        # boundary from throughput but still include late spans in latency.
        client = [request(0, 50, 100, 2), request(100, 150, 400, 3),
                  request(200, 400, 450, 4), request(300, 450, 600, 5)]
        stats = measure([client], [100, 200, 300, 400])
        self.assertEqual(stats["queue_depths"], [0, 0, 4, 9])
        self.assertEqual(stats["queue_growth"], 9)
        self.assertEqual(stats["p95_ms"], 300)
        self.assertAlmostEqual(stats["spans_per_second"], 2 / .3)
        self.assertTrue(stats["saturated"])

        # One late spike does not qualify, even when the shortfall exceeds 5%.
        stats = measure([client[:2] + client[3:]], [100, 200, 300, 400])
        self.assertEqual(stats["queue_depths"], [0, 0, 0, 5])
        self.assertFalse(stats["saturated"])

        # Exactly 95% delivered stays below the overload threshold.
        slow = [request(0, 50, 100, 1), request(100, 150, 400, 1),
                request(200, 400, 450, 1), request(300, 450, 500, 1)]
        fast = [request(100, 150 + 10*i, 160 + 10*i, n) for i, n in enumerate([8, 8, 8, 8, 5])]
        stats = measure([slow, fast], [100, 200, 300, 400])
        self.assertEqual((stats["acknowledged_spans"], stats["measured_spans"]), (38, 40))
        self.assertFalse(stats["saturated"])

    def test_isolated_stall_is_not_sustained_saturation(self):
        cases = [{"rate": r, "saturated": hit} for r, hit in [(100, True), (150, False), (200, True)]]
        self.assertEqual(saturation_point(cases), 200)
        self.assertIsNone(saturation_point(cases[:-1]))

    def test_rejects_overlapping_bursts_and_invalid_rates(self):
        for rates in ([], [0], [120, 120], [3000]):
            with self.assertRaises(ValueError):
                run(rates=rates)

    @unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                         "requires the driver study's MLflow and psycopg2 dependencies")
    def test_full_replay_checks_all_cycles(self):
        report = run(steps=2, rates=[400])
        self.assertEqual(len(report["cases"]), 3)
        for case in report["cases"]:
            self.assertEqual(len(case["trials"]), 3)
            for trial in case["trials"]:
                self.assertEqual(trial["verified_spans"], 320)
                self.assertEqual(trial["token_usage"]["total_tokens"], 56)
                self.assertEqual(trial["cost"]["total_cost"], 14 / 4096)
                self.assertEqual(len(trial["queue_depths"]), 4)
