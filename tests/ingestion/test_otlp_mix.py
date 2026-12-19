from importlib.util import find_spec
import unittest

from bench.ingestion.otlp_mix import export_batches, run, summarize_requests
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


class ExportMixTest(unittest.TestCase):
    def test_identical_spans_and_request_counts_with_different_trace_mix(self):
        traces = [[(i, j) for j in range(17)] for i in range(4)]
        grouped = export_batches(traces, "grouped")
        mixed = export_batches(traces, "mixed")
        for batches, width in ((grouped, 1), (mixed, 4)):
            self.assertEqual([len(b) for b in batches], [8] * 8 + [4])
            self.assertEqual(batches[-1], [trace[0] for trace in traces])
            self.assertTrue(all(len({t for t, _ in b}) == width for b in batches[:-1]))
            for i in range(4):
                self.assertEqual([j for b in batches for t, j in b if t == i], [*range(1, 17), 0])
        for i in (0, 4):
            self.assertCountEqual(sum(grouped[i:i + 4], []), sum(mixed[i:i + 4], []))
        with self.assertRaises(ValueError):
            run([6])

    def test_throughput_uses_the_shared_interval_and_p95_uses_individual_requests(self):
        clients = [(10, 55, [1] * 9 + [20]), (11, 110, [1] * 9 + [30])]
        result = summarize_requests(clients, 100)
        self.assertEqual(result["elapsed_ns"], 100)
        self.assertEqual(result["spans_per_second"], 1e9)
        self.assertEqual(result["p95_ms"], 20 / 1e6)

    @unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                         "requires the driver study's MLflow and psycopg2 dependencies")
    def test_concurrent_otlp_replays_match_reads_and_totals(self):
        report = run([8], clients=2, growth_bytes=128, rounds=2)
        cases = {(case["mode"], case["reader"]): case for case in report["cases"]}
        self.assertEqual(len(cases), 4)
        for mode, rows in (("grouped", 32), ("mixed", 224)):
            stock, projected = (cases[mode, r] for r in ("stock", "projected"))
            self.assertLess(projected["reads"]["historical_bytes"], stock["reads"]["historical_bytes"])
            for case in (stock, projected):
                self.assertEqual(case["reads"]["historical_rows"], rows)
                self.assertEqual(case["token_usage"]["total_tokens"], 608)
                self.assertEqual(case["cost"]["total_cost"], 152 / 4096)
                self.assertEqual(len(case["trials"]), 2)
                for trial in case["trials"]:
                    self.assertEqual(trial["verified_spans"], 8 * 17)
                    self.assertEqual(len(trial["request_ns"]), 18)
                    self.assertGreater(trial["spans_per_second"], 0)
