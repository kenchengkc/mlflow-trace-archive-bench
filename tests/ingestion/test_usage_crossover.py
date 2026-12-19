from importlib.util import find_spec
import unittest

from bench.ingestion.agent_reads_study import BATCH_SIZES, replay_order
from bench.ingestion.usage_crossover import compare, crossover, paired_savings, run
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


class UsageCrossoverTest(unittest.TestCase):
    def test_each_batch_occupies_every_position_and_alternates_readers(self):
        modes = tuple(BATCH_SIZES)
        schedules = [list(replay_order(modes, i)) for i in range(6)]
        for index, mode in enumerate(modes):
            positions = [next(j for j, (m, _) in enumerate(order) if m == mode) for order in schedules]
            self.assertCountEqual(positions, range(6))
            first = index % 2 == 1
            self.assertEqual([dict(order)[mode] for order in schedules], [first, not first] * 3)

    def test_within_round_savings_and_ties(self):
        result = paired_savings([10, 100, 20], [10, 90, 10])
        self.assertEqual(result["wins"], 2)
        self.assertAlmostEqual(result["median_saving_pct"], 10)
        self.assertEqual(result["median_saving_ms"], 10 / 1e6)
        with self.assertRaises(ValueError):
            paired_savings([10, 20], [15])

    def test_early_win_does_not_count_after_a_reversal_on_either_runner(self):
        linux = {4: 5, 8: 6, 12: 6, 16: 5}
        mac = {4: 6, 8: 4, 12: 5, 16: 6}
        self.assertEqual(crossover(linux, mac), 12)
        self.assertIsNone(crossover(linux, {**mac, 16: 4}))
        with self.assertRaises(ValueError):
            crossover(linux, {4: 6})

    def test_comparison_requires_complete_matched_pairs(self):
        rows = [{"steps": 8, "mode": mode, "wins": 5} for mode in BATCH_SIZES]
        linux = {"system": "Linux", "rounds": 6, "packages": {}, "growth_bytes": 8192, "paired": rows}
        macos = {**linux, "system": "Darwin"}
        self.assertEqual(compare(linux, macos), dict.fromkeys(BATCH_SIZES, 8))
        for change in ({"paired": rows[:-1]}, {"paired": rows + rows}, {"rounds": 4}, {"growth_bytes": 512}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                compare(linux, {**macos, **change})

    @unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                         "requires the driver study's MLflow and psycopg2 dependencies")
    def test_all_batch_sizes_replay_the_same_trace_and_match_exact_totals(self):
        report = run([9], growth_bytes=128)
        self.assertEqual(len(report["cases"]), 12)
        self.assertEqual(len(report["paired"]), 6)
        for case in report["cases"]:
            size = BATCH_SIZES[case["mode"]] or 19
            self.assertEqual(case["calls"], (19 + size - 1) // size)
            self.assertEqual(case["spans_read_back"], 19)
            self.assertEqual(case["token_usage"]["total_tokens"], 756)
            self.assertEqual(case["cost"]["total_cost"], 189 / 4096)
            self.assertEqual(len(case["call_ns"]), 6)
            self.assertEqual(case["elapsed_ns"], list(map(sum, case["call_ns"])))
