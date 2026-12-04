import gzip
import json
import unittest
from importlib.util import find_spec
from pathlib import Path

from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow
from bench.archival.three_key_study import case_order, compare, summarize


TAG_COUNTS = {"default": 0, "extra_5": 5, "extra_10": 10, "extra_25": 25, "extra_50": 50}


class CrossoverScheduleTest(unittest.TestCase):
    def test_each_workload_rotates_through_all_positions_and_runners_reverse_the_order(self):
        orders = [case_order(number, study="crossover") for number in range(1, 8)]
        for number, order in enumerate(orders, 1):
            self.assertEqual(case_order(number, study="crossover", schedule_offset=1), order[::-1])
            self.assertEqual({name for name, mode in order}, set(TAG_COUNTS))
            self.assertEqual(len(order), 2 * len(TAG_COUNTS))
            for (name, first), (next_name, second) in zip(order[::2], order[1::2], strict=True):
                self.assertEqual(name, next_name)
                self.assertEqual({first, second}, {"stock", "three_key"})
                if number > 1:
                    self.assertNotEqual(first, dict(orders[number - 2][::2])[name])
        for position in range(0, 10, 2):
            self.assertEqual({order[position][0] for order in orders[:5]}, set(TAG_COUNTS))

    def test_original_two_workload_reports_still_summarize_exactly(self):
        reports = Path(__file__).resolve().parents[2] / "results" / "three-key"
        for name in ("runner-1.json.gz", "runner-2.json.gz"):
            with self.subTest(name=name), gzip.open(reports / name, "rt") as stream:
                report = json.load(stream)
                self.assertEqual(summarize(report["rounds"], report["compared_pass_size"]), report["summary"])

    def test_effect_uses_within_round_differences_of_full_pass_medians(self):
        rounds = []
        for number, (stock, candidate) in enumerate(((10, 15), (20, 18), (300, 301)), 1):
            cases = []
            for mode, elapsed in (("three_key", candidate), ("stock", stock)):
                passes = [{"archived_count": 3, "total_ms": elapsed},
                          {"archived_count": 2, "total_ms": 999}]
                cases.append({"mode": mode, "workload": "extra_10", "passes": passes})
            rounds.append({"round": number, "cases": cases})
        stats = summarize(rounds, 3)["extra_10"]
        self.assertEqual([r["difference_ms"] for r in stats["round_medians"]], [5, -2, 1])
        self.assertEqual(stats["paired"]["median_difference_ms"], 1)
        self.assertAlmostEqual(stats["paired"]["median_difference_pct"], 100 / 300)
        self.assertEqual(stats["paired"]["three_key_faster_rounds"], 1)


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                     "requires the driver study's MLflow and psycopg2 dependencies")
class CrossoverDrainTest(unittest.TestCase):
    def test_five_tag_counts_preserve_tied_order_spans_and_tag_values_in_both_modes(self):
        report = compare(rounds=1, traces=5, study="crossover", schedule_offset=1)
        self.assertEqual(report["extra_user_tags_per_trace"], TAG_COUNTS)
        self.assertEqual(set(report["summary"]), set(TAG_COUNTS))
        ids = [f"tr-d1a1{i:028x}" for i in (2, 3, 4, 5, 1)]
        for diagnostic, cases in ((False, report["rounds"][0]["cases"]), (True, report["diagnostics"])):
            order = case_order(2 if diagnostic else 1, study="crossover", schedule_offset=1)
            self.assertEqual([(c["workload"], c["mode"]) for c in cases], order)
            for case in cases:
                with self.subTest(diagnostic=diagnostic, workload=case["workload"], mode=case["mode"]):
                    extra = TAG_COUNTS[case["workload"]]
                    self.assertEqual([p["selected_ids"] for p in case["passes"]], [ids[:3], ids[3:], []])
                    self.assertEqual(case["readback"], {"traces_read_back": 5, "archive_files_verified": 5,
                                                       "database_span_payloads_cleared": 10, "spans_read_back": 10})
                    self.assertEqual(case["tags"]["user_tags_verified"], 5 * extra)
                    self.assertEqual(case["tags"]["unchanged_input_tags_verified"], 5 * (1 + extra))
                    for row, n in zip(case["passes"], (3, 2, 0), strict=True):
                        self.assertEqual(row["archived_count"], n)
                        self.assertEqual("total_ms" in row, not diagnostic)
                        self.assertEqual("sql_statements" in row, diagnostic)
                        if diagnostic:
                            per_trace = 2 + extra if case["mode"] == "stock" else 1
                            self.assertEqual(row["tag_rows"], per_trace * n)
                            self.assertEqual(row["tag_selects"], n)
                            self.assertEqual(row["sql_statements"], 2 + 13 * n)
