import unittest
from importlib.util import find_spec

from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow
from bench.archival.three_key_study import case_order, compare


class TagUpsertScheduleTest(unittest.TestCase):
    def test_repeats_alternate_order_and_compare_adjacent_queues(self):
        for number in range(1, 8):
            with self.subTest(round=number):
                order = case_order(number, study="tag-upsert")
                expected = [(workload, "tag_upsert" if mode == "three_key" else mode)
                            for workload, mode in case_order(number)]
                self.assertEqual(order, expected)
                self.assertEqual(case_order(number, study="tag-upsert", schedule_offset=1), order[::-1])


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                     "requires the driver study's MLflow and psycopg2 dependencies")
class TagUpsertStudyTest(unittest.TestCase):
    def test_whole_pass_latencies_and_separate_driver_counts(self):
        report = compare(rounds=1, traces=5, study="tag-upsert", schedule_offset=1)
        ids = [f"tr-d1a1{i:028x}" for i in (2, 3, 4, 5, 1)]
        self.assertEqual((report["study"], report["schedule_offset"]), ("tag-upsert", 1))
        for diagnostic, cases in ((False, report["rounds"][0]["cases"]), (True, report["diagnostics"])):
            for case in cases:
                mode = case["mode"]
                extra = report["extra_user_tags_per_trace"][case["workload"]]
                with self.subTest(diagnostic=diagnostic, mode=mode, extra=extra):
                    rows = case["passes"]
                    self.assertEqual([p["selected_ids"] for p in rows], [ids[:3], ids[3:], []])
                    self.assertEqual(case["readback"], {"archive_files_verified": 5, "traces_read_back": 5,
                                                       "database_span_payloads_cleared": 10, "spans_read_back": 10})
                    self.assertEqual(case["tags"]["unchanged_input_tags_verified"], 5 * (extra + 1))
                    for row, n in zip(rows, (3, 2, 0), strict=True):
                        if diagnostic:
                            upserts = n if mode == "tag_upsert" else 0
                            self.assertNotIn("total_ms", row)
                            self.assertEqual(row["tag_upserts"], upserts)
                            self.assertEqual(row["tag_upsert_rows"], 2 * upserts)
                            self.assertEqual(row["tag_lookups"], n - upserts)
                            self.assertEqual(row["tag_updates"], n - upserts)
                            self.assertEqual(row["tag_inserts"], n - upserts)
                            self.assertEqual(row["tag_selects"], n)
                            self.assertEqual(row["tag_rows"], (2 + extra) * n)
                            self.assertEqual(row["finalizer_sql_statements"], 8 * n - 2 * upserts)
                            self.assertEqual(row["sql_statements"], 2 + 13 * n - 2 * upserts)
                        else:
                            self.assertNotIn("tag_upserts", row)
                            self.assertGreater(row["total_ms"], 0)
                    if not diagnostic:
                        stats = report["summary"][case["workload"]]
                        self.assertEqual(stats["round_medians"][0][mode + "_ms"], rows[0]["total_ms"])
                        self.assertIn("tag_upsert_faster_rounds", stats["paired"])
