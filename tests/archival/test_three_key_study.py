import unittest
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory

from bench.archival.drain_fixture import seed_queue
from bench.archival.drain_measure import measure_drain
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store
from tests.selection.test_driver_fixture import installed_mlflow
from bench.archival.three_key_study import MODES, WORKLOADS, case_order, compare, prepare_tags, verify_tags


class CaseOrderTest(unittest.TestCase):
    def test_each_case_occupies_each_position_in_four_rounds(self):
        orders = [case_order(number) for number in range(1, 5)]
        cases = {(workload, mode) for workload in WORKLOADS for mode in MODES}
        for column in zip(*orders, strict=True):
            self.assertEqual(set(column), cases)
        for index, order in enumerate(orders):
            for workload in WORKLOADS:
                positions = [i for i, (name, _) in enumerate(order) if name == workload]
                self.assertEqual(positions[1], positions[0] + 1)
                self.assertEqual(order[positions[0]][1], MODES[index % 2])


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                     "requires the driver study's MLflow and psycopg2 dependencies")
class ThreeKeyStudyTest(unittest.TestCase):
    def test_matched_timing_and_separate_diagnostics_verify_all_four_cases(self):
        report = compare(rounds=1, traces=5)
        ids = [f"tr-d1a1{i:028x}" for i in (2, 3, 4, 5, 1)]
        for diagnostic, cases in ((False, report["rounds"][0]["cases"]), (True, report["diagnostics"])):
            self.assertEqual({(c['workload'], c['mode']) for c in cases}, set(case_order(1)))
            for case in cases:
                extra = WORKLOADS[case["workload"]]
                rows = case["passes"]
                self.assertEqual([p["selected_ids"] for p in rows], [ids[:3], ids[3:], []])
                self.assertEqual(case["tags"], {"user_tags_verified": 5 * extra, "initial_tag_rows": 5 * (2 + extra),
                                               "unchanged_input_tags_verified": 5 * (1 + extra),
                                               "final_tag_rows": 5 * (3 + extra)})
                self.assertEqual(case["readback"], {"archive_files_verified": 5, "traces_read_back": 5,
                                                   "database_span_payloads_cleared": 10, "spans_read_back": 10})
                if diagnostic:
                    per_trace = 1 if case["mode"] == "three_key" else 2 + extra
                    self.assertEqual([p["tag_rows"] for p in rows], [3 * per_trace, 2 * per_trace, 0])
                    self.assertTrue(all("total_ms" not in p for p in rows))
                else:
                    self.assertTrue(all("sql_statements" not in p for p in rows))
                    stats = report["summary"][case["workload"]]
                    self.assertEqual(stats["modes"][case["mode"]]["passes"], 1)
                    self.assertEqual(stats["round_medians"][0][case["mode"] + "_ms"], rows[0]["total_ms"])
        for stats in report["summary"].values():
            self.assertEqual(stats["paired"]["median_difference_ms"],
                             stats["modes"]["three_key"]["median_total_ms"] - stats["modes"]["stock"]["median_total_ms"])

    def test_tag_oracle_detects_a_changed_user_value_after_archival(self):
        with local_database() as (sql, uri), open_store(uri) as store, TemporaryDirectory() as tmp:
            traces = seed_queue(store, 1)
            tags = prepare_tags(store, traces, 1)
            root = Path(tmp).resolve()
            measure_drain(store, root.as_uri(), traces)
            verify_tags(store, tags, traces, root, 1)
            sql("UPDATE trace_tags SET value='changed' WHERE key='user.tag.00'")
            with self.assertRaisesRegex(RuntimeError, "Archived tags differ"):
                verify_tags(store, tags, traces, root, 1)
