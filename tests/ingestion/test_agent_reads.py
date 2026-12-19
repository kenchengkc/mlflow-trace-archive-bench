from importlib.util import find_spec
import unittest

from bench.ingestion.agent_reads_study import run, summarize_reads
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


class ReadAccountingTest(unittest.TestCase):
    def test_attributes_rows_to_prior_commits_or_the_current_batch(self):
        lengths = {"a": 10, "b": 15, "c": 20, "d": 30}
        batches = [["a"], ["b"], ["c", "d"]]
        observed = [{}, {"b": 15, "a": 10}, lengths]
        summary = summarize_reads(lengths, batches, observed)
        self.assertEqual(summary["historical_bytes"], 35)
        self.assertEqual(summary["current_bytes"], 65)
        self.assertEqual(summary["stored_bytes"], 75)
        self.assertEqual(summary["historical_rows"], 3)
        self.assertEqual(summary["current_rows"], 3)

    def test_rejects_incomplete_unexpected_or_incorrect_reads(self):
        for final in ({"b": 20}, {"a": 12, "b": 20}, {"a": 10, "c": 20}):
            with self.subTest(final=final), self.assertRaises(ValueError):
                summarize_reads({"a": 10, "b": 20}, [["a"], ["b"]], [{}, final])


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                     "requires the driver study's MLflow and psycopg2 dependencies")
class AgentReadStudyTest(unittest.TestCase):
    def test_paired_replay_returns_only_usage_summaries_for_the_same_spans(self):
        report = run([8], growth_bytes=1024, rounds=2, compare_projection=True)
        cases = {(c["reader"], c["mode"]): c for c in report["cases"]}
        self.assertEqual(len(cases), 6)
        for mode in ("single", "eight", "whole"):
            stock, projected = (cases[reader, mode] for reader in ("stock", "projected"))
            for key in ("calls", "queries", "historical_rows", "current_rows", "stored_bytes",
                        "token_usage", "cost", "spans_read_back"):
                self.assertEqual(stock[key], projected[key], key)
            self.assertEqual(projected["elapsed_ns"], list(map(sum, projected["call_ns"])))
            self.assertEqual(len(projected["elapsed_ns"]), 2)
            self.assertLess(projected["summary_bytes"], projected["stored_bytes"])
            if mode == "whole":
                self.assertEqual(projected["historical_bytes"], 0)
            else:
                self.assertGreater(projected["historical_bytes"], 0)
                self.assertLess(projected["historical_bytes"], stock["historical_bytes"])

    def test_unchanged_trace_with_different_export_batches(self):
        report = run([8], growth_bytes=256, rounds=1)
        cases = {case["mode"]: case for case in report["cases"]}
        self.assertEqual(set(cases), {"single", "eight", "whole"})
        self.assertEqual(len({c["stored_bytes"] for c in cases.values()}), 1)
        for mode, calls, queries, prior, current in (
            ("single", 17, 7, 56, 7), ("eight", 3, 1, 8, 8), ("whole", 1, 0, 0, 0)
        ):
            c = cases[mode]
            self.assertEqual((c["calls"], c["queries"]), (calls, queries))
            self.assertEqual((c["historical_rows"], c["current_rows"]), (prior, current))
            self.assertEqual(c["spans_read_back"], 17)
            self.assertEqual(c["elapsed_ns"], [sum(c["call_ns"][0])])
            self.assertEqual(len(c["call_ns"][0]), calls)
        self.assertLess(cases["eight"]["historical_bytes"], cases["single"]["historical_bytes"])
