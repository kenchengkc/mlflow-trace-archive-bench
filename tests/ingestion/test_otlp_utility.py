from importlib.util import find_spec
import unittest
from unittest.mock import patch

from bench.ingestion.otlp_hybrid_phases import _trial
from bench.ingestion.otlp_saturation import measure
from bench.ingestion.otlp_timed_sync import assignments, check_utility, run, utility_cases
from bench.ingestion.otlp_waits import driver_calls
from bench.shared.mlflow_driver import MLFLOW_VERSION
from results.ingestion import compare_otlp_utility as comparison
from tests.ingestion.test_otlp_closes import MS, trial
from tests.selection.test_driver_fixture import installed_mlflow


class UtilityTrackingTest(unittest.TestCase):
    def test_each_combination_occupies_each_position_once_per_seed(self):
        for seed in range(3):
            blocks = [list(utility_cases(i, order)) for _, i, order in assignments(12, cursor_study=True)
                      if i % 3 == seed]
            expected = {(arm, enabled) for arm in ("sync", "control") for enabled in (True, False)}
            self.assertEqual(len(blocks), 4)
            for position in zip(*blocks, strict=True):
                self.assertEqual(set(position), expected)

    @patch("bench.ingestion.otlp_timed_sync.platform.system", return_value="Darwin")
    def test_rejects_deliberate_hold(self, system):
        with self.assertRaisesRegex(ValueError, "uninterrupted"):
            run(1, compare_utility=True, close_lead_ms=180)

    def test_counts_tracked_calls_and_allows_reused_statement_entries(self):
        stats = {"track_utility": "on", "close_calls": 8, "close_statements": 7}
        check_utility(stats, True, 8)
        for key, value in (("track_utility", "off"), ("close_calls", 7),
                           ("close_statements", 0), ("close_statements", 9)):
            with self.assertRaisesRegex(ValueError, "counters"):
                check_utility({**stats, key: value}, True, 8)
        with self.assertRaisesRegex(ValueError, "counters"):
            check_utility({**stats, "track_utility": "off"}, False, 8)

    @patch.object(comparison, "check_readback")
    def test_late_ack_counts_toward_p95_and_close_stall_but_not_throughput(self, check):
        t = trial()
        req = t["clients"][0][0]
        req.update(ready_ms=1, events=[[1, 0, 0]], start_ns=MS)
        ends = [1, 6, 12, 18, 24, 30, 60, 90]
        t.update(measure(t["clients"], ends), verified_spans=1,
                 postgres_stats={"upsert_rows": 1, "track_utility": "off",
                                 "close_calls": 0, "close_statements": 0})
        row, slow = comparison.summarize_trial(t, False, ends)
        self.assertEqual((row["p95_ms"], row["spans_per_second"]), (94, 0))
        self.assertEqual((row["named_closes"], row["overlapping_sync"], row["stalls_ge50ms"]), (2, 1, 1))
        self.assertEqual((slow[0]["tracking"], slow[0]["sync_ms"]), ("off", 50))
        t["p95_ms"] += 1
        with self.assertRaisesRegex(ValueError, "metrics"):
            comparison.summarize_trial(t, False, ends)

    @unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                         "requires the driver study's MLflow and psycopg2 dependencies")
    def test_disabling_utility_tracking_preserves_upsert_counts(self):
        for enabled in (False, True):
            t = _trial(680, "timed", 0, 5, 4, trace_closes=True, track_utility=enabled)
            named = sum(c["kind"] == "named_cursor" and c["phase"] == "close" for c in driver_calls(t))
            check_utility(t["postgres_stats"], enabled, named)
            self.assertEqual(t["postgres_stats"]["upsert_rows"], t["verified_spans"])
