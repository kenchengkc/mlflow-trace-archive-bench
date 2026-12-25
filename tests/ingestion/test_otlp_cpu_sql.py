from importlib.util import find_spec
from itertools import product
import unittest

from bench.ingestion.otlp_cpu import trial_plan
from bench.ingestion.otlp_hybrid_phases import _trial
from bench.ingestion.otlp_profile import sql_kind
from bench.ingestion.otlp_saturation import schedule
from bench.shared.mlflow_driver import MLFLOW_VERSION
from results.ingestion.compare_otlp_cpu_sql import MS, original_costs, statement_counts
from tests.selection.test_driver_fixture import installed_mlflow


def sample():
    def request(at, kind):
        left = at * MS
        call = dict(pid=1, phase="sql", kind=kind, start_ns=left, end_ns=left + 5 * MS, cpu_ns=200)
        return dict(events=[[at, 0, 0]], server=dict(entry_ns=left, response_ns=left + 6 * MS,
                    calls=1, sql_ns=5 * MS, driver_calls=[call]))

    stats = dict(track_utility="off", upsert_ms=2, statements={"span_upsert": dict(calls=2, ms=2)})
    return {
        "clients": [[request(0, "span_upsert"), request(10, "named_cursor"), request(19, "span_upsert")]],
        "requests": 3, "postgres_stats": stats, "host": [{"ns": 0}, {"ns": 30 * MS}], "gc": [],
        "polls": [[a * MS, b * MS, [[pid, state, kind, event, None, None]]] for a, b, pid, state, kind, event in [
            (9, 11, 1, "active", "Client", "ClientWrite"), (11, 12, 2, "active", "Client", "ClientWrite"),
            (13, 14, 1, "idle", "Client", "ClientWrite"), (19, 20, 1, "active", "IO", "DataFileExtend"),
            (21, 22, 1, "active", "IO", "DataFileExtend"),
        ]],
    }


class CpuSqlTest(unittest.TestCase):
    def test_adjacent_pairs_reverse_worker_order(self):
        plan = list(trial_plan(3, 4, False, trace_sql=True))
        self.assertCountEqual(plan, product(range(3), (True, False), (2, 3)))
        for left, right in zip(plan[::2], plan[1::2], strict=True):
            self.assertEqual(left[:2], right[:2])
        self.assertEqual([n for _, _, n in plan[::2]], [2, 3] * 3)

    def test_separate_cohorts_and_one_vote_per_call(self):
        counts = statement_counts(sample(), [10, 20])
        write, declare = counts["span_upsert"], counts["named_cursor"]
        self.assertEqual((write["calls"], write["full_calls"]), (1, 2))
        self.assertEqual((write["driver_ms"], write["full_driver_ms"], write["pg_ms"]), (2.5, 10 / 3, 2 / 3))
        self.assertEqual((write["sampled"], write["io"], write["extension"]), (1, 1, 1))
        self.assertEqual(declare["client_write"], 0)
        self.assertIsNone(declare["pg_ms"])

    def test_reject_missing_calls_and_unmatched_postgres_counts(self):
        trial = sample()
        trial["clients"][0][1]["server"]["driver_calls"].clear()
        with self.assertRaisesRegex(ValueError, "every execute"):
            statement_counts(trial, [10, 20])
        trial = sample()
        trial["postgres_stats"]["track_utility"] = "on"
        with self.assertRaisesRegex(ValueError, "counts disagree"):
            statement_counts(trial, [10, 20])
        with self.assertRaisesRegex(ValueError, "Unknown"):
            sql_kind("UPDATE other_table SET value = 1")

    def test_old_recording_keeps_short_execute_time_unclassified(self):
        trial = sample()
        for req in trial["clients"][0]:
            req["server"]["sql_ns"] = 15 * MS
            req["server"]["driver_calls"][0]["end_ns"] += 5 * MS
        self.assertEqual(original_costs(trial, [10, 20]),
                         {"slow_other": 5, "slow_upsert": 5, "short": 5, "full_pg_upsert": 2 / 3})

    @unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2") and find_spec("psutil"),
                         "requires the PostgreSQL driver study environment")
    def test_live_execute_counts_include_fast_calls_and_exclude_readback(self):
        _, ends = schedule(4, 1000, 680, cycles=3)
        trial = _trial(680, "sampled", 0, 4, 3, trace_sql=True, track_utility=True)
        counts = statement_counts(trial, ends)
        self.assertEqual(counts["span_upsert"]["full_calls"], trial["requests"])
        self.assertEqual(trial["verified_spans"], 432)
