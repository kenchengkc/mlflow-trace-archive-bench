from collections import Counter
from copy import deepcopy
from threading import Event
import unittest
from unittest.mock import patch

from bench.ingestion import otlp_timed_sync as study
from results.ingestion.compare_otlp_timed_sync import (
    MS, check_pair, comparisons, sampler_comparison, storage_overlap, window,
)


class TimedSyncTest(unittest.TestCase):
    def test_each_arrival_seed_runs_both_orders_at_both_rates(self):
        pairs = list(study.assignments(12))
        self.assertEqual(pairs, list(study.assignments(12)))
        self.assertEqual(len(pairs), 24)
        for rate in (560, 680):
            for seed in range(3):
                orders = Counter(order for r, i, order in pairs if r == rate and i % 3 == seed)
                self.assertEqual(orders, {("sync", "control"): 2, ("control", "sync"): 2})

    @patch.object(study.os, "sync")
    def test_only_treated_timer_calls_sync_and_records_relative_times(self, sync):
        cancelled = Event()
        with patch.object(study, "perf_counter_ns", side_effect=[12 * MS, 13 * MS, 20 * MS] * 2):
            for arm in ("control", "sync"):
                event = study.fire(10 * MS, 2, arm, cancelled)
                self.assertEqual((event["start_ns"], event["end_ns"]), (3 * MS, 10 * MS))
                self.assertEqual(sync.call_count, int(arm == "sync"))
        cancelled.set()
        self.assertIsNone(study.fire(0, 0, "sync", cancelled))
        sync.assert_called_once()

    def test_missing_or_unmatched_controls_are_rejected(self):
        trial = {"clients": [[{"events": [[0, 0, 1]], "ready_ms": 50, "body_bytes": 100}]],
                 "cost": {}, "token_usage": {}, "verified_spans": 1}
        control = deepcopy(trial)
        check_pair(trial, control)
        control["clients"][0][0]["ready_ms"] += 1
        with self.assertRaisesRegex(ValueError, "schedules"):
            check_pair(trial, control)
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            list(comparisons({"pairs_per_rate": 1, "trials": []}))

    def test_sampler_comparison_requires_matching_workloads_and_distinct_modes(self):
        old = {"policy": "hybrid", "steps": 32, "cycles": 8, "clients": 4, "growth_bytes": 8192,
               "wait_ms": 50, "pairs_per_rate": 12}
        new = dict(old, storage_sampler="separate", cycles=4)
        with patch("results.ingestion.compare_otlp_timed_sync.read_report", side_effect=[old, old, old, new]):
            with self.assertRaisesRegex(ValueError, "inline baseline"):
                sampler_comparison("old", "old")
            with self.assertRaisesRegex(ValueError, "cycles"):
                sampler_comparison("old", "new")

    def test_only_count_polls_entirely_within_sync_and_slow_storage_query(self):
        waiters = [[4, "active", "Lock", "extend"], [5, "active", "Lock", "extend"]]
        trial = {"storage": {"sizes": [[a * MS, b * MS] for a, b in [(0, 80), (85, 99), (110, 160)]]},
                 "polls": [[a * MS, b * MS, waiters] for a, b in
                           [(9, 11), (12, 13), (79, 81), (90, 91), (110, 115), (119, 121)]]}
        result = storage_overlap(trial, 10 * MS, 120 * MS)
        self.assertEqual(result, {"reads": 2, "polls": 2, "waits": 2})

    def test_latency_uses_scheduled_arrivals_and_waits_use_complete_polls(self):
        # The first burst arrives before timer wake-up. Its ACK comes after the window.
        def request(at, ack):
            write = {"kind": "span_upsert", "pid": 7, "start_ns": at * MS, "end_ns": (at + 50) * MS}
            server = {"entry_ns": at * MS, "response_ns": ack * MS, "driver_calls": [write]}
            return {"events": [[at, 0, 1]], "ready_ms": at, "start_ns": at * MS, "sent_ns": at * MS,
                    "ack_ns": ack * MS, "server": server}

        timer = {"target_ms": 6000, "start_ns": 6004 * MS, "end_ns": 6200 * MS}
        polls = [[a * MS, b * MS, [[8, "active", "Lock", "extend"]]]
                 for a, b in [(5999, 6001), (6001, 6002), (6010, 6011), (6999, 7001)]]
        trial = {"timer": timer, "clients": [[request(6000, 7100)], [request(7000, 8800)]],
                 "polls": polls, "storage": {"pages": [[5990 * MS, 5991 * MS, 5, []],
                                                        [6010 * MS, 6011 * MS, 1, []]],
                                              "locks": [], "checkpointer_waits": []},
                 "verified_spans": 2, "postgres_stats": {"upsert_rows": 2}, "p95_ms": 1800}
        ends = list(range(1000, 9000, 1000))
        result = window(trial, ends, timer)
        self.assertEqual((result["p95_ms"], result["run_p95_ms"]), (1100, 1800))
        self.assertEqual((result["extension_waits"], result["during"]["extension_waits"]), (2, 1))
        self.assertEqual(result["max_gap_ms"], 990)
        self.assertEqual(result["slow_writes"], 1)
        self.assertEqual(result["queue_samples"], 0)
        self.assertTrue(result["marker"])
        self.assertIsNone(window(trial, ends, {**timer, "end_ns": 9000 * MS})["during"])
        trial["polls"] = []
        with self.assertRaisesRegex(ValueError, "No complete"):
            window(trial, ends, timer)
