import unittest

from results.ingestion.compare_otlp_cpu_backlog import MS, breakdown, compare, window_counts


class CpuBacklogTest(unittest.TestCase):
    def test_releases_starts_replies_and_occupied_time_have_separate_boundaries(self):
        def request(ready, start, ack, size):
            return {"events": [(ready, 0, i) for i in range(size)], "ready_ms": ready,
                    "start_ns": start * MS, "ack_ns": ack * MS, "server": {"calls": size}}

        # One client carries queued work into the window. The second has a gap at 13–18 ms.
        first = [request(0, 0, 10, 1), request(6, 10, 16, 2), request(9, 16, 20, 3),
                 request(12, 20, 27, 4), request(20, 27, 30, 5)]
        second = [request(8, 8, 13, 1), request(18, 18, 24, 1)]
        write = [1, "active", "Client", "ClientWrite"]
        lock = [2, "active", "LWLock", "WALWrite"]
        polls = [(9, 11, [write]), (10, 11, [write, write, lock]), (12, 13, []),
                 (14, 15, [[3, "idle", "Client", "ClientWrite"], [4, "active", "IO", "WALSync"]]),
                 (19, 21, [write])]
        trial = {"clients": [first, second], "queue_growth": -1, "queue_p95_ms": 8,
                 "polls": [(a * MS, b * MS, rows) for a, b, rows in polls]}
        counts = window_counts(trial, [10, 20])
        self.assertEqual(counts["released_spans"], 5)
        self.assertEqual(counts["started_spans"], 6)
        self.assertEqual(counts["starts"], 3)
        self.assertEqual(counts["completed"], 3)
        self.assertEqual(counts["occupied_pct"], 75)
        self.assertEqual(counts["sql_calls"], 5)
        self.assertEqual(counts["client_write_polls"], 1)
        for key in ("write_polls_per_100", "io_pct", "lock_pct"):
            self.assertAlmostEqual(counts[key], 100 / 3)
        with self.assertRaisesRegex(ValueError, "queue growth"):
            window_counts(dict(trial, queue_growth=0), [10, 20])

    def test_request_time_changes_are_exclusive_even_when_a_phase_gets_faster(self):
        common = dict(schedule=1, tracking="off", released_spans=100, started_spans=90, starts=10,
                      completed=9, occupied_pct=99, queue_growth=10, queue_p95_ms=11, p95_ms=44,
                      p95_blocked_ms=10, budget_ms=31, sql_calls=70, polls=100, client_write_polls=10,
                      client_write_pct=10, write_polls_per_100=1000 / 9, nonclient_wait_pct=3,
                      io_pct=2, lock_pct=1, extension_pct=1, pg_upsert_us=800)
        two = dict(common, busy_ms=30, server_ms=27, driver_ms=20, sql_ms=12, fetch_ms=6)
        three = dict(common, busy_ms=38, server_ms=34, driver_ms=25, sql_ms=16, fetch_ms=5)
        row = compare(two, three)
        self.assertEqual(row["extra_busy_ms"], 8)
        self.assertEqual([row[f"extra_{key}_ms"] for key in
                          ("sql", "fetch", "other_driver", "other_server", "client")], [4, -1, 2, 2, 1])
        with self.assertRaisesRegex(ValueError, "released"):
            compare(two, dict(three, released_spans=99))

    def test_requires_a_sweep(self):
        with self.assertRaisesRegex(ValueError, "sweep"):
            breakdown({"sweep": False})
