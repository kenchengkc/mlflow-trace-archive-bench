from math import nextafter
import unittest

from bench.ingestion.otlp_hybrid_phases import service_times
from results.ingestion.compare_otlp_recovery import MS, activity, matched_changes, slow_fetches, timing
from tests.ingestion.test_otlp_closes import trial
from results.ingestion.compare_otlp_p95 import ranked_span


class RecoveryTest(unittest.TestCase):
    def test_complete_polls_active_only_and_one_vote_per_poll(self):
        def sample(t, cpu, backends):
            return {"ns": t * MS, "busy_s": cpu, "total_s": cpu, "process_s": cpu / 4,
                    "write_bytes": t, "backends": backends}

        host = [sample(0, 0, []), sample(100, 1, [[1, 8]]), sample(200, 2, [[1, 8.1], [2, 10]]),
                sample(300, 3.000000001, [[2, 10.1]]), sample(400, 4, [])]
        active = [1, "active", "IO", "DataFileExtend"]
        idle = [2, "idle in transaction", "Client", "ClientWrite"]
        polls = [(99, [active]), (120, [active, [3, "active", "Lock", "extend"]]),
                 (160, [idle]), (300, [[2, "active", "Client", "ClientWrite"]]), (399, [active])]
        t = {"host": host, "polls": [(a * MS, (a + 2) * MS, rows) for a, rows in polls]}
        stats = activity(t, 100, 400)
        self.assertEqual(stats["polls"], 3)
        for key in ("extension_pct", "nonclient_wait_pct", "client_write_pct"):
            self.assertAlmostEqual(stats[key], 100 / 3)
        self.assertAlmostEqual(stats["backend_cores"], 1)
        self.assertEqual(stats["cpu_pct"], 100)
        with self.assertRaisesRegex(ValueError, "coverage"):
            activity(t, 100, 150)

    def test_rank_whole_window_with_late_ack(self):
        requests = [{"events": [[at, 0, 1]], "ack_ns": (at + latency) * MS}
                    for at, latency in [(0, 5000), (100, 4), (1510, 1250), (2100, 4000)]]
        self.assertEqual(ranked_span([requests], 100, window_ms=2000)[0], 1250 * MS)

    def test_allow_rounding_in_mean_busy_time_but_detect_a_nanosecond(self):
        data = trial()
        ends = [1, 10, 20, 30, 40, 50, 60, 90]
        data["clients"][0][0].update(events=[[1, 0, 0]], ready_ms=1, start_ns=MS)
        data.update(service_times(data["clients"], ends, profiled=True), verified_spans=1,
                    p95_ms=94, queue_depths=[0] * 8, postgres_stats={"upsert_ms": .1})
        stored = data["service_ms"]
        stored["busy"] = nextafter(stored["busy"], 0)
        self.assertEqual(timing(data, ends)["busy_ms"], stored["busy"])
        stored["busy"] += 1 / MS
        with self.assertRaisesRegex(ValueError, "service times"):
            timing(data, ends)

    def test_fetch_counts_require_matching_active_sample_and_dispatch_window(self):
        mark = (0, 1, "active", "Client", "ClientWrite")
        fetch = {"phase": "fetch", "kind": "named_cursor", "start_ns": MS, "matches": [mark, mark]}
        calls = [fetch, dict(fetch, start_ns=10 * MS), dict(fetch, phase="sql"),
                 dict(fetch, matches=[]), dict(fetch, matches=[(0, 1, "idle", "Client", "ClientRead")])]
        self.assertEqual(slow_fetches(calls, 1, 10),
                         {"slow_fetches": 3, "sampled_fetches": 2, "client_write_fetches": 1})

    def test_compare_medians_only_for_matching_conditions(self):
        def row(value, saturated, tracking="on"):
            return {"arm": "sync", "tracking": tracking, "schedule": 1, "saturated": saturated,
                    "server_ms": value, "driver_ms": 1, "cpu_pct": 5, "client_write_pct": 2, "extension_pct": 0}

        rows = [row(51, True), row(40, False), row(49, True), row(10, False, "off")]
        change, = matched_changes(rows)
        self.assertEqual(change["server_ms"], -10)
