import unittest

from bench.ingestion.otlp_profile import DRIVER_PHASES
from results.ingestion.compare_otlp_p95 import MS, decompose, ranked_span, wait_samples


class P95Test(unittest.TestCase):
    def test_rank_counts_arrivals_and_keeps_late_acks(self):
        clients = [[{"events": [[99, 0, 0], [100, 0, 1]], "ack_ns": 1300 * MS}],
                   [{"events": [[100, 1, i] for i in range(18)], "ack_ns": 150 * MS}],
                   [{"events": [[1100, 2, 0]], "ack_ns": 2500 * MS}]]
        # With 19 arrivals the last one by latency sets p95. One more changes the rank.
        self.assertEqual(ranked_span(clients, 100), (1200 * MS, 0, 0, 100, 0, 1))
        clients[1][0]["events"].append([100, 1, 18])
        self.assertEqual(ranked_span(clients, 100), (50 * MS, 1, 0, 100, 1, 18))

    def test_only_time_after_release_can_be_blocked(self):
        server = {**dict.fromkeys(DRIVER_PHASES, 0), "calls": 1, "sql_ns": 12 * MS,
                  "entry_ns": 180 * MS, "worker_ns": 15 * MS, "response_ns": 200 * MS}
        req = {"ready_ms": 150, "start_ns": 170 * MS, "sent_ns": 172 * MS,
               "ack_ns": 205 * MS, "server": server}
        parts = decompose([{"ack_ns": 165 * MS}, req], 1, 100)
        self.assertEqual(parts, {"blocked_ms": 15, "server_ms": 20, "other_ms": 70,
                                 "driver_ms": 12, "batch_ms": 50})
        self.assertEqual(decompose([req], 0, 100)["blocked_ms"], 0)

    def test_wait_join_requires_the_right_backend_call_and_release(self):
        def request(ready, start, end):
            call = {"pid": 7, "kind": "span_upsert", "start_ns": start, "end_ns": end}
            return {"ready_ms": ready, "ack_ns": end + 1,
                    "server": {"entry_ns": start, "response_ns": end, "driver_calls": [call]}}

        requests = [request(0, 1, 30 * MS), request(20, 35 * MS, 60 * MS)]
        polls = [[a * MS, b * MS, [[pid, "active", "Lock", event, 0, 0]]]
                 for a, b, pid, event in [(17, 19, 7, "extend"), (19, 21, 7, "extend"),
                                          (22, 23, 7, "extend"), (26, 27, 7, "DataFileExtend"),
                                          (36, 37, 9, "extend"), (43, 44, 7, "DataFileWrite"),
                                          (59, 61, 7, "extend")]]
        trial = {"clients": [requests], "polls": polls, "host": [{"ns": 0}, {"ns": 70 * MS}],
                 "gc": [[10 * MS, 24 * MS, 2], [25 * MS, 26 * MS, 1]]}
        self.assertEqual(wait_samples(trial, requests, 1), {
            "prior_extend": 1, "own_extend": 0, "prior_file_extend": 1, "own_file_extend": 0,
            "own_file_write": 1, "blocked_gc_ms": 4,
        })
