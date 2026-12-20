import unittest

from bench.ingestion.otlp_profile import DRIVER_PHASES
from results.ingestion.compare_otlp_backlog import MS, trace_client, wait_runs


def request(ready, start, end):
    server = {**dict.fromkeys(DRIVER_PHASES, 0), "calls": 1, "driver_calls": [],
              "entry_ns": (start + 2) * MS, "response_ns": (end - 1) * MS,
              "worker_ns": 4 * MS, "sql_ns": 3 * MS}
    return {"ready_ms": ready, "start_ns": start * MS, "sent_ns": (start + 1) * MS,
            "ack_ns": end * MS, "server": server}


def poll(at, name="extend", kind="Lock", state="active"):
    return at * MS, (at + 1) * MS, state, kind, name, 0, 0


class BacklogTest(unittest.TestCase):
    def test_only_continue_adjacent_same_event_samples_inside_the_block(self):
        polls = [poll(0), poll(5), poll(10), poll(15, "DataFileExtend", "IO"),
                 poll(20, "DataFileExtend", "IO"), poll(40), poll(55), poll(65)]
        positions = {p[0]: i for i, p in enumerate(polls)}
        positions[65 * MS] += 1  # Missing backend in the intervening poll.
        waits = wait_runs(polls, positions, MS, [(6 * MS, 8 * MS, 0)])
        self.assertEqual(waits["extend"], 5)
        self.assertEqual((waits["Lock"], waits["IO"], waits["overlap"]), (3 * MS, 5 * MS, 2 * MS))
        idle = [poll(t, "ClientRead", "Client", "idle in transaction") for t in (5, 10)]
        self.assertEqual(wait_runs(idle, positions, 0, []), {"ClientRead": 2})

    def test_clip_inflight_request_and_count_gc_once_across_boundaries(self):
        # First request kept the queue busy, but finished before the selected release.
        requests = [request(0, 0, 10), request(5, 10, 40), request(15, 42, 55), request(20, 56, 70)]
        req = requests[1]["server"]
        req["driver_calls"] = [{"pid": 7, "start_ns": 13 * MS, "end_ns": 38 * MS}]
        req["sql_ns"] = req["worker_ns"] = 25 * MS
        polls = [[t * MS, (t + 1) * MS, [[7, *poll(t)[2:]]]] for t in (15, 20, 25)]
        trial = {"clients": [requests], "timer": {"target_ms": 20}, "polls": polls,
                 "gc": [(21 * MS, 23 * MS, 0), (38 * MS, 43 * MS, 2)],
                 "host": [{"ns": 0}, {"ns": 100 * MS}]}
        result = trace_client(trial, {"client": 1, "request": 4, "blocked_ms": 35})
        self.assertEqual((result["first"], result["last"]), (2, 3))
        first, last = result["records"]
        self.assertEqual((first["chain_start"], first["blocked_ms"], last["blocked_ms"]), (1, 20, 15))
        self.assertEqual((first["extend_polls"], first["gc_and_pg_ms"]), (2, 2))
        self.assertEqual((result["pg_ms"], result["gc_ms"], result["server_other_ms"], result["client_ms"]),
                         (3, 7, 23, 2))
        empty = trace_client(trial, {"client": 1, "request": 1, "blocked_ms": 0})
        self.assertEqual(empty["records"], [])
        with self.assertRaisesRegex(ValueError, "differs"):
            trace_client(trial, {"client": 1, "request": 4, "blocked_ms": 36})
