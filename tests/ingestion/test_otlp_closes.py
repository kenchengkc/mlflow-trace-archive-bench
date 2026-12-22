from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from bench.ingestion import otlp_profile as profile
from bench.ingestion.otlp_timed_sync import assignments
from results.ingestion.compare_otlp_closes import MS, close_calls, close_row, original_bounds, write_csv


def trial():
    # The first close is too short to sample. The second crosses the start of sync.
    calls = [{"phase": phase, "pid": 7, "kind": "named_cursor", "cpu_ns": 50,
              "start_ns": a * MS, "end_ns": b * MS}
             for phase, a, b in [("close", 5, 6), ("fetch", 7, 17), ("close", 20, 80)]]
    server = {**dict.fromkeys(profile.DRIVER_PHASES, 0), "entry_ns": 4 * MS, "response_ns": 90 * MS,
              "worker_ns": 76 * MS, "calls": 1, "fetch_ns": 10 * MS, "close_ns": 61 * MS,
              "driver_calls": calls}
    request = {"start_ns": 0, "sent_ns": 2 * MS, "ack_ns": 95 * MS, "server": server}
    closing = [7, "active", None, None, 500, 500, True]
    waiting = [8, "active", "IO", "DataFileExtend", 500, 500, False]
    idle = [7, "idle in transaction", "Client", "ClientRead", 500, 500, True]
    polls = [(19, [closing]), (33, [closing, waiting]), (44, [waiting]),
             (47, [[7, *waiting[1:-1], True]]), (50, [[*closing[:-1], False]]),
             (58, [idle]), (79, [closing])]
    return {"clients": [[request]], "round": 0, "host": [{"ns": 0}, {"ns": 100 * MS}],
            "timer": {"arm": "sync", "start_ns": 30 * MS, "end_ns": 83 * MS, "target_ms": 30},
            "gc": [(18 * MS, 21 * MS, 1), (55 * MS, 81 * MS, 2)],
            "polls": [(t * MS, (t + 2) * MS, sessions) for t, sessions in polls]}


class CursorCloseTest(unittest.TestCase):
    def test_preserves_both_orders_for_all_680_seeds(self):
        expected = [t for t in assignments(12) if t[0] == 680]
        self.assertEqual(list(assignments(12, cursor_study=True)), expected)

    def test_opt_in_records_subthreshold_closes_and_keeps_request_total(self):
        cursor = SimpleNamespace(name="server_cursor", connection=SimpleNamespace(get_backend_pid=lambda: 3))
        sample = {"driver_calls": [], "close_ns": 0}
        token = profile._current.set(sample)
        try:
            with patch.object(profile, "perf_counter_ns", side_effect=[100, 160, 200, 300]):
                for enabled in (False, True):
                    close = profile._timed(lambda c: None, "close_ns", record_all=enabled)
                    close(cursor)
        finally:
            profile._current.reset(token)
        self.assertEqual(sample["close_ns"], 160)
        only, = sample["driver_calls"]
        self.assertEqual((only["start_ns"], only["end_ns"], only["kind"], only["pid"]),
                         (200, 300, "named_cursor", 3))

    def test_clip_gc_and_distinguish_peer_extension_idle_and_other_queries(self):
        t = trial()
        first, second = close_calls(t)
        self.assertEqual((first["close"], first["matches"], second["close"]), (1, [], 2))
        extensions = {33 * MS: {8}, 47 * MS: {7}}
        row = close_row(t, second, extensions, t["timer"])
        self.assertEqual((row["duration_ms"], row["sync_ms"], row["gc_ms"], row["full_gc_ms"]),
                         (60, 50, 26, 25))
        self.assertEqual((row["polls"], row["active_close"], row["active_in_window"],
                          row["active_with_peer_extension"], row["idle_client_read"]), (4, 2, 2, 1, 1))
        self.assertEqual((row["active_waits"], row["wait_events"]), (1, "DataFileExtend=1"))
        window = t["timer"]
        t["timer"] = dict(window, arm="control", end_ns=30 * MS)
        control = close_row(t, second, extensions, window)
        self.assertEqual((control["sync_ms"], control["active_in_window"]), (0, 2))

    def test_empty_replay_result_replaces_previous_csv(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "closes.csv"
            write_csv([{"pair": 1}], path)
            write_csv([], path)
            self.assertEqual(path.read_text(), "")

    def test_original_total_only_bounds_overlap_and_missing_closes_fail(self):
        t = trial()
        self.assertEqual(list(original_bounds(t)), [(1, 1, 61, 28, 29)])
        t["clients"][0][0]["server"]["driver_calls"].pop(0)
        with self.assertRaisesRegex(ValueError, "request total"):
            list(close_calls(t))
