from importlib.util import find_spec
import sys
import unittest
from unittest.mock import patch

from bench.ingestion import otlp_storage_waits
from bench.ingestion.otlp_disk_io import checkpoint_events
from bench.ingestion.otlp_hybrid_phases import _trial
from bench.shared.mlflow_driver import MLFLOW_VERSION
from results.ingestion.compare_otlp_disk_io import MIB, bursts, page_changes, page_summary, queues
from results.ingestion.compare_otlp_waits import MS
from tests.selection.test_driver_fixture import installed_mlflow


class DiskIOTest(unittest.TestCase):
    def test_checkpoint_log_uses_replay_epoch_and_excludes_control(self):
        log = """10.099/7/LOG:  checkpoint complete: before
10.110/7/LOG:  checkpoint starting: wal
10.125/7/LOG:  checkpoint complete: wrote 97 buffers
10.160/7/LOG:  checkpoint starting: immediate force wait"""
        samples = [(10_100 * MS, 10**10), (10_200 * MS, 10**10 + 3000)]
        events = checkpoint_events(log, 100 * MS, 50 * MS, samples)
        self.assertEqual(events["clock_spread_ns"], 3000)
        self.assertEqual([e["ns"] for e in events["checkpoints"]], [10 * MS, 25 * MS])
        with self.assertRaisesRegex(RuntimeError, "Missing"):
            checkpoint_events(log, 100 * MS, 70 * MS, samples)
        with self.assertRaisesRegex(RuntimeError, "clock"):
            checkpoint_events(log, 100 * MS, 50 * MS, [samples[0], (10_200 * MS, 10**10 + MS + 1)])

    def test_gradual_clock_drift_uses_the_nearest_offset_for_each_log_message(self):
        log = """10.010/7/LOG:  checkpoint starting: wal
10.401/7/LOG:  checkpoint complete: wrote 12 buffers
10.700/7/LOG:  checkpoint starting: immediate force wait"""
        samples = [(10**10 + i * 100 * MS, 10**10 + i * 400_000) for i in range(6)]
        events = checkpoint_events(log, 0, 500 * MS, samples)
        self.assertEqual(events["clock_spread_ns"], 2 * MS)
        self.assertEqual(events["clock_step_ns"], 400_000)
        self.assertEqual([e["ns"] for e in events["checkpoints"]], [10 * MS, 399_400_000])

    def test_disk_bursts_require_adjacent_pid_readings_and_complete_intervals(self):
        host = [{"ns": i * 100 * MS, "write_bytes": w * MIB,
                 "io": {"7": [0, w * MIB, 0], str(i + 10): [0, 900 * MIB, 0]}}
                for i, w in enumerate((0, 110, 210, 360, 365, 475, 595), -1)]
        trial = {"host": host, "clients": [[{"ack_ns": 450 * MS}]], "storage": {"roles": {"7": "checkpointer"}}}
        self.assertEqual(list(bursts(trial)), [
            (0, 100 * MS, 100 * MIB, {"checkpointer": 100 * MIB}),
            (100 * MS, 200 * MS, 150 * MIB, {"checkpointer": 150 * MIB}),
            (300 * MS, 400 * MS, 110 * MIB, {"checkpointer": 110 * MIB}),
        ])
        host[1]["io"].pop("7")
        with self.assertRaisesRegex(ValueError, "Missing checkpointer"):
            list(bursts(trial))

    def test_waiters_must_match_same_poll_and_same_slow_writes(self):
        def client(pid):
            call = {"start_ns": 0, "end_ns": 60 * MS, "kind": "span_upsert", "pid": pid}
            return [{"server": {"entry_ns": 0, "response_ns": 65 * MS, "driver_calls": [call]}}]

        trial = {"clients": [client(7), client(8)],
                 "polls": [[1, 2, [[7, "active", "IO", "DataFileExtend"], [8, "active", "Lock", "extend"]]]],
                 "storage": {"checkpointer_waits": [[1, 2, "IO", "DataFileSync"]],
                             "locks": [[3, 4, [[7, True], [8, False]]]]}}
        self.assertEqual(next(queues(trial))[:3], (1, 4, "DataFileSync"))
        trial["storage"]["locks"][0][2][1][0] = 9
        self.assertEqual(list(queues(trial)), [])
        trial["storage"]["locks"][0] = [3, 61 * MS, [[7, True], [8, False]]]
        self.assertEqual(list(queues(trial)), [])

    def test_dirty_to_clean_requires_residency_at_both_samples(self):
        storage = {"pages": [[1, 2, 7, [5, 5, 7, 0, 1]], [3, 4, 1, [1, 0, 3, 1, 1, 5]]]}
        self.assertEqual(list(page_changes(storage)), [(1, 4, True, 2)])

    def test_page_probe_counts_adjacent_intervals_as_one_burst(self):
        storage = {"start_ns": 0, "pages": [[0, 1, 7, [5]], [9, 10, 1, [5]], [18, 19, 7, [1]]]}
        intervals = [(0, 10, "nonsync"), (10, 20, "nonsync"), (20, 30, "sync")]
        with patch("builtins.print"):
            totals = page_summary(storage, intervals, [(9, 11, None, [])])
        self.assertEqual(totals["nonsync_episodes"], 1)
        self.assertEqual(totals["nonsync_with_both_files"], 1)
        self.assertEqual(totals["nonsync_with_queue"], 1)
        self.assertEqual(totals["sync_with_both_files"], 0)

    def test_repeats_single_limit_and_reverses_rates(self):
        sample = {"storage": {"sizes": [[1, 2]]}, "verified_spans": 1}
        with patch.object(otlp_storage_waits, "environment", return_value={}), patch.object(
            otlp_storage_waits, "_trial", return_value=sample
        ) as trial:
            otlp_storage_waits.run(disk_io="counters", max_wal_mb=512)
        self.assertEqual([(c.args[2], c.args[0]) for c in trial.call_args_list],
                         [(0, 560), (0, 680), (1, 680), (1, 560)])
        self.assertTrue(all(c.kwargs["disk_io"] and c.kwargs["max_wal_size_mb"] == 512
                            for c in trial.call_args_list))

    @unittest.skipUnless(sys.platform == "darwin" and installed_mlflow == MLFLOW_VERSION
                         and find_spec("psycopg2") and find_spec("psutil"), "requires the macOS driver study")
    def test_post_replay_checkpoint_is_excluded_and_page_probe_is_active(self):
        trial = _trial(560, "sampled", 0, 4, 4, storage=True, disk_io="pages")
        self.assertEqual(trial["verified_spans"], 576)
        storage = trial["storage"]
        self.assertEqual(storage["checkpoints"], [])
        self.assertEqual(len(storage["checkpointer_waits"]), len(trial["polls"]))
        self.assertTrue(any(marker & 4 and flags for _, _, marker, flags in storage["pages"]))
        pid, = [pid for pid, role in storage["roles"].items() if role == "checkpointer"]
        self.assertTrue(all(pid in row["io"] for row in trial["host"]))
