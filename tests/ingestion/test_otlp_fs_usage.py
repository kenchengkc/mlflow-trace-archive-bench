import unittest
from unittest.mock import patch

from bench.ingestion import otlp_fs_usage
from bench.ingestion.otlp_fs_usage import align, sync_rows
from results.ingestion.compare_otlp_fs_usage import comparisons, measured_calls, both_clean
from results.ingestion.compare_otlp_waits import MS


class LaunchdTraceTest(unittest.TestCase):
    def test_exact_sync_completion_and_elapsed_across_midnight(self):
        lines = [
            "23:59:58.000000 sync 0.010000 W Python.123",
            "23:59:59.850000 fsync F=5 0.005000 launchd.33",
            "23:59:59.900000 msync 0.001000 launchd.33",
            "00:00:00.010000 sync 0.050000 W launchd.42",
            "00:00:00.120000 sync 0.030000 launchd.123",
            "00:00:03.000000 sync 0.020000 Python.123",
        ]
        control = [(0, 10 * MS), (4990 * MS, 5010 * MS)]
        trace = align(list(sync_rows(lines)), control, 10 * MS)
        self.assertEqual(trace["calls"], [[1960 * MS, 2010 * MS], [2090 * MS, 2120 * MS]])
        self.assertEqual(trace["offset_ns"], [0, 0])

    def test_reject_missing_control_unrelated_names_and_clock_jump(self):
        with self.assertRaisesRegex(ValueError, "both calibration"):
            align([], [], 0)
        with self.assertRaisesRegex(ValueError, "Unexpected"):
            list(sync_rows(["00:00:01.000000 sync 0.000200 unknown.1"]))
        with self.assertRaisesRegex(ValueError, "diverged"):
            align([(False, 5000, 1000), (False, 15000, 1000)], [(0, MS), (12 * MS, 13 * MS)], 0)

    def test_partial_controls_are_not_counted_as_zero(self):
        trial = {"storage": {"start_ns": 100 * MS, "checkpointer_waits": [], "locks": []},
                 "polls": [[100 * MS, 101 * MS, [[3, "active", "Lock", "extend", 0, 0]]],
                           [102 * MS, 121 * MS, []]],
                 "clients": [[{"ack_ns": 500 * MS, "server": {"entry_ns": 0, "driver_calls": []}}]]}
        calls = [[-MS, MS], [200 * MS, 220 * MS], [490 * MS, 610 * MS]]
        report = {"sync": {"launchd_cpu": [[0, 0, 1000 * MS]], "fs_usage": {
            "pid": 1, "process": "launchd", "syscall": "sync", "calls": calls}}, "trials": [trial]}
        self.assertEqual(len(measured_calls(report)), 2)
        (_, _, _, row, control), = comparisons(report)
        self.assertIsNone(control)
        self.assertEqual((row["polls"], row["extension_waits"]), (1, 1))

    def test_both_first_clean_readings_must_fall_inside_the_call(self):
        markers = [[[1, 4]], [[7, 10]]]
        self.assertTrue(both_clean(markers, 2, 10))
        self.assertFalse(both_clean(markers, 2, 8))
        self.assertFalse(both_clean(markers, 5, 9))

    def test_long_sync_uses_an_adjacent_disjoint_control(self):
        trial = {"storage": {"start_ns": 0, "checkpointer_waits": [], "locks": []},
                 "polls": [[881 * MS, 882 * MS, []], [2001 * MS, 2002 * MS, []]],
                 "clients": [[{"ack_ns": 3500 * MS, "server": {"entry_ns": 0, "driver_calls": []}}]]}
        report = {"sync": {"launchd_cpu": [[0, 0, 3500 * MS]], "fs_usage": {
            "pid": 1, "process": "launchd", "syscall": "sync", "calls": [[2000 * MS, 3120 * MS]]}},
            "trials": [trial]}
        (_, _, _, event, control), = comparisons(report)
        self.assertEqual((event["polls"], control["polls"]), (1, 1))
        trial["polls"].pop(0)
        (_, _, _, _, control), = comparisons(report)
        self.assertIsNone(control)

    @patch.object(otlp_fs_usage.os, "geteuid", return_value=501)
    @patch.object(otlp_fs_usage, "sleep")
    @patch.object(otlp_fs_usage, "calibration")
    @patch.object(otlp_fs_usage, "replay")
    @patch.object(otlp_fs_usage.subprocess, "Popen")
    def test_capture_stops_tracing_if_replay_fails(self, popen, replay, *_):
        tracer = popen.return_value.__enter__.return_value
        tracer.poll.return_value = None
        replay.side_effect = RuntimeError("replay failed")
        with self.assertRaisesRegex(RuntimeError, "replay failed"):
            otlp_fs_usage.trace()
        tracer.terminate.assert_called_once()
