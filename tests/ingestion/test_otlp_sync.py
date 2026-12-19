from unittest import TestCase
from unittest.mock import Mock, patch

from bench.ingestion.otlp_sync import calibrate, system_cpu_ms
from results.ingestion.compare_otlp_sync import MS, comparisons, paired_markers


class SystemSyncTest(TestCase):
    def test_controls_clear_one_marker_then_both(self):
        a, b = Mock(), Mock()
        a.clean.side_effect = [True, True]
        b.clean.side_effect = [False, True]
        with patch("os.fsync") as local, patch("os.sync") as system:
            calibrate(a, b)
        local.assert_called_once_with(a.file.fileno())
        system.assert_called_once_with()
        self.assertEqual(a.dirty.call_count, 2)
        b.dirty.assert_called_once_with()

    def test_simultaneous_clean_during_single_file_control_is_inconclusive(self):
        with patch("os.fsync"), patch("os.sync") as system:
            with self.assertRaisesRegex(RuntimeError, "isolate"):
                calibrate(Mock(), Mock())
        system.assert_not_called()

    def test_pair_once_across_volumes_with_either_volume_first(self):
        self.assertEqual(paired_markers([[(5, 10), (800 * MS, 810 * MS)], [(0, 4)]]), [(0, 10)])
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            paired_markers([[(0, 2), (5, 6)], [(3, 4)]])
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            paired_markers([[(3, 4)], [(0, 2), (5, 6)]])

    def test_slow_cross_volume_flush_only_qualifies_for_wider_check(self):
        markers = [[(445 * MS, 450 * MS)], [(0, 2 * MS)]]
        self.assertEqual(paired_markers(markers), [])
        self.assertEqual(paired_markers(markers, 1000 * MS, 500 * MS), [(0, 450 * MS)])
        with self.assertRaisesRegex(ValueError, "fit"):
            paired_markers(markers, 1000 * MS)

    def test_matches_complete_windows_on_common_clock(self):
        times = [t * MS for t in (0, 800, 1200, 1800, 2200, 2400)]
        start = 3_000 * MS
        storage = {"start_ns": start, "max_wal_bytes": 2**30, "checkpointer_waits": [], "locks": [], "pages": []}
        trial = {"rate": 680, "storage": storage, "polls": [],
                 "host": [{"ns": t, "write_bytes": t} for t in times],
                 "clients": [[{"ack_ns": times[-1], "server": {"entry_ns": 0, "driver_calls": []}}]]}
        report = {"trials": [trial], "sync": {"launchd_cpu": [[start + t, 10 if t == times[4] else 0, start + t]
                                                            for t in times]}}
        pairs = [(start + t, start + t) for t in (times[1], 2000 * MS, times[-1])]
        (rate, limit, center, event, control), = comparisons(report, pairs)
        self.assertEqual((rate, limit, center), (680, 1024, 2000 * MS))
        self.assertEqual((event["cpu_ms"], control["cpu_ms"]), (10, 0))
        trial["host"][3]["ns"] += 20 * MS
        self.assertEqual(next(comparisons(report, pairs))[3]["host_window_ms"], 380)
        trial["host"].pop(3)
        with self.assertRaisesRegex(ValueError, "edge"):
            list(comparisons(report, pairs))

    def test_ps_reports_centiseconds(self):
        with patch("subprocess.check_output", return_value="  113:01.03\n"):
            self.assertEqual(system_cpu_ms(), 6_781_030)
