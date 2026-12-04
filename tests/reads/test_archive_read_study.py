import unittest

from bench.reads.archive_read_study import latency_summary, paired_order


class PairedReadsTest(unittest.TestCase):
    def test_both_routes_go_first_for_every_trace_over_two_rounds(self):
        ids = list("abcde")
        previous = dict(paired_order(ids, 0, 42))
        following = dict(paired_order(ids, 1, 42))
        self.assertCountEqual(previous, ids)
        self.assertCountEqual(following, ids)
        for trace_id in ids:
            self.assertEqual(previous[trace_id], following[trace_id][::-1])
        self.assertNotEqual(list(previous), list(following))

    def test_reports_median_and_nearest_rank_p95_in_milliseconds(self):
        samples = [i * 1_000_000 for i in reversed(range(1, 101))]
        self.assertEqual(latency_summary(samples), {"p50": 50.5, "p95": 95.0})
        self.assertEqual(latency_summary([1000]), {"p50": .001, "p95": .001})
