"""Order checks and sampling policy without a PostgreSQL server."""
import unittest
from unittest.mock import Mock, call

from bench.selection.timing import compare, measured_rounds


class TimingTest(unittest.TestCase):
    def test_compare_rejects_reordered_rows_before_timing(self):
        sql = Mock(side_effect=["a\nb", "b\na"])
        with self.assertRaisesRegex(RuntimeError, "different ordered rows"):
            compare(sql, {"global": "A", "probe": "B"}, 2, 2, 6)
        self.assertEqual(sql.call_count, 2)

    def test_warmups_excluded_and_order_reversed(self):
        sql = Mock(side_effect=[
            "warm A", "warm B",
            '[{"Execution Time": 1, "Planning Time": 0.1}]',
            '[{"Execution Time": 2, "Planning Time": 0.2}]',
            '[{"Execution Time": 3, "Planning Time": 0.3}]',
            '[{"Execution Time": 4, "Planning Time": 0.4}]',
        ])
        values = {"batch_size": 10}
        result = measured_rounds(sql, {"first": "A", "second": "B"}, values, 2)
        self.assertEqual(sql.call_args_list, [call(q, variables=values) for q in "ABABBA"])
        self.assertEqual(result["first"]["samples_ms"], [1, 4])
        self.assertEqual(result["second"]["planning_samples_ms"], [0.2, 0.3])
