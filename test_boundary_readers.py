from importlib.util import find_spec
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from boundary_readers import iter_boundary_batches


def success(ids):
    return 200, None, {i: {"trace_info": {"trace_id": i}} for i in reversed(ids)}


def outcomes(waves):
    return [([t.info.trace_id for t in traces], errors) for traces, errors in waves]


class BoundaryReaderTest(unittest.TestCase):
    @unittest.skipUnless(find_spec("mlflow"), "requires MLflow to decode trace records")
    def test_recovery_waits_once_per_retry_depth_even_when_a_batch_splits(self):
        from urllib3.util import Retry

        ids = list("abcdefghijk")
        bad = ids[9]
        api = Mock()
        api.fetch.side_effect = lambda _, group: (500, "INVALID_STATE", None) if bad in group else success(group)
        api.fetch_partial.side_effect = lambda group: (
            [SimpleNamespace(info=SimpleNamespace(trace_id=i)) for i in group if i != bad],
            {bad: "INVALID_STATE"} if bad in group else {},
        )
        jitter = 0.5 if hasattr(Retry.DEFAULT, "backoff_jitter") else 0
        for reader, waits in (("client", 3), ("partial", 0)):
            with self.subTest(reader=reader), patch("time.sleep") as sleep, patch("random.random", return_value=0.5):
                waves = iter_boundary_batches(ids, api, reader, 10, 7, backoff_factor=2, backoff_jitter=1)
                next(waves)
                rows, _ = next(waves)
                sleep.assert_not_called()
                while len(rows) < 10:
                    rows, _ = next(waves)
                self.assertEqual(sleep.call_count, waits)
                self.assertEqual(outcomes(waves)[-1], (ids[:9] + ids[10:], {bad: "INVALID_STATE"}))
                self.assertEqual(sleep.call_args_list, [call(n + jitter) for n in (4, 8, 16, 32, 64)] + [call(120)])

    @unittest.skipUnless(find_spec("mlflow"), "requires MLflow to decode trace records")
    def test_split_probes_count_against_budget_and_keep_the_successful_batch(self):
        api = Mock()
        api.fetch.side_effect = lambda kind, ids: (500, "INVALID_STATE", None) if "c" in ids else success(ids)
        waves = iter_boundary_batches(list("abcd"), api, "client", 3, 3)
        self.assertEqual(next(waves), ([], {}))
        self.assertEqual(api.fetch.call_count, 1)
        self.assertEqual(outcomes(waves), [
            (["d"], {}), (["a", "d"], {}), (["a", "d"], {}), (["a", "b", "d"], {}),
            (["a", "b", "d"], {"c": "INVALID_STATE"}), (["a", "b", "d"], {"c": "INVALID_STATE"}),
        ])
        self.assertEqual(api.fetch.call_args_list,
                         [call("batch", list(g)) for g in ("abc", "d", "a", "bc", "b", "c", "c")])

    @unittest.skipUnless(find_spec("mlflow"), "requires MLflow to decode trace records")
    def test_repaired_id_rejoins_the_page_in_order_after_splitting(self):
        api = Mock()
        api.fetch.side_effect = [(500, "INVALID_STATE", None), success("d"), success("a"), success("bc")]
        self.assertEqual(outcomes(iter_boundary_batches(list("abcd"), api, "client", 3, 1)),
                         [([], {}), (["d"], {}), (["a", "d"], {}), (list("abcd"), {})])

    def test_partial_returns_initial_groups_before_retrying_only_failed_ids(self):
        a, b, c = [SimpleNamespace(info=SimpleNamespace(trace_id=i)) for i in "abc"]
        api = Mock()
        api.fetch_partial.side_effect = [([a], {"b": "INVALID_STATE"}), ([c], {}), ([b], {})]
        self.assertEqual(outcomes(iter_boundary_batches(list("abc"), api, "partial", 2, 7)),
                         [(["a"], {"b": "INVALID_STATE"}), (["a", "c"], {"b": "INVALID_STATE"}),
                          (["a", "b", "c"], {})])
        self.assertEqual(api.fetch_partial.call_args_list, [call(["a", "b"]), call(["c"]), call(["b"])])

    def test_unknown_group_error_or_exhausted_split_never_labels_all_ids_corrupt(self):
        for code, budget in (("INTERNAL_ERROR", 7), ("INVALID_STATE", 0)):
            api = Mock()
            api.fetch.return_value = 500, code, None
            with self.subTest(code=code), self.assertRaises(RuntimeError):
                list(iter_boundary_batches(["a", "b"], api, "client", 2, budget))
            api.fetch.assert_called_once_with("batch", ["a", "b"])
