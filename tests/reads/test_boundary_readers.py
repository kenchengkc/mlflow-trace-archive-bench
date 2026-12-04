from importlib.util import find_spec
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from bench.reads.boundary_readers import iter_boundary_batches


def success(ids):
    return 200, None, {i: {"trace_info": {"trace_id": i}} for i in reversed(ids)}


def outcomes(waves):
    return [([t.info.trace_id for t in traces], errors) for traces, errors in waves]


class BoundaryReaderTest(unittest.TestCase):
    @unittest.skipUnless(find_spec("mlflow"), "requires MLflow to decode trace records")
    def test_immediate_splits_keep_the_same_requests_but_wait_only_after_isolation(self):
        ids = list("abcdefghijk")
        for bad, delays in (("j", [4, 8]), ("k", [4, 8, 16, 32, 64, 120])):
            with self.subTest(bad=bad), patch("time.sleep") as sleep:
                api = Mock()
                api.fetch.side_effect = lambda _, group: (500, "INVALID_STATE", None) if bad in group else success(group)
                baseline = outcomes(iter_boundary_batches(ids, api, "client", 10, 7))
                requests = api.fetch.call_args_list
                api.fetch.reset_mock()
                waves = iter_boundary_batches(ids, api, "immediate", 10, 7, backoff_factor=2)
                for traces, errors in baseline:
                    self.assertEqual(outcomes([next(waves)]), [(traces, errors)])
                    if not errors:
                        sleep.assert_not_called()
                self.assertEqual(list(waves), [])
                self.assertEqual(sleep.call_args_list, [call(n) for n in delays])
                self.assertEqual(api.fetch.call_args_list, requests)
                self.assertEqual(sum(bad in req.args[1] for req in requests), 8)

    @unittest.skipUnless(find_spec("mlflow"), "requires MLflow to decode trace records")
    def test_isolated_id_rejoins_in_order_after_a_delayed_retry(self):
        api = Mock()
        failed = (500, "INVALID_STATE", None)
        api.fetch.side_effect = [failed, success("c"), failed, success("b"), failed, success("a")]
        with patch("time.sleep") as sleep:
            snapshots = outcomes(iter_boundary_batches(list("abc"), api, "immediate", 2, 3, backoff_factor=2))
        self.assertEqual(snapshots[-2:], [(["b", "c"], {"a": "INVALID_STATE"}), (list("abc"), {})])
        sleep.assert_called_once_with(4)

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
