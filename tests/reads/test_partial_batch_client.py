from importlib.util import find_spec
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from bench.reads.partial_batch_client import iter_partial_batches


def trace(trace_id):
    return SimpleNamespace(info=SimpleNamespace(trace_id=trace_id))


class PartialBatchClientTest(unittest.TestCase):
    def test_progressive_reads_retry_only_outstanding_ids_in_request_order(self):
        a, c, d = map(trace, "acd")
        damaged = "INVALID_STATE"
        fetch = Mock(side_effect=[
            ([d, a], {"c": damaged, "b": damaged, "e": "PERMISSION_DENIED"}),
            ([c], {"b": damaged}),
            ([], {"b": damaged}),
        ])
        waves = iter_partial_batches("abcde", fetch, max_retries=2)
        first = next(waves)
        self.assertEqual(list(first[1]), ["b", "c", "e"])
        self.assertEqual(first, ([a, d], {"b": damaged, "c": damaged, "e": "PERMISSION_DENIED"}))
        fetch.assert_called_once_with(list("abcde"))
        expected = ([a, c, d], {"b": damaged, "e": "PERMISSION_DENIED"})
        self.assertEqual(next(waves), expected)
        self.assertEqual(next(waves), expected)
        self.assertEqual(list(waves), [])
        self.assertEqual(fetch.call_args_list, [call(list("abcde")), call(["b", "c"]), call(["b"])])
        self.assertEqual([t.info.trace_id for t in first[0]], ["a", "d"])
        self.assertEqual(list(first[1]), ["b", "c", "e"])

    def test_omitted_or_repaired_ids_leave_the_retry_set(self):
        d, b = map(trace, "db")
        fetch = Mock(side_effect=[([d], {"c": "INVALID_STATE", "b": "INVALID_STATE"}),
                                  ([b], {})])
        self.assertEqual(list(iter_partial_batches("abcd", fetch, 7)),
                         [([d], {"b": "INVALID_STATE", "c": "INVALID_STATE"}), ([b, d], {})])
        self.assertEqual(fetch.call_args_list, [call(list("abcd")), call(["b", "c"])])

    def test_zero_retries_one_snapshot_and_empty_request_no_io(self):
        fetch = Mock(return_value=([], {"a": "INVALID_STATE"}))
        self.assertEqual(list(iter_partial_batches([], fetch, 7)), [])
        self.assertEqual(list(iter_partial_batches(["a"], fetch, 0)), [([], {"a": "INVALID_STATE"})])
        fetch.assert_called_once_with(["a"])

    def test_closing_after_first_snapshot_issues_no_retry(self):
        healthy = trace("b")
        fetch = Mock(return_value=([healthy], {"a": "INVALID_STATE"}))
        waves = iter_partial_batches(["a", "b"], fetch, 7)
        self.assertEqual(next(waves), ([healthy], {"a": "INVALID_STATE"}))
        waves.close()
        fetch.assert_called_once_with(["a", "b"])

    def test_reject_invalid_inputs_before_fetch(self):
        fetch = Mock()
        for ids, budget in ((["a", "a"], 1), (["a"], -1)):
            with self.subTest(ids=ids, budget=budget), self.assertRaises(ValueError):
                list(iter_partial_batches(ids, fetch, budget))
        fetch.assert_not_called()

    def test_reject_unrequested_duplicate_or_conflicting_response_ids(self):
        for response in (([trace("x")], {}), ([trace("a"), trace("a")], {}),
                         ([trace("a")], {"a": "INVALID_STATE"}), ([], {"x": "INVALID_STATE"}),
                         ([], {"a": ""})):
            with self.subTest(response=response), self.assertRaises(ValueError):
                list(iter_partial_batches(["a"], lambda ids: response, 1))
        fetch = Mock(side_effect=[([trace("a")], {"b": "INVALID_STATE"}), ([trace("a")], {})])
        waves = iter_partial_batches(["a", "b"], fetch, 7)
        next(waves)
        with self.assertRaises(ValueError):
            next(waves)

    def test_request_wide_failure_propagates(self):
        exc = RuntimeError("tracking server unavailable")
        fetch = Mock(side_effect=[([], {"a": "INVALID_STATE"}), exc])
        waves = iter_partial_batches(["a"], fetch, 7)
        next(waves)
        with self.assertRaises(RuntimeError) as raised:
            next(waves)
        self.assertIs(raised.exception, exc)
        self.assertEqual(fetch.call_count, 2)

    @unittest.skipUnless(find_spec("urllib3"), "requires urllib3 for HTTP retry backoff")
    def test_default_backoff_is_charged_only_when_consumer_resumes(self):
        from urllib3.util import Retry

        native_jitter = hasattr(Retry.DEFAULT, "backoff_jitter")
        if not native_jitter and not find_spec("mlflow"):
            self.skipTest("urllib3 1.x requires MLflow's retry implementation")
        fetch = Mock(return_value=([], {"a": "INVALID_STATE"}))
        with patch("time.sleep") as sleep, patch("random.random", return_value=0.5):
            waves = iter_partial_batches(["a"], fetch, 7, backoff_factor=2, backoff_jitter=1)
            next(waves)
            sleep.assert_not_called()
            next(waves)
            sleep.assert_not_called()
            self.assertEqual(len(list(waves)), 6)
        # urllib3 1.x drops MLflow's jitter setting when it copies the policy for a retry.
        jitter = 0.5 if native_jitter else 0
        self.assertEqual(sleep.call_args_list, [call(n + jitter) for n in (4, 8, 16, 32, 64)] + [call(120)])
