import unittest

from bench.reads.batch_recovery import recover


class BatchRecoveryTest(unittest.TestCase):
    def observe(self, ids, bad, strategy):
        calls = []

        def fetch(kind, group):
            calls.append((kind, tuple(group)))
            if bad.intersection(group):
                return 500, "INVALID_STATE", None
            # MLflow can return a batch in a different order than the caller requested.
            return 200, None, {key: [key] for key in reversed(group)}

        healthy, failures = recover(ids, strategy, fetch)
        self.assertEqual(list(healthy.items()), [(key, [key]) for key in ids if key not in bad])
        self.assertEqual(failures, [key for key in ids if key in bad])
        return calls

    def test_clean_and_empty_inputs(self):
        for strategy in ("individual", "bisect"):
            self.assertEqual(self.observe([], set(), strategy), [])
            self.assertEqual(self.observe(["c", "a", "b"], set(), strategy),
                             [("batch", ("c", "a", "b"))])

    def test_single_corrupt_id_at_each_position_in_32(self):
        ids = [f"trace-{i}" for i in range(32)]
        for index in (0, 15, 31):
            with self.subTest(index=index):
                bad = {ids[index]}
                calls = self.observe(ids, bad, "individual")
                self.assertEqual(calls, [("batch", tuple(ids))] + [("get", (i,)) for i in ids])
                calls = self.observe(ids, bad, "bisect")
                self.assertEqual(len(calls), 11)
                self.assertTrue(all(kind == "batch" for kind, group in calls))
                self.assertEqual(calls[0][1], tuple(ids))
                self.assertEqual(len(set(calls)), len(calls))

    def test_multiple_bad_ids_and_odd_batch_lengths(self):
        ids = ["c", "a", "d", "b", "e"]
        for strategy in ("individual", "bisect"):
            for bad in ({"a", "e"}, set(ids)):
                with self.subTest(strategy=strategy, bad=bad):
                    self.observe(ids, bad, strategy)

    def test_failures_other_than_invalid_state_and_incomplete_success_abort(self):
        for strategy in ("individual", "bisect"):
            for response in ((503, "TEMPORARILY_UNAVAILABLE", None), (403, "INVALID_STATE", None),
                             (500, "INTERNAL_ERROR", None), (200, None, {}), (200, None, {"x": 9})):
                with self.subTest(strategy=strategy, response=response):
                    replies = iter([(500, "INVALID_STATE", None), response])
                    with self.assertRaises((ValueError, RuntimeError)):
                        recover(["a", "b"], strategy, lambda kind, group: next(replies))

    def test_duplicate_ids_rejected_before_io(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            recover(["a", "a"], "bisect", lambda *args: self.fail("unexpected request"))
