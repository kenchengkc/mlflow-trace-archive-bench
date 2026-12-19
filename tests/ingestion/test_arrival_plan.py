import unittest

from bench.ingestion.arrival_plan import arrivals, plan_batches


class ArrivalPlanTest(unittest.TestCase):
    def test_bursts_only_change_release_times(self):
        events = arrivals(32, 7, "staggered")
        self.assertEqual(events, arrivals(32, 7, "staggered"))
        self.assertNotEqual(events, arrivals(32, 8, "staggered"))
        self.assertEqual(events[0][0], 0)
        self.assertEqual(events, sorted(events))
        self.assertEqual(arrivals(32, 7, "bursty"),
                         [(ms // 1000 * 1000, t, i) for ms, t, i in events])
        for trace in range(4):
            pairs = [(ms, i) for ms, t, i in events if t == trace]
            self.assertEqual([i for _, i in pairs], [*range(1, 65), 0])
            times = [ms for ms, _ in pairs]
            self.assertTrue(all(140 <= times[i] - times[i - 2] <= 260 for i in range(2, 64, 2)))
            self.assertTrue(all(5 <= times[i] - times[i - 1] <= 45 for i in range(1, 64, 2)))
            self.assertTrue(1 <= times[-1] - times[-2] <= 10)

    def test_first_event_sets_deadline_and_deadlines_win_ties(self):
        events = [(0, 0, 1), (8, 1, 1), (9, 0, 2), (10, 0, 0)]
        self.assertEqual(plan_batches(events, "mixed", 10),
                         [(10, events[:3]), (20, events[3:])])
        self.assertEqual(plan_batches(events, "trace", 10),
                         [(10, events[::2]), (18, events[1:2]), (20, events[3:])])

    def test_full_batch_flushes_immediately_and_resets_its_timer(self):
        events = [(i, 0, i + 1) for i in range(9)]
        self.assertEqual(plan_batches(events, "trace", 20), [(7, events[:8]), (28, events[8:])])
        simultaneous = [(10, 2, 1), (10, 1, 1)]
        self.assertEqual(plan_batches(simultaneous, "trace", 40),
                         [(50, simultaneous[:1]), (50, simultaneous[1:])])

    def test_hybrid_sends_a_full_trace_without_taking_an_older_partial_queue(self):
        older = (0, 1, 1)
        full = [(i, 0, i) for i in range(1, 9)]
        self.assertEqual(plan_batches([older, *full], "hybrid", 10),
                         [(8, full), (10, [older])])

    def test_hybrid_waits_to_mix_even_if_eight_spans_are_ready_across_traces(self):
        a = [(0, 0, 1), (5, 0, 2)]
        b = [(1, 1, 1), (6, 1, 2)]
        c = [(i, 2, i - 1) for i in range(2, 6)]
        tie = (10, 1, 3)
        self.assertEqual(plan_batches(sorted(a + b + c + [tie]), "hybrid", 10),
                         [(10, a + b + c), (20, [tie])])

    def test_hybrid_rechecks_deadlines_after_partially_draining_another_queue(self):
        a = [(i, 0, i + 1) for i in range(7)]
        b = [(1, 1, 1), (7, 1, 2), (8, 1, 3)]
        c = [(2, 2, 1)]
        self.assertEqual(plan_batches(sorted(a + b + c), "hybrid", 10),
                         [(10, a + b[:1]), (12, c + b[1:])])

    def test_each_policy_preserves_every_span_and_trace_order_including_roots(self):
        for pattern in ("staggered", "bursty"):
            events = arrivals(32, 123, pattern)
            for policy in ("mixed", "trace", "hybrid"):
                for wait in (50, 750):
                    batches = plan_batches(events, policy, wait)
                    ready = [ms for ms, _ in batches]
                    self.assertEqual(ready, sorted(ready))
                    for ms, batch in batches:
                        self.assertTrue(1 <= len(batch) <= 8)
                        full_trace = len(batch) == 8 and len({e[1] for e in batch}) == 1
                        full = len(batch) == 8 if policy == "mixed" else full_trace
                        self.assertEqual(ms, batch[-1][0] if full else batch[0][0] + wait)
                        self.assertTrue(all(0 <= ms - e[0] <= wait for e in batch))
                        if policy == "trace":
                            self.assertEqual(len({t for _, t, _ in batch}), 1)
                    output = [event for _, batch in batches for event in batch]
                    if policy == "mixed":
                        self.assertEqual(output, events)
                    for trace in range(4):
                        self.assertEqual([e for e in output if e[1] == trace],
                                         [e for e in events if e[1] == trace])

    def test_reject_invalid_schedules(self):
        with self.assertRaises(ValueError):
            arrivals(3, 1, "unknown")
        with self.assertRaises(ValueError):
            plan_batches([(4, 0, 1), (3, 0, 2)], "mixed", 20)
        with self.assertRaises(ValueError):
            plan_batches([], "trace", -1)
        with self.assertRaises(ValueError):
            plan_batches([], "unknown", 50)
