from time import perf_counter_ns
import unittest

from bench.ingestion.cpu_load import workers
from bench.ingestion.otlp_cpu import cases, check_trial, check_workers, trial_plan
from bench.ingestion.otlp_saturation import CLIENTS, GROWTH_BYTES, WAIT_MS
from bench.ingestion.otlp_timed_sync import CYCLES, STEPS
from results.ingestion.compare_otlp_cpu import analyze, sweep_summary


class CpuLoadTest(unittest.TestCase):
    def test_sweep_matches_settings_and_balances_worker_order(self):
        plan = list(trial_plan(3, 4, True))
        self.assertEqual(len(plan), 30)
        for active in range(5):
            positions = []
            first = []
            for i in range(3):
                block = [(n, on) for j, on, n in plan if j == i]
                pos = next(p for p, (n, _) in enumerate(block) if n == active)
                positions.append(pos)
                first.append(block[pos][1])
                self.assertEqual(block[pos + 1], (active, not first[-1]))
            self.assertEqual(sum(positions), 12)
            self.assertEqual(first, [first[0], not first[0], first[0]])

    def test_threshold_needs_a_majority_at_every_higher_level(self):
        for hits, expected in [([0, 2, 1, 2, 3], 3), ([3] * 5, 0), ([0, 1, 2, 3, 1], None)]:
            rows = [
                dict(tracking="on", active_workers=n, schedule=i, saturated=i <= count, p95_ms=i,
                     queue_growth=0, cpu_pct=30, spans_per_second=680, client_write_pct=10)
                for n, count in enumerate(hits) for i in range(1, 4)
            ]
            levels, point = sweep_summary(rows, "on")
            self.assertEqual(point, expected)
            self.assertEqual([level["hits"] for level in levels], hits)
            self.assertEqual(levels[0]["p95_ms"], 2)
            with self.assertRaisesRegex(ValueError, "schedule"):
                sweep_summary(rows[:-1], "on")

    def test_sweep_rejects_incorrect_worker_activity(self):
        sample = dict(start_ns=1, end_ns=3000000, cpu_ns=100, batches=0)
        trial = dict(workers=[sample] * 4, active_workers=1, clients=[[dict(ack_ns=2000000)]])
        with self.assertRaisesRegex(ValueError, "activity"):
            check_trial(trial, 4, True, 1)
        with self.assertRaisesRegex(ValueError, "four available"):
            list(trial_plan(3, 3, True))
        with self.assertRaisesRegex(ValueError, "worker pool"):
            with workers(4, 5):
                self.fail()

    def test_each_schedule_reverses_all_four_trials_and_keeps_pairs_adjacent(self):
        blocks = [[] for _ in range(6)]
        for i, enabled, mode in cases(len(blocks)):
            blocks[i].append((enabled, mode))
        for first, second in zip(blocks[:3], blocks[3:], strict=True):
            self.assertEqual(set(first), {(on, m) for on in (True, False) for m in ("control", "loaded")})
            self.assertEqual(first[::-1], second)
            self.assertEqual(first[0][0], first[1][0])
            self.assertEqual(first[2][0], first[3][0])

    def test_every_worker_must_start_during_warmup_and_cover_drain(self):
        start, ack = 10**6, 16 * 10**6
        sample = {"start_ns": start - 1, "end_ns": ack, "cpu_ns": 100}
        check_workers([sample], 1, 1, ack)
        for invalid in ([], [dict(sample, start_ns=start)], [dict(sample, end_ns=ack - 1)]):
            with self.assertRaises(ValueError):
                check_workers(invalid, 1, 1, ack)

    def test_sleeping_control_and_failure_both_reap_workers(self):
        with workers(1, 0) as control:
            control.start(perf_counter_ns())
            control.finish()
        self.assertEqual(control.children[0].returncode, 0)
        self.assertGreater(control.samples[0]["end_ns"], control.samples[0]["start_ns"])
        with self.assertRaisesRegex(RuntimeError, "client failed"):
            with workers(1, 1) as active:
                active.start(perf_counter_ns())
                raise RuntimeError("client failed")
        self.assertIsNotNone(active.children[0].returncode)

    def test_reject_missing_trials_or_a_scheduled_sync(self):
        report = {"policy": "hybrid", "clients": CLIENTS, "steps": STEPS, "cycles": CYCLES,
                  "growth_bytes": GROWTH_BYTES, "wait_ms": WAIT_MS, "worker_count": 1,
                  "logical_cpus": 4, "blocks": 1, "trials": []}
        for trials in ([], [{"round": 0, "rate": 680, "load": "control", "timer": {}}]):
            with self.assertRaisesRegex(ValueError, "misordered"):
                analyze({**report, "trials": trials})
        trial = {"round": 0, "rate": 680, "load": "control"}
        for first in (trial, dict(trial, active_workers=1)):
            with self.assertRaisesRegex(ValueError, "active worker count"):
                analyze(dict(report, sweep=True, worker_count=4, logical_cpus=10, blocks=3, trials=[first]))
